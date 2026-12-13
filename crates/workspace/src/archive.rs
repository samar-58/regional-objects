//! Stream a GitHub archive into a new, unpublished workspace. Never extract
//! names onto the host. Use raw tar entries so metadata is bounded before allocation.
use super::*;
use flate2::bufread::GzDecoder;
use std::io::{BufRead, BufReader, Read};

pub const MAX_COMPRESSED: u64 = 256 << 20;
const MAX_EXPANDED: u64 = 2 << 30;
const BAD: &str = "invalid_archive";

#[derive(Debug, Default, Serialize)]
pub struct Imported {
    pub files: usize,
    pub bytes: usize,
    pub skipped: Vec<String>,
    pub skipped_count: usize,
}

impl Imported {
    fn skip(&mut self, path: &str) {
        self.skipped_count += 1;
        if self.skipped.len() < 50 && path.len() <= MAX_PATH && !path.chars().any(char::is_control)
        {
            self.skipped.push(path.to_owned());
        }
    }
}

fn invalid<T>(_: T) -> &'static str {
    BAD
}
fn name(bytes: &[u8]) -> Result<String> {
    Ok(std::str::from_utf8(bytes)
        .map_err(invalid)?
        .trim_end_matches('\0')
        .to_owned())
}

pub fn import(store: Store, reader: impl Read, sha: &str) -> Result<(String, Imported)> {
    if sha.len() != 40
        || !sha
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err("invalid_commit");
    }
    let mut tree = Tree::empty(store);
    let mut report = Imported::default();
    let mut root = None;
    let mut commit = None;
    let mut long_name = None;
    let mut long_link = None;
    let mut pending = Vec::new();
    let mut input = BufReader::new(reader.take(MAX_COMPRESSED + 1));
    let mut gzip = GzDecoder::new(&mut input).take(MAX_EXPANDED + 1);
    let mut archive = tar::Archive::new(&mut gzip);
    for entry in archive.entries().map_err(invalid)?.raw(true) {
        let mut entry = entry.map_err(invalid)?;
        let typ = entry.header().entry_type().as_byte();
        let size = entry.size();
        if matches!(typ, b'g' | b'x' | b'L' | b'K') {
            if size > 1 << 20 {
                return Err(BAD);
            }
            let mut bytes = vec![0; size as usize];
            entry.read_exact(&mut bytes).map_err(invalid)?;
            match typ {
                b'L' => long_name = Some(name(&bytes)?),
                b'K' => long_link = Some(name(&bytes)?),
                _ => {
                    for field in tar::PaxExtensions::new(&bytes) {
                        let field = field.map_err(invalid)?;
                        match (typ, field.key_bytes()) {
                            (b'g', b"comment") => {
                                if commit.is_some() || field.value_bytes() != sha.as_bytes() {
                                    return Err("archive_commit_mismatch");
                                }
                                commit = Some(());
                            }
                            (b'x', b"path") => long_name = Some(name(field.value_bytes())?),
                            (b'x', b"linkpath") => long_link = Some(name(field.value_bytes())?),
                            (_, b"size" | b"path" | b"linkpath") => return Err(BAD),
                            _ => {}
                        }
                    }
                }
            }
            continue;
        }
        if commit.is_none() {
            return Err("archive_commit_missing");
        }
        let full = match long_name.take() {
            Some(n) => n,
            None => name(&entry.path_bytes())?,
        };
        let link = long_link.take();
        let (prefix, path) = full.split_once('/').ok_or(BAD)?;
        check_name(prefix)?;
        if root.get_or_insert_with(|| prefix.to_owned()) != prefix {
            return Err(BAD);
        }
        if typ == b'5' {
            continue;
        }
        if path.is_empty() {
            return Err(BAD);
        }
        if check_path(path).is_err() {
            report.skip(path);
            continue;
        }
        if tree.lookup(path) != Err("ENOENT") {
            return Err("duplicate_or_conflicting_path");
        }
        match typ {
            b'0' | 0 | b'7' if size <= MAX_FILE as u64 => {
                let mut data = vec![0; size as usize];
                entry.read_exact(&mut data).map_err(invalid)?;
                tree.write_file(path, &data)?;
                tree.set_executable(path, entry.header().mode().map_err(invalid)? & 0o111 != 0)?;
                pending.push(tree.lookup(path)?);
                report.files += 1;
                report.bytes += data.len();
                if tree.resident >= 4 << 20 || pending.len() >= 512 {
                    tree.stage_import(&mut pending)?;
                }
            }
            b'2' => {
                let target = match link {
                    Some(t) => t,
                    None => name(&entry.link_name_bytes().ok_or(BAD)?)?,
                };
                if Entry::link(&target).is_err() {
                    report.skip(path);
                } else {
                    tree.symlink(path, &target)?;
                }
            }
            _ => report.skip(path),
        }
    }
    if commit.is_none() || root.is_none() || long_name.is_some() || long_link.is_some() {
        return Err(BAD);
    }
    // tar consumes the first end block. Require a second and drain to EOF to
    // force gzip CRC and length verification, rejecting concatenated streams.
    let mut zeros = [0; 8192];
    let mut tail = 0;
    loop {
        let n = gzip.read(&mut zeros).map_err(invalid)?;
        if n == 0 {
            break;
        }
        if zeros[..n].iter().any(|&b| b != 0) {
            return Err(BAD);
        }
        tail += n;
    }
    if tail < 512 || tail % 512 != 0 || gzip.limit() == 0 {
        return Err(BAD);
    }
    if !input.fill_buf().map_err(invalid)?.is_empty() || input.get_ref().limit() == 0 {
        return Err(BAD);
    }
    tree.stage_import(&mut pending)?;
    let (digest, _) = tree.finish()?;
    Ok((digest, report))
}

impl Tree {
    fn stage_import(&mut self, pending: &mut Vec<usize>) -> Result<()> {
        self.store.stage_files(|| {
            for i in pending.drain(..) {
                let n = &mut self.nodes[i];
                let data = n.file.whole.take().ok_or("EIO")?;
                n.entry.id = self.store.put_file(&data, &mut self.stats)?;
                self.resident -= data.len();
            }
            Ok(())
        })
    }
}
#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use flate2::{write::GzEncoder, Compression};

    use std::io::Write;

    fn header(name: &str, kind: u8, size: usize, mode: u32, link: &str) -> [u8; 512] {
        let mut h = [0u8; 512];
        h[..name.len()].copy_from_slice(name.as_bytes());
        h[100..107].copy_from_slice(format!("{mode:07o}").as_bytes());
        h[124..135].copy_from_slice(format!("{size:011o}").as_bytes());
        h[156] = kind;
        h[157..157 + link.len()].copy_from_slice(link.as_bytes());
        h[257..263].copy_from_slice(b"ustar\0");
        h[148..156].fill(b' ');
        let sum: u32 = h.iter().map(|&b| b as u32).sum();
        h[148..155].copy_from_slice(format!("{sum:06o}\0").as_bytes());
        h
    }
    fn record(key: &str, value: &str) -> Vec<u8> {
        let body = format!(" {key}={value}\n");
        let mut len = body.len() + 1;
        while format!("{len}{body}").len() != len {
            len += 1;
        }
        format!("{len}{body}").into_bytes()
    }
    pub(crate) fn archive(entries: &[(&str, u8, &[u8], u32, &str)], commit: &str) -> Vec<u8> {
        let mut tar = Vec::new();
        let mut push = |name: &str, kind: u8, body: &[u8], mode: u32, link: &str| {
            tar.extend_from_slice(&header(name, kind, body.len(), mode, link));
            tar.extend_from_slice(body);
            tar.resize(tar.len().div_ceil(512) * 512, 0);
        };
        let global = record("comment", commit);
        push("pax_global_header", b'g', &global, 0o666, "");
        push("acme-site-abc/", b'5', b"", 0o755, "");
        for (name, kind, body, mode, link) in entries {
            if name.len() > 90 {
                let long = record("path", &format!("acme-site-abc/{name}"));
                push("PaxHeader", b'x', &long, 0o644, "");
                push("acme-site-abc/placeholder", *kind, body, *mode, link);
            } else {
                push(&format!("acme-site-abc/{name}"), *kind, body, *mode, link);
            }
        }
        tar.extend_from_slice(&[0u8; 1024]);
        let mut gz = GzEncoder::new(Vec::new(), Compression::fast());
        gz.write_all(&tar).unwrap();
        gz.finish().unwrap()
    }

    #[test]
    fn imports_a_github_archive_with_long_names_links_and_large_files() {
        let temp = tempfile::tempdir().unwrap();
        let db = temp.path().join("artifacts");
        let long = format!("src/{}/page.tsx", "deep".repeat(30));
        let big = vec![b'x'; 200_000];
        let gz = archive(
            &[
                ("README.md", b'0', b"# Site\n", 0o644, ""),
                ("src/app/[slug]/page.tsx", b'0', &big, 0o644, ""),
                (&long, b'0', b"long", 0o644, ""),
                ("bin/run", b'0', b"#!/bin/sh\n", 0o755, ""),
                ("docs/latest", b'2', b"", 0o777, "../README.md"),
                ("docs/readme", b'2', b"", 0o777, "index.md"),
                ("dev/null", b'3', b"", 0o644, ""),
            ],
            &"a".repeat(40),
        );
        let store = || Store::open(&db, "agent/acme/a").unwrap();
        let sha = "a".repeat(40);
        let (head, out) = import(store(), &gz[..], &sha).unwrap();
        let mut tree = Tree::open(store(), &head).unwrap();
        assert_eq!((out.files, out.skipped_count), (4, 2));
        assert_eq!(out.skipped, ["docs/latest", "dev/null"]);
        assert!(tree.read_file("stale.txt").is_err());
        assert_eq!(
            tree.read_file("src/app/[slug]/page.tsx").unwrap().len(),
            200_000
        );
        assert_eq!(tree.read_file(&long).unwrap(), b"long");
        assert_eq!(tree.file_info("bin/run").unwrap(), (10, true));
        let len = gz.len();
        for end in [len / 2, len - 8, len - 1] {
            assert!(import(store(), &gz[..end], &sha).is_err());
        }
        let mut corrupt = gz.clone();
        corrupt[len - 8] ^= 1;
        assert!(import(store(), &corrupt[..], &sha).is_err());
        assert!(import(store(), &gz[..], &"f".repeat(40)).is_err());
        assert!(import(store(), &archive(&[], "")[..], &sha).is_err());
        let mut extra = gz.clone();
        extra.extend(&gz);
        assert!(import(store(), &extra[..], &sha).is_err());
    }

    #[test]
    fn expands_beyond_the_guest_resident_limit() {
        let data = vec![1; 1 << 20];
        let names: Vec<_> = (0..66).map(|i| format!("data/{i}")).collect();
        let files: Vec<_> = names
            .iter()
            .map(|n| (n.as_str(), b'0', data.as_slice(), 0o644, ""))
            .collect();
        let dir = tempfile::tempdir().unwrap();
        let store = || Store::open(&dir.path().join("db"), "a").unwrap();
        let sha = "a".repeat(40);
        let (root, out) = import(store(), &archive(&files, &sha)[..], &sha).unwrap();
        assert_eq!(out.bytes, 66 << 20);
        assert_eq!(
            Tree::open(store(), &root)
                .unwrap()
                .read_range("data/65", 0, 8)
                .unwrap(),
            [1; 8]
        );
    }
}
