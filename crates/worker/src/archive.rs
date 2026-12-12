//! Bounded reader for GitHub source archives (gzip-compressed tar). Only regular
//! files, relative symlinks and the pax/GNU long-name records GitHub emits are
//! kept. Everything else is skipped and reported, never written to the host.
use flate2::read::GzDecoder;
use regional_workspace::Tree;
use std::io::Read;

pub(crate) const MAX_COMPRESSED: u64 = 256 << 20;
const MAX_EXPANDED: u64 = 1 << 30;
const MAX_ENTRY: u64 = 8 << 20;
const MAX_RECORD: u64 = 1 << 20;
const MAX_SKIPPED: usize = 50;

#[derive(Debug, Default)]
pub(crate) struct Imported {
    pub files: usize,
    pub bytes: usize,
    pub skipped: Vec<String>,
    pub skipped_count: usize,
    pub commit: Option<String>,
}
impl Imported {
    fn skip(&mut self, path: String) {
        self.skipped_count += 1;
        if self.skipped.len() < MAX_SKIPPED {
            self.skipped.push(path);
        }
    }
}

type Result<T> = std::result::Result<T, &'static str>;

fn fill(input: &mut impl Read, buf: &mut [u8]) -> Result<bool> {
    let mut read = 0;
    while read < buf.len() {
        match input.read(&mut buf[read..]) {
            Ok(0) if read == 0 => return Ok(false),
            Ok(0) => return Err("truncated_archive"),
            Ok(n) => read += n,
            Err(_) => return Err("invalid_archive"),
        }
    }
    Ok(true)
}
fn data(input: &mut impl Read, size: u64, keep: bool) -> Result<Vec<u8>> {
    let padded = size.div_ceil(512) * 512;
    let mut out = Vec::new();
    let mut left = padded;
    let mut chunk = [0u8; 8192];
    while left > 0 {
        let n = left.min(chunk.len() as u64) as usize;
        if !fill(input, &mut chunk[..n])? {
            return Err("truncated_archive");
        }
        if keep {
            let used = (padded - left) as usize;
            let wanted = (size as usize).saturating_sub(used).min(n);
            out.extend_from_slice(&chunk[..wanted]);
        }
        left -= n as u64;
    }
    Ok(out)
}
fn text(field: &[u8]) -> String {
    let end = field.iter().position(|&b| b == 0).unwrap_or(field.len());
    String::from_utf8_lossy(&field[..end]).into_owned()
}
fn octal(field: &[u8]) -> Result<u64> {
    let digits = text(field);
    let digits = digits.trim_matches(|c: char| c == ' ' || c == '\0');
    if digits.is_empty() {
        return Ok(0);
    }
    u64::from_str_radix(digits, 8).map_err(|_| "invalid_archive")
}
fn pax(record: &[u8], key: &str) -> Option<String> {
    let mut rest = record;
    while !rest.is_empty() {
        let space = rest.iter().position(|&b| b == b' ')?;
        let len: usize = std::str::from_utf8(&rest[..space]).ok()?.parse().ok()?;
        if len <= space || len > rest.len() {
            return None;
        }
        let line = std::str::from_utf8(&rest[space + 1..len])
            .ok()?
            .trim_end_matches('\n');
        if let Some((k, v)) = line.split_once('=') {
            if k == key {
                return Some(v.to_string());
            }
        }
        rest = &rest[len..];
    }
    None
}
// GitHub archives wrap the tree in one top-level directory.
fn relative(path: &str) -> Option<String> {
    let path = path.trim_end_matches('/');
    let (_, rest) = path.split_once('/')?;
    (!rest.is_empty()).then(|| rest.to_string())
}

pub(crate) fn import(tree: &mut Tree, gz: impl Read) -> Result<Imported> {
    let mut input = GzDecoder::new(gz).take(MAX_EXPANDED);
    tree.clear();
    let mut out = Imported::default();
    let (mut long_name, mut long_link) = (None::<String>, None::<String>);
    let mut header = [0u8; 512];
    loop {
        if !fill(&mut input, &mut header)? {
            return Err("truncated_archive");
        }
        if header.iter().all(|&b| b == 0) {
            return Ok(out);
        }
        let expected = octal(&header[148..156])?;
        let sum: u64 = header
            .iter()
            .enumerate()
            .map(|(i, &b)| {
                if (148..156).contains(&i) {
                    32
                } else {
                    b as u64
                }
            })
            .sum();
        if sum != expected {
            return Err("invalid_archive");
        }
        let size = octal(&header[124..136])?;
        let mode = octal(&header[100..108])?;
        let mut name = text(&header[..100]);
        let prefix = text(&header[345..500]);
        if &header[257..262] == b"ustar" && !prefix.is_empty() {
            name = format!("{prefix}/{name}");
        }
        let kind = header[156];
        if matches!(kind, b'x' | b'g' | b'L' | b'K') {
            if size > MAX_RECORD {
                return Err("invalid_archive");
            }
            let record = data(&mut input, size, true)?;
            match kind {
                b'x' => {
                    long_name = pax(&record, "path").or(long_name);
                    long_link = pax(&record, "linkpath").or(long_link);
                }
                b'g' => out.commit = pax(&record, "comment").or(out.commit.take()),
                b'L' => long_name = Some(text(&record)),
                _ => long_link = Some(text(&record)),
            }
            continue;
        }
        let full = long_name.take().unwrap_or(name);
        let link = long_link.take().unwrap_or_else(|| text(&header[157..257]));
        let Some(path) = relative(&full) else {
            data(&mut input, size, false)?;
            continue;
        };
        match kind {
            b'0' | 0 | b'7' if size <= MAX_ENTRY => {
                let bytes = data(&mut input, size, true)?;
                match tree.write_file(&path, &bytes) {
                    Ok(()) => {
                        if mode & 0o111 != 0 {
                            tree.set_executable(&path, true)?;
                        }
                        out.files += 1;
                        out.bytes += bytes.len();
                    }
                    Err("ENOSPC") => return Err("repository_too_large"),
                    Err("EIO") => return Err("EIO"),
                    Err(_) => out.skip(path),
                }
            }
            b'5' => {
                data(&mut input, size, false)?;
            }
            b'2' => {
                data(&mut input, size, false)?;
                if tree.symlink(&path, &link).is_err() {
                    out.skip(path);
                }
            }
            _ => {
                data(&mut input, size, false)?;
                out.skip(path);
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use flate2::{write::GzEncoder, Compression};
    use regional_workspace::Store;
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
        let mut tree = Tree::empty(Store::open(&db, "agent/acme/a").unwrap());
        tree.write_file("stale.txt", b"old").unwrap();
        let out = import(&mut tree, &gz[..]).unwrap();
        assert_eq!(out.commit.as_deref(), Some("a".repeat(40).as_str()));
        assert_eq!((out.files, out.skipped_count), (4, 2));
        assert_eq!(out.skipped, ["docs/latest", "dev/null"]);
        assert!(tree.read_file("stale.txt").is_err());
        assert_eq!(
            tree.read_file("src/app/[slug]/page.tsx").unwrap().len(),
            200_000
        );
        assert_eq!(tree.read_file(&long).unwrap(), b"long");
        assert_eq!(tree.file_info("bin/run").unwrap(), (10, true));
        let mut corrupt = gz.clone();
        corrupt.truncate(gz.len() / 2);
        assert!(import(&mut tree, &corrupt[..]).is_err());
    }

    #[test]
    fn native_changes_and_chunked_reads_see_edits_since_the_import() {
        use base64::Engine;
        use regional_agent::Tool;
        let temp = tempfile::tempdir().unwrap();
        let db = temp.path().join("artifacts");
        let store = || Store::open(&db, "agent/acme/a").unwrap();
        let gz = archive(
            &[("README.md", b'0', b"# Site\n", 0o644, "")],
            &"b".repeat(40),
        );
        let mut tree = Tree::empty(store());
        import(&mut tree, &gz[..]).unwrap();
        let (base, _) = tree.finish().unwrap();
        let mut tree = Tree::open(store(), &base).unwrap();
        let big: Vec<u8> = (0..50_000u32).map(|i| (i % 251) as u8).collect();
        tree.write_file("src/app/[slug]/page.tsx", &big).unwrap();
        tree.delete_file("README.md").unwrap();
        let (head, _) = tree.finish().unwrap();
        let mut open = |d: &str| Tree::open(store(), d);
        let mut tree = Tree::open(store(), &head).unwrap();
        let changes =
            crate::tree::native(&mut tree, &Tool::Changes { base: base.clone() }, &mut open)
                .unwrap();
        assert_eq!(changes["total"], 2);
        assert_eq!(changes["changes"][0]["path"], "README.md");
        assert_eq!(changes["changes"][0]["status"], "deleted");
        assert_eq!(changes["changes"][1]["size"], 50_000);
        let mut read = Vec::new();
        loop {
            let tool = Tool::ReadBlob {
                path: "src/app/[slug]/page.tsx".into(),
                offset: read.len() as u64,
            };
            let chunk = crate::tree::native(&mut tree, &tool, &mut open).unwrap();
            assert!(chunk.to_string().len() < 32 * 1024);
            let data = chunk["data"].as_str().unwrap();
            read.extend(
                base64::engine::general_purpose::STANDARD
                    .decode(data)
                    .unwrap(),
            );
            if chunk["eof"] == true {
                break;
            }
        }
        assert_eq!(read, big);
        let write = |offset: u64, data: &[u8], truncate: bool| Tool::WriteBlob {
            path: "notes/new.md".into(),
            offset,
            data: base64::engine::general_purpose::STANDARD.encode(data),
            truncate,
        };
        crate::tree::native(&mut tree, &write(0, b"hello ", true), &mut open).unwrap();
        let done = crate::tree::native(&mut tree, &write(6, b"world", false), &mut open).unwrap();
        assert_eq!(done["size"], 11);
        assert_eq!(tree.read_file("notes/new.md").unwrap(), b"hello world");
        crate::tree::native(&mut tree, &write(0, b"hi", true), &mut open).unwrap();
        assert_eq!(tree.read_file("notes/new.md").unwrap(), b"hi");
    }
}
