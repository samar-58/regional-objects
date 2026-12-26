//! Write a revision into a private host directory for a native sandbox.
//! The caller owns the directory and never lets a command write to it.
use super::*;
use std::{
    fs::{self, File, FileTimes, OpenOptions, Permissions},
    io::Write,
    os::unix::fs::{symlink, OpenOptionsExt, PermissionsExt},
    path::Path,
    time::{Duration, SystemTime},
};

impl Tree {
    /// Make `dir` match this revision. `current` is the revision it holds now,
    /// or `None` when it is empty. Subtrees with the same digest are skipped.
    /// Returns the bytes written. After an error the directory is unusable.
    pub fn checkout(&mut self, current: Option<&mut Tree>, dir: &Path) -> Result<usize> {
        if self.nodes.iter().any(|node| node.dirty) {
            return Err("ECONFLICT");
        }
        match current {
            Some(old) => self.sync(0, Some((old, 0)), dir),
            None => self.sync(0, None, dir),
        }
    }

    fn sync(&mut self, i: usize, old: Option<(&mut Tree, usize)>, dir: &Path) -> Result<usize> {
        // Loading a manifest validates every name, so joining one stays inside.
        let mine = self.directory(i)?.clone();
        let (mut old, theirs) = match old {
            Some((tree, j)) => {
                let entries = tree.directory(j)?.clone();
                (Some(tree), entries)
            }
            None => (None, Children::new()),
        };
        let kind = |tree: &Option<&mut Tree>, id: usize| {
            tree.as_ref().expect("old entry").nodes[id].entry.clone()
        };
        for (name, &id) in &theirs {
            let was = kind(&old, id).kind;
            let keep = mine.get(name).map(|&id| self.nodes[id].entry.kind) == Some(Kind::Dir);
            let path = dir.join(name);
            if was != Kind::Dir {
                let same = mine.get(name).is_some_and(|&id| {
                    let entry = &self.nodes[id].entry;
                    let before = kind(&old, *theirs.get(name).expect("old name"));
                    entry.kind == before.kind && entry.id == before.id && entry.mode == before.mode
                });
                if !same {
                    fs::remove_file(path).map_err(io)?;
                }
            } else if !keep {
                fs::remove_dir_all(path).map_err(io)?;
            }
        }
        let mut written = 0;
        for (name, &id) in &mine {
            let entry = self.nodes[id].entry.clone();
            let before = theirs.get(name).map(|&j| (j, kind(&old, j)));
            if before.as_ref().is_some_and(|(_, e)| {
                e.kind == entry.kind && e.id == entry.id && e.mode == entry.mode
            }) {
                continue;
            }
            let path = dir.join(name);
            match entry.kind {
                Kind::Dir => {
                    let same = before.filter(|(_, e)| e.kind == Kind::Dir);
                    if same.is_none() {
                        fs::create_dir(&path).map_err(io)?;
                    }
                    let old = match same {
                        Some((j, _)) => old.as_deref_mut().map(|tree| (tree, j)),
                        None => None,
                    };
                    written += self.sync(id, old, &path)?;
                    // The owner must be able to update and delete the copy.
                    let mode = Permissions::from_mode(entry.mode | 0o700);
                    fs::set_permissions(&path, mode).map_err(io)?;
                }
                Kind::File => written += self.write_out(&entry, &path)?,
                Kind::Symlink => symlink(&entry.id, &path).map_err(io)?,
            }
        }
        Ok(written)
    }

    /// Read verified parts from storage without retaining them in this attempt.
    fn write_out(&mut self, entry: &Entry, path: &Path) -> Result<usize> {
        if entry.size > MAX_FILE {
            return Err("EIO");
        }
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .map_err(io)?;
        if let Some(parts) = entry.id.strip_prefix("chunks:") {
            let ids = self.store.file_parts(parts, entry.size, &mut self.stats)?;
            for (index, id) in ids.into_iter().enumerate() {
                let length = (entry.size - index * CHUNK).min(CHUNK);
                self.append(&mut file, &id, length)?;
            }
        } else {
            self.append(&mut file, &entry.id, entry.size)?;
        }
        // Every unedited file has the same age, so tools see which are newer.
        let age = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
        file.set_times(FileTimes::new().set_modified(age))
            .map_err(io)?;
        file.set_permissions(Permissions::from_mode(entry.mode))
            .map_err(io)?;
        Ok(entry.size)
    }

    fn append(&mut self, file: &mut File, id: &str, length: usize) -> Result<()> {
        let bytes = self.store.blob(id, length, &mut self.stats)?;
        file.write_all(&bytes).map_err(io)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    /// Path, mode, and contents or link target of everything below `dir`.
    fn listing(dir: &Path) -> Vec<(String, u32, Vec<u8>)> {
        fn walk(root: &Path, dir: &Path, out: &mut Vec<(String, u32, Vec<u8>)>) {
            for entry in fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                let meta = path.symlink_metadata().unwrap();
                let name = path
                    .strip_prefix(root)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_owned();
                let body = if meta.is_symlink() {
                    fs::read_link(&path)
                        .unwrap()
                        .into_os_string()
                        .into_encoded_bytes()
                } else if meta.is_file() {
                    assert_eq!(meta.mtime(), 1);
                    fs::read(&path).unwrap()
                } else {
                    walk(root, &path, out);
                    Vec::new()
                };
                out.push((name, meta.mode() & 0o777, body));
            }
        }
        let mut out = Vec::new();
        walk(dir, dir, &mut out);
        out.sort();
        out
    }

    #[test]
    fn updating_a_checkout_matches_a_fresh_one_and_writes_only_changes() {
        let temp = tempfile::tempdir().unwrap();
        let db = temp.path().join("db");
        let store = || Store::open(&db, "agent/a/b").unwrap();
        let big = vec![7; CHUNK * 2 + 9];
        let mut tree = Tree::empty(store());
        tree.write_file("keep/large.bin", &big).unwrap();
        tree.write_file("src/main.ts", b"one").unwrap();
        tree.write_file("becomes-dir", b"file").unwrap();
        tree.write_file("becomes-file/inner", b"x").unwrap();
        tree.write_file("gone/deep/file", b"x").unwrap();
        tree.write_file("run.sh", b"#!/bin/sh").unwrap();
        tree.symlink("link", "src/main.ts").unwrap();
        let (first, _) = tree.finish().unwrap();

        let mut tree = Tree::open(store(), &first).unwrap();
        tree.write_file("src/main.ts", b"two!").unwrap();
        tree.set_executable("run.sh", true).unwrap();
        tree.delete_file("becomes-dir").unwrap();
        tree.write_file("becomes-dir/new", b"n").unwrap();
        tree.delete_file("becomes-file/inner").unwrap();
        tree.remove("becomes-file", true).unwrap();
        tree.write_file("becomes-file", b"f").unwrap();
        tree.delete_file("gone/deep/file").unwrap();
        tree.remove("gone/deep", true).unwrap();
        tree.remove("gone", true).unwrap();
        tree.delete_file("link").unwrap();
        tree.symlink("link", "run.sh").unwrap();
        let (second, _) = tree.finish().unwrap();

        let open = |digest: &str| Tree::open(store(), digest).unwrap();
        let (updated, fresh) = (temp.path().join("updated"), temp.path().join("fresh"));
        fs::create_dir(&updated).unwrap();
        fs::create_dir(&fresh).unwrap();
        assert!(open(&first).checkout(None, &updated).unwrap() > big.len());
        let written = open(&second)
            .checkout(Some(&mut open(&first)), &updated)
            .unwrap();
        // main.ts, run.sh, becomes-dir/new and becomes-file.
        assert_eq!(written, 4 + 9 + 1 + 1);
        open(&second).checkout(None, &fresh).unwrap();
        assert_eq!(listing(&updated), listing(&fresh));
        open(&first)
            .checkout(Some(&mut open(&second)), &updated)
            .unwrap();
        let names: Vec<_> = listing(&updated).into_iter().map(|(n, ..)| n).collect();
        assert!(names.contains(&"gone/deep/file".into()));
        assert_eq!(
            open(&first).checkout(Some(&mut open(&first)), &updated),
            Ok(0)
        );
    }
}
