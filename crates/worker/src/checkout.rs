//! Host copies of durable workspaces for native guests. Each object keeps one
//! directory that moves from revision to revision, so a command pays for what
//! changed since the last one. The artifact store remains the authority. A copy
//! is disposable, and a command only ever sees it read-only.
use regional_workspace::{ArtifactCache, Result, Tree};
use std::{
    collections::HashMap,
    fs::{self, DirBuilder, File},
    io,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, MutexGuard,
    },
};

const MAX_COPIES: usize = 64;

#[derive(Default)]
pub struct Copy {
    held: Option<(PathBuf, String)>,
    used: u64,
}

impl Copy {
    pub fn path(&self) -> &Path {
        &self.held.as_ref().expect("prepared copy").0
    }

    fn discard(&mut self) {
        if let Some((path, _)) = self.held.take() {
            if let Err(e) = remove(&path) {
                eprintln!("worker could not remove a workspace copy: {e}");
            }
        }
    }
}

/// A private directory that lasts as long as this process.
pub struct Scratch {
    dir: PathBuf,
    // Lets a later process tell that this one is gone.
    _lock: File,
}

impl Scratch {
    /// Create one below `parent` and remove those left by workers that are gone.
    pub fn open(parent: &Path) -> io::Result<Self> {
        let private = |path: &Path| DirBuilder::new().mode(0o700).create(path);
        match private(parent) {
            Err(e) if e.kind() != io::ErrorKind::AlreadyExists => return Err(e),
            _ => {}
        }
        for entry in fs::read_dir(parent)? {
            let path = entry?.path();
            // A directory without a lock file is still being created.
            let Ok(lock) = File::open(path.join("lock")) else {
                continue;
            };
            if lock.try_lock().is_ok() {
                remove(&path)?;
            }
        }
        let mut random = [0; 8];
        getrandom::fill(&mut random).map_err(|e| io::Error::other(e.to_string()))?;
        let dir = parent.join(format!("{:016x}", u64::from_ne_bytes(random)));
        private(&dir)?;
        let staged = dir.join("starting");
        let lock = File::create(&staged)?;
        lock.try_lock().map_err(io::Error::other)?;
        fs::rename(staged, dir.join("lock"))?;
        Ok(Self { dir, _lock: lock })
    }

    pub fn path(&self) -> &Path {
        &self.dir
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = remove(&self.dir);
    }
}

/// Remove a tree even if a command took away its owner's access to parts of it.
pub fn remove(dir: &Path) -> io::Result<()> {
    fn reopen(dir: &Path) -> io::Result<()> {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                reopen(&entry.path())?;
            }
        }
        Ok(())
    }
    match fs::remove_dir_all(dir) {
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            reopen(dir)?;
            fs::remove_dir_all(dir)
        }
        result => result,
    }
}

pub struct Checkouts {
    scratch: Scratch,
    next: AtomicU64,
    copies: Mutex<HashMap<String, Arc<Mutex<Copy>>>>,
}

impl Checkouts {
    pub fn open(parent: &Path) -> io::Result<Self> {
        Ok(Self {
            scratch: Scratch::open(parent)?,
            next: AtomicU64::new(0),
            copies: Mutex::default(),
        })
    }

    /// An input with no files, for checking that a sandbox can start.
    pub fn empty(&self) -> io::Result<PathBuf> {
        let path = self.scratch.path().join("empty");
        match DirBuilder::new().mode(0o755).create(&path) {
            Err(e) if e.kind() != io::ErrorKind::AlreadyExists => Err(e),
            _ => Ok(path),
        }
    }

    pub fn slot(&self, key: &str) -> Arc<Mutex<Copy>> {
        let mut copies = self.copies.lock().unwrap_or_else(|e| e.into_inner());
        let used = self.next.fetch_add(1, Ordering::Relaxed);
        let slot = copies.entry(key.to_owned()).or_default().clone();
        slot.lock().unwrap_or_else(|e| e.into_inner()).used = used;
        while copies.len() > MAX_COPIES {
            // Skip copies in use, including the one just selected.
            let oldest = copies
                .iter()
                .filter(|(_, slot)| Arc::strong_count(slot) == 1)
                .filter_map(|(key, slot)| Some((slot.try_lock().ok()?.used, key.clone())))
                .min();
            let Some((_, key)) = oldest else {
                break;
            };
            if let Some(slot) = copies.remove(&key) {
                slot.lock().unwrap_or_else(|e| e.into_inner()).discard();
            }
        }
        slot
    }

    /// Bring an object's copy to `digest`. Hold the result while a guest runs.
    pub fn prepare<'a>(
        &self,
        slot: &'a Mutex<Copy>,
        cache: &ArtifactCache,
        key: &str,
        digest: &str,
    ) -> Result<MutexGuard<'a, Copy>> {
        let mut copy = slot.lock().unwrap_or_else(|e| e.into_inner());
        if copy.held.as_ref().is_some_and(|(_, held)| held == digest) {
            return Ok(copy);
        }
        let open = |digest: &str| cache.open(key).and_then(|store| Tree::open(store, digest));
        let mut tree = open(digest)?;
        // An update that fails partway leaves neither revision, so start over.
        if let Some((path, held)) = &mut copy.held {
            let updated = open(held).and_then(|mut old| tree.checkout(Some(&mut old), path));
            if updated.is_ok() {
                *held = digest.to_owned();
                return Ok(copy);
            }
        }
        copy.discard();
        let path = self
            .scratch
            .path()
            .join(self.next.fetch_add(1, Ordering::Relaxed).to_string());
        DirBuilder::new()
            .mode(0o755)
            .create(&path)
            .map_err(|_| "EIO")?;
        copy.held = Some((path.clone(), digest.to_owned()));
        if let Err(e) = tree.checkout(None, &path) {
            copy.discard();
            return Err(e);
        }
        Ok(copy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copies_follow_revisions_and_recover_from_damage() {
        let temp = tempfile::tempdir().unwrap();
        let cache = ArtifactCache::new(temp.path().join("db"));
        let key = "agent/t/a";
        let commit = |base: Option<&str>, text: &[u8]| {
            let store = cache.open(key).unwrap();
            let mut tree = match base {
                Some(digest) => Tree::open(store, digest).unwrap(),
                None => Tree::empty(store),
            };
            tree.write_file("src/a", text).unwrap();
            tree.finish().unwrap().0
        };
        let first = commit(None, b"one");
        let second = commit(Some(&first), b"two");
        let copies = Checkouts::open(&temp.path().join("copies")).unwrap();
        let slot = copies.slot(key);
        let read = |digest: &str| {
            let copy = copies.prepare(&slot, &cache, key, digest).unwrap();
            let text = fs::read(copy.path().join("src/a")).unwrap();
            (copy.path().to_owned(), text)
        };
        let (path, text) = read(&first);
        assert_eq!(text, b"one");
        assert_eq!(read(&second), (path.clone(), b"two".to_vec()));
        // A lost file makes the next update fail and forces a new copy.
        fs::remove_dir_all(path.join("src")).unwrap();
        let (rebuilt, text) = read(&first);
        assert_eq!(text, b"one");
        assert_ne!(rebuilt, path);
        assert!(!path.exists());
        assert!(copies.prepare(&slot, &cache, key, &"0".repeat(64)).is_err());
        assert_eq!(read(&first).1, b"one");
    }

    #[test]
    fn idle_copies_are_evicted_and_dead_workers_leave_nothing() {
        let temp = tempfile::tempdir().unwrap();
        let parent = temp.path().join("copies");
        let cache = ArtifactCache::new(temp.path().join("db"));
        let copies = Checkouts::open(&parent).unwrap();
        let empty = Tree::empty(cache.open("agent/t/x").unwrap())
            .finish()
            .unwrap()
            .0;
        let busy = copies.slot("agent/t/busy");
        for i in 0..MAX_COPIES + 5 {
            let key = format!("agent/t/{i}");
            Tree::empty(cache.open(&key).unwrap()).finish().unwrap();
            let slot = copies.slot(&key);
            drop(copies.prepare(&slot, &cache, &key, &empty).unwrap());
        }
        let kept = copies.copies.lock().unwrap();
        assert_eq!(kept.len(), MAX_COPIES);
        assert!(kept.contains_key("agent/t/busy"));
        drop(kept);
        drop(busy);

        // Another live worker is left alone. A dead one is cleaned up.
        let dead = parent.join("dead");
        fs::create_dir(&dead).unwrap();
        File::create(dead.join("lock")).unwrap();
        let other = Checkouts::open(&parent).unwrap();
        assert!(!dead.exists());
        assert!(copies.scratch.path().exists());
        drop((copies, other));
        assert_eq!(fs::read_dir(&parent).unwrap().count(), 0);
    }
}
