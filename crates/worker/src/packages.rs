//! Installed npm packages, shared by every workspace with the same lockfile.
//!
//! The worker installs them itself, in its own sandbox and from nothing but the
//! manifests, so no command can influence what another one gets. Commands see
//! them read-only. The lockfile is what a workspace saves.
use crate::checkout::{self, Scratch};
use regional_profiles::Profile;
use regional_workspace::Tree;
use ring::digest::{Context, SHA256};
use serde::Deserialize;
use std::{
    collections::{HashMap, HashSet},
    fs::{self, DirBuilder, File, FileTimes},
    io,
    num::NonZeroU32,
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Condvar, Mutex,
    },
    time::{Duration, Instant, SystemTime},
};

const MAX_MANIFEST: usize = 8 << 20;
/// A broken lockfile should not cost every command a full attempt.
const RETRY_AFTER: Duration = Duration::from_secs(60);
/// Leave the host this much disk whatever a command writes.
const DISK_RESERVE: u64 = 1 << 30;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    /// The gateway's Unix socket.
    pub registry: PathBuf,
    pub cache: PathBuf,
    cache_gib: Option<NonZeroU32>,
    install_seconds: Option<NonZeroU32>,
}

impl Settings {
    pub fn install_seconds(&self) -> u64 {
        self.install_seconds.map_or(300, |n| n.get().into())
    }

    pub fn validate(&self) -> Result<(), String> {
        if !self.registry.is_absolute() || !self.cache.is_absolute() {
            return Err("packages paths must be absolute".into());
        }
        if self.install_seconds() > 1800 {
            return Err("install_seconds must be 1..1800".into());
        }
        Ok(())
    }
}

/// What an install reads, and how to run it.
pub struct Inputs {
    files: Vec<(String, Vec<u8>)>,
    pub command: &'static str,
}

impl Inputs {
    /// `None` when the project has no lockfile this toolchain can install from,
    /// or saved its own packages.
    pub fn find(tree: &mut Tree, profile: Profile) -> regional_workspace::Result<Option<Self>> {
        let (locks, command) = match profile {
            Profile::Bun => (["bun.lock", "bun.lockb"], "bun install --frozen-lockfile"),
            Profile::Node => (
                ["package-lock.json", "npm-shrinkwrap.json"],
                "npm ci --loglevel=error",
            ),
            _ => return Ok(None),
        };
        let mut read = |path: &str| match tree.file_info(path) {
            Ok((size, _)) if size > MAX_MANIFEST => Err("EFBIG"),
            Ok(_) => tree.read_file(path).map(|bytes| Some(bytes.to_vec())),
            Err("ENOENT" | "ENOTDIR") => Ok(None),
            Err(e) => Err(e),
        };
        let Some(manifest) = read("package.json")? else {
            return Ok(None);
        };
        let mut lock = None;
        for name in locks {
            if let Some(bytes) = read(name)? {
                lock = Some((name.to_owned(), bytes));
                break;
            }
        }
        let Some(lock) = lock else {
            return Ok(None);
        };
        if tree.file_info("node_modules") != Err("ENOENT") {
            return Ok(None);
        }
        let monorepo = serde_json::from_slice::<serde_json::Value>(&manifest)
            .is_ok_and(|v| v.get("workspaces").is_some());
        let mut files = vec![("package.json".to_owned(), manifest), lock];
        if monorepo {
            for path in tree.list_files(65536)? {
                let nested = path.ends_with("/package.json")
                    && !path.split('/').any(|part| part == "node_modules");
                if nested && tree.file_info(&path)?.0 <= MAX_MANIFEST {
                    let bytes = tree.read_file(&path)?.to_vec();
                    files.push((path, bytes));
                }
            }
        }
        Ok(Some(Self { files, command }))
    }

    pub fn key(&self, image: &str) -> String {
        let mut hash = Context::new(&SHA256);
        let mut part = |bytes: &[u8]| {
            hash.update(&(bytes.len() as u64).to_be_bytes());
            hash.update(bytes);
        };
        part(b"packages-v1");
        part(image.as_bytes());
        part(self.command.as_bytes());
        for (path, bytes) in &self.files {
            part(path.as_bytes());
            part(bytes);
        }
        let digest = hash.finish();
        digest.as_ref().iter().map(|b| format!("{b:02x}")).collect()
    }
}

/// Keeps one installation from being evicted while a command uses it.
pub struct Lease {
    path: PathBuf,
    _lock: File,
}

impl Lease {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// A private directory for one command's edits, removed afterwards.
pub struct Edits(PathBuf);

impl Edits {
    pub fn path(&self) -> &Path {
        &self.0
    }

    pub fn disk_is_low(&self) -> bool {
        free_bytes(&self.0).is_ok_and(|free| free < DISK_RESERVE)
    }
}

impl Drop for Edits {
    fn drop(&mut self) {
        if let Err(e) = checkout::remove(&self.0) {
            eprintln!("worker could not remove a command's edits: {e}");
        }
    }
}

fn free_bytes(path: &Path) -> io::Result<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    let mut info = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the path is terminated and statvfs initializes info on success.
    unsafe {
        if libc::statvfs(path.as_ptr(), info.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error());
        }
        let info = info.assume_init();
        Ok(info.f_bavail * info.f_frsize)
    }
}

/// Run the installer on a project, leaving its files in the given directory.
pub type Install<'a> =
    dyn FnMut(&Path, &Edits, &mut dyn FnMut() -> bool) -> Result<(), String> + 'a;

pub enum Outcome {
    Ready(Lease),
    Failed(String),
    Stopped,
}

pub struct Packages {
    layers: PathBuf,
    scratch: Scratch,
    limit: u64,
    next: AtomicU64,
    installing: Mutex<HashSet<String>>,
    finished: Condvar,
    failed: Mutex<HashMap<String, (Instant, String)>>,
}

impl Packages {
    pub fn open(settings: &Settings) -> io::Result<Self> {
        let layers = settings.cache.join("layers");
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&layers)?;
        Ok(Self {
            layers,
            scratch: Scratch::open(&settings.cache.join("running"))?,
            limit: u64::from(settings.cache_gib.map_or(20, NonZeroU32::get)) << 30,
            next: AtomicU64::new(0),
            installing: Mutex::default(),
            finished: Condvar::new(),
            failed: Mutex::default(),
        })
    }

    pub fn edits(&self) -> io::Result<Edits> {
        let name = self.next.fetch_add(1, Ordering::Relaxed);
        let path = self.scratch.path().join(format!("edits-{name}"));
        DirBuilder::new().mode(0o700).create(&path)?;
        Ok(Edits(path))
    }

    /// Return the installation for `key`, running `install` if there is none.
    /// Others that need the same one wait for it instead of repeating it.
    pub fn prepare(
        &self,
        key: &str,
        inputs: &Inputs,
        stop: &mut dyn FnMut() -> bool,
        install: &mut Install<'_>,
    ) -> io::Result<Outcome> {
        let _turn = loop {
            if let Some(lease) = self.lease(key)? {
                return Ok(Outcome::Ready(lease));
            }
            let failed = lock(&self.failed).get(key).cloned();
            if let Some((_, reason)) = failed.filter(|(at, _)| at.elapsed() < RETRY_AFTER) {
                return Ok(Outcome::Failed(reason));
            }
            let mut installing = lock(&self.installing);
            if installing.insert(key.to_owned()) {
                break Turn {
                    packages: self,
                    key,
                };
            }
            let pause = Duration::from_millis(100);
            drop(self.finished.wait_timeout(installing, pause));
            if stop() {
                return Ok(Outcome::Stopped);
            }
        };
        // It may have finished between the check and taking the turn.
        if let Some(lease) = self.lease(key)? {
            return Ok(Outcome::Ready(lease));
        }
        let edits = self.edits()?;
        let project = edits.path().join("project");
        for (path, bytes) in &inputs.files {
            let path = project.join(path);
            fs::create_dir_all(path.parent().expect("manifest path"))?;
            fs::write(path, bytes)?;
        }
        let output = edits.path().join("output");
        DirBuilder::new().mode(0o700).create(&output)?;
        let output = Edits(output);
        if let Err(reason) = install(&project, &output, stop) {
            if stop() {
                return Ok(Outcome::Stopped);
            }
            let mut failed = lock(&self.failed);
            failed.retain(|_, (at, _)| at.elapsed() < RETRY_AFTER);
            failed.insert(key.to_owned(), (Instant::now(), reason.clone()));
            return Ok(Outcome::Failed(reason));
        }
        let layer = edits.path().join("layer");
        fs::create_dir(&layer)?;
        let upper = output.path().join("upper");
        let bytes = collect(&upper, &layer, Path::new(""))?;
        self.publish(key, &layer, bytes)?;
        match self.lease(key)? {
            Some(lease) => Ok(Outcome::Ready(lease)),
            None => Err(io::Error::other("the installation disappeared")),
        }
    }

    fn record(&self, key: &str) -> PathBuf {
        self.layers.join(format!("{key}.size"))
    }

    fn lease(&self, key: &str) -> io::Result<Option<Lease>> {
        let path = self.layers.join(key);
        loop {
            let dir = match File::open(&path) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
                result => result?,
            };
            dir.lock_shared()?;
            // Eviction moves the directory away while holding this lock.
            let current = fs::metadata(&path).map(|m| (m.dev(), m.ino())).ok();
            let locked = dir.metadata().map(|m| (m.dev(), m.ino()))?;
            if current != Some(locked) {
                continue;
            }
            let used = FileTimes::new().set_modified(SystemTime::now());
            let _ = File::open(self.record(key)).and_then(|file| file.set_times(used));
            return Ok(Some(Lease { path, _lock: dir }));
        }
    }

    fn publish(&self, key: &str, layer: &Path, bytes: u64) -> io::Result<()> {
        fs::write(self.record(key), bytes.to_string())?;
        match fs::rename(layer, self.layers.join(key)) {
            // Another worker on this host installed the same packages first.
            Err(_) if self.layers.join(key).is_dir() => {}
            result => result?,
        }
        self.evict(key)
    }

    fn evict(&self, keep: &str) -> io::Result<()> {
        let mut found = Vec::new();
        for entry in fs::read_dir(&self.layers)? {
            let path = entry?.path();
            if path.extension().is_some_and(|e| e == "size") {
                // Another worker may be evicting the same one.
                if let (Ok(meta), Ok(size)) = (path.metadata(), fs::read_to_string(&path)) {
                    found.push((meta.modified()?, size.parse::<u64>().unwrap_or(0), path));
                }
            }
        }
        found.sort();
        let mut total: u64 = found.iter().map(|(_, size, _)| size).sum();
        for (_, size, record) in found {
            if total <= self.limit {
                break;
            }
            let layer = record.with_extension("");
            if layer.file_name().is_some_and(|name| name == keep) {
                continue;
            }
            if let Ok(dir) = File::open(&layer) {
                if dir.try_lock().is_err() {
                    continue; // In use.
                }
                let edits = self.edits()?;
                fs::rename(&layer, edits.path().join("evicted"))?;
            }
            let _ = fs::remove_file(record);
            total -= size;
        }
        Ok(())
    }
}

struct Turn<'a> {
    packages: &'a Packages,
    key: &'a str,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        lock(&self.packages.installing).remove(self.key);
        self.packages.finished.notify_all();
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// Move every `node_modules` out of an install's edits, at the same paths.
fn collect(from: &Path, to: &Path, at: &Path) -> io::Result<u64> {
    let mut bytes = 0;
    for entry in fs::read_dir(from.join(at))? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let path = at.join(entry.file_name());
        if entry.file_name() == "node_modules" {
            fs::create_dir_all(to.join(at))?;
            fs::rename(entry.path(), to.join(&path))?;
            bytes += disk_bytes(&to.join(&path))?;
        } else {
            bytes += collect(from, to, &path)?;
        }
    }
    Ok(bytes)
}

fn disk_bytes(path: &Path) -> io::Result<u64> {
    let meta = path.symlink_metadata()?;
    let mut bytes = meta.blocks() * 512;
    if meta.is_dir() {
        for entry in fs::read_dir(path)? {
            bytes += disk_bytes(&entry?.path())?;
        }
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use regional_workspace::ArtifactCache;
    use std::sync::atomic::AtomicUsize;

    fn tree(temp: &Path, files: &[(&str, &str)]) -> Tree {
        let cache = ArtifactCache::new(temp.join("db"));
        let mut tree = Tree::empty(cache.open("agent/t/a").unwrap());
        for (path, text) in files {
            tree.write_file(path, text.as_bytes()).unwrap();
        }
        tree
    }

    #[test]
    fn only_manifests_and_the_image_decide_which_installation_is_used() {
        let temp = tempfile::tempdir().unwrap();
        let find = |files: &[(&str, &str)], profile| {
            Inputs::find(&mut tree(temp.path(), files), profile).unwrap()
        };
        let base = [("package.json", "{}"), ("bun.lock", "l"), ("src/a", "1")];
        let key = |files: &[(&str, &str)]| find(files, Profile::Bun).unwrap().key("image");
        let first = key(&base);
        assert_eq!(first, key(&[base[0], base[1], ("src/a", "2"), ("b", "3")]));
        assert_ne!(first, key(&[base[0], ("bun.lock", "m")]));
        assert_ne!(first, key(&[("package.json", "{ }"), base[1]]));
        assert_ne!(first, find(&base, Profile::Bun).unwrap().key("other image"));
        assert!(find(&base, Profile::Node).is_none());
        assert!(find(&base, Profile::Python).is_none());
        assert!(find(&base[..1], Profile::Bun).is_none());
        assert!(find(&[base[0], base[1], ("node_modules/x", "")], Profile::Bun).is_none());

        let workspaces = ("package.json", r#"{"workspaces":["apps/*"]}"#);
        let nested = |text| [workspaces, base[1], ("apps/a/package.json", text)];
        assert_ne!(key(&nested("{}")), key(&nested("{ }")));
    }

    #[test]
    fn concurrent_commands_share_one_install_and_failures_are_remembered() {
        let temp = tempfile::tempdir().unwrap();
        let settings: Settings = serde_json::from_value(serde_json::json!({
            "registry": "/unused", "cache": temp.path().join("packages")
        }))
        .unwrap();
        let packages = Packages::open(&settings).unwrap();
        let files = [("package.json", "{}"), ("bun.lock", "l")];
        let inputs = Inputs::find(&mut tree(temp.path(), &files), Profile::Bun)
            .unwrap()
            .unwrap();
        let installs = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let outcome = packages
                        .prepare("k", &inputs, &mut || false, &mut |project, output, _| {
                            installs.fetch_add(1, Ordering::Relaxed);
                            assert_eq!(fs::read(project.join("bun.lock")).unwrap(), b"l");
                            std::thread::sleep(Duration::from_millis(100));
                            for path in ["node_modules/x", "apps/a/node_modules/y", "dist"] {
                                fs::create_dir_all(output.path().join("upper").join(path)).unwrap();
                            }
                            Ok(())
                        })
                        .unwrap();
                    let Outcome::Ready(lease) = outcome else {
                        panic!("no installation")
                    };
                    assert!(lease.path().join("node_modules/x").is_dir());
                    assert!(lease.path().join("apps/a/node_modules/y").is_dir());
                    assert!(!lease.path().join("dist").exists());
                });
            }
        });
        assert_eq!(installs.load(Ordering::Relaxed), 1);

        let mut attempts = 0;
        for _ in 0..3 {
            let outcome = packages
                .prepare("bad", &inputs, &mut || false, &mut |_, _, _| {
                    attempts += 1;
                    Err("no such package".into())
                })
                .unwrap();
            assert!(matches!(outcome, Outcome::Failed(reason) if reason == "no such package"));
        }
        assert_eq!(attempts, 1);

        // An installation in use survives eviction. An idle one does not.
        let held = packages.lease("k").unwrap().unwrap();
        let packages = Packages {
            limit: 0,
            ..packages
        };
        packages.evict("other").unwrap();
        assert!(packages.lease("k").unwrap().is_some());
        drop(held);
        packages.evict("other").unwrap();
        assert!(packages.lease("k").unwrap().is_none());
        let running = fs::read_dir(packages.scratch.path()).unwrap().count();
        assert_eq!(running, 1, "only the lock file remains");
    }
}
