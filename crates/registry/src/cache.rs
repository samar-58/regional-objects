//! Files named by a digest of the request. Each appears whole or not at all.
use ring::digest::{digest, SHA256};
use std::{
    collections::HashMap,
    fs::{self, DirBuilder, FileTimes},
    io,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, Weak,
    },
    time::{Duration, SystemTime},
};
use tokio::{io::AsyncWriteExt, sync::OwnedMutexGuard};

type Turn = tokio::sync::Mutex<()>;

pub struct Cache {
    dir: PathBuf,
    limit: u64,
    bytes: AtomicU64,
    next: AtomicU64,
    turns: Mutex<HashMap<String, Weak<Turn>>>,
}

/// Removed on drop unless it is published.
pub struct Partial {
    path: PathBuf,
    file: tokio::fs::File,
    bytes: u64,
}

impl Partial {
    pub async fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.bytes += bytes.len() as u64;
        self.file.write_all(bytes).await
    }
}

impl Drop for Partial {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

fn files(dir: &Path) -> io::Result<Vec<(SystemTime, u64, PathBuf)>> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        // Another download may replace or evict an entry during the scan.
        if let Ok(meta) = entry.metadata() {
            found.push((meta.modified()?, meta.len(), entry.path()));
        }
    }
    Ok(found)
}

impl Cache {
    pub fn open(dir: PathBuf, limit: u64) -> io::Result<Self> {
        DirBuilder::new().recursive(true).mode(0o700).create(&dir)?;
        let mut bytes = 0;
        for (_, size, path) in files(&dir)? {
            if path.extension().is_some_and(|e| e == "partial") {
                fs::remove_file(path)?;
            } else {
                bytes += size;
            }
        }
        Ok(Self {
            dir,
            limit,
            bytes: bytes.into(),
            next: AtomicU64::new(0),
            turns: Mutex::default(),
        })
    }

    fn path(&self, key: &str) -> PathBuf {
        let name: String = digest(&SHA256, key.as_bytes())
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        self.dir.join(name)
    }

    /// Let one request at a time fetch a key. The others then find it cached.
    pub async fn turn(&self, key: &str) -> OwnedMutexGuard<()> {
        let turn = {
            let mut turns = self.turns.lock().unwrap_or_else(|e| e.into_inner());
            turns.retain(|_, turn| turn.strong_count() > 0);
            match turns.get(key).and_then(Weak::upgrade) {
                Some(turn) => turn,
                None => {
                    let turn = Arc::new(Turn::default());
                    turns.insert(key.to_owned(), Arc::downgrade(&turn));
                    turn
                }
            }
        };
        turn.lock_owned().await
    }

    pub async fn get(&self, key: &str, age: Option<Duration>) -> Option<PathBuf> {
        let path = self.path(key);
        let modified = tokio::fs::metadata(&path).await.ok()?.modified().ok()?;
        match age {
            Some(age) if modified.elapsed().is_ok_and(|e| e < age) => {}
            Some(_) => return None,
            // Archives never change, so their time can record the last use.
            None => {
                let now = FileTimes::new().set_modified(SystemTime::now());
                let _ = fs::File::open(&path).and_then(|file| file.set_times(now));
            }
        }
        Some(path)
    }

    pub async fn create(&self) -> io::Result<Partial> {
        let name = self.next.fetch_add(1, Ordering::Relaxed);
        let path = self
            .dir
            .join(format!("{}-{name}.partial", std::process::id()));
        let file = tokio::fs::File::create_new(&path).await?;
        Ok(Partial {
            path,
            file,
            bytes: 0,
        })
    }

    pub async fn publish(&self, mut partial: Partial, key: &str) -> io::Result<PathBuf> {
        // Clients check archives against a lockfile, so a file truncated by a
        // power cut would fail every later install.
        partial.file.flush().await?;
        partial.file.sync_all().await?;
        let path = self.path(key);
        tokio::fs::rename(&partial.path, &path).await?;
        let before = self.bytes.fetch_add(partial.bytes, Ordering::Relaxed);
        if before + partial.bytes > self.limit {
            self.evict(&path)?;
        }
        Ok(path)
    }

    fn evict(&self, keep: &Path) -> io::Result<()> {
        let mut found = files(&self.dir)?;
        found.sort();
        let mut total: u64 = found.iter().map(|(_, size, _)| size).sum();
        for (_, size, path) in found {
            if total <= self.limit / 10 * 9 {
                break;
            }
            if path != keep && path.extension().is_none() && fs::remove_file(path).is_ok() {
                total -= size;
            }
        }
        self.bytes.store(total, Ordering::Relaxed);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn entries_expire_survive_reopening_and_stay_within_the_limit() {
        let temp = tempfile::tempdir().unwrap();
        let cache = Cache::open(temp.path().join("c"), 1000).unwrap();
        let put = |key: &'static str, size: usize| {
            let cache = &cache;
            async move {
                let mut file = cache.create().await.unwrap();
                file.write(&vec![1; size]).await.unwrap();
                cache.publish(file, key).await.unwrap()
            }
        };
        put("a", 400).await;
        assert!(cache
            .get("a", Some(Duration::from_secs(60)))
            .await
            .is_some());
        assert!(cache.get("a", Some(Duration::ZERO)).await.is_none());
        tokio::time::sleep(Duration::from_millis(20)).await;
        put("b", 400).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        // Using the oldest entry protects it from the next eviction.
        assert!(cache.get("a", None).await.is_some());
        put("c", 400).await;
        assert!(cache.get("b", None).await.is_none());
        assert!(cache.get("a", None).await.is_some() && cache.get("c", None).await.is_some());

        let abandoned = cache.create().await.unwrap();
        std::mem::forget(abandoned);
        let reopened = Cache::open(temp.path().join("c"), 1000).unwrap();
        assert_eq!(reopened.bytes.load(Ordering::Relaxed), 800);
        assert_eq!(fs::read_dir(temp.path().join("c")).unwrap().count(), 2);
    }
}
