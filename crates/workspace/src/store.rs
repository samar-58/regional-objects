//! Append-only object-scoped artifacts. Only trusted workers open the database.
use super::*;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

type CacheKey = (String, Kind, String);

#[derive(Default)]
struct Entries {
    bytes: usize,
    items: hashlink::LinkedHashMap<CacheKey, Arc<Vec<u8>>>,
}

/// One bounded cache per worker deployment. Only verified, committed bytes
/// enter it. Mutable inodes and authorization decisions stay outside it.
#[derive(Clone)]
pub struct ArtifactCache {
    path: PathBuf,
    entries: Arc<Mutex<Entries>>,
}

impl ArtifactCache {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            entries: Arc::default(),
        }
    }

    pub fn open(&self, scope: &str) -> Result<Store> {
        let mut store = Store::open(&self.path, scope)?;
        store.cache = Some(self.entries.clone());
        Ok(store)
    }
}

pub struct Store {
    db: Connection,
    scope: String,
    layers: Option<String>,
    cache: Option<Arc<Mutex<Entries>>>,
}

fn digest(kind: Kind, data: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(match kind {
        Kind::Dir => b"regional-dir-v1\0".as_slice(),
        Kind::File => b"regional-file-v1\0".as_slice(),
        Kind::Symlink => unreachable!(),
    });
    h.update(data);
    format!("{:x}", h.finalize())
}

impl Store {
    pub fn open(path: &Path, scope: &str) -> Result<Self> {
        let db = Connection::open(path).map_err(io)?;
        db.busy_timeout(Duration::from_secs(2)).map_err(io)?;
        db.execute_batch(
            "PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS workspace_artifacts (
                scope TEXT NOT NULL, digest TEXT NOT NULL, body BLOB NOT NULL,
                PRIMARY KEY(scope,digest)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS workspace_usage (
                scope TEXT PRIMARY KEY, bytes INTEGER NOT NULL, objects INTEGER NOT NULL
            ) WITHOUT ROWID;",
        )
        .map_err(io)?;
        Ok(Self {
            db,
            scope: scope.into(),
            cache: None,
            layers: scope
                .strip_prefix("agent/")
                .and_then(|key| key.split_once('/'))
                .map(|(tenant, _)| format!("layer/{tenant}")),
        })
    }

    /// Only the operator can populate a tenant's immutable dependency pool.
    pub fn open_layers(path: &Path, tenant: &str) -> Result<Self> {
        check_name(tenant)?;
        Self::open(path, &format!("layer/{tenant}"))
    }

    fn fetch(&self, scope: &str, kind: Kind, id: &str) -> Result<Option<Vec<u8>>> {
        let data: Option<Vec<u8>> = self
            .db
            .query_row(
                "SELECT CASE WHEN length(body)<=?3 THEN body END
             FROM workspace_artifacts WHERE scope=?1 AND digest=?2",
                params![scope, id, MAX_FILE as i64],
                |r| r.get(0),
            )
            .optional()
            .map_err(io)?;
        if data.as_ref().is_some_and(|bytes| digest(kind, bytes) != id) {
            return Err("EIO");
        }
        Ok(data)
    }

    pub(super) fn get(&self, kind: Kind, id: &str, stats: &mut Stats) -> Result<Arc<Vec<u8>>> {
        for scope in std::iter::once(&self.scope).chain(self.layers.iter()) {
            let key = (scope.clone(), kind, id.to_owned());
            if let Some(cache) = &self.cache {
                let hit = cache.lock().map_err(io)?.items.to_back(&key).cloned();
                if let Some(bytes) = hit {
                    stats.cache_hits += 1;
                    return Ok(bytes);
                }
            }
            if let Some(bytes) = self.fetch(scope, kind, id)? {
                let bytes = Arc::new(bytes);
                if let Some(cache) = &self.cache {
                    let mut cache = cache.lock().map_err(io)?;
                    if !cache.items.contains_key(&key) {
                        cache.bytes += bytes.len();
                        cache.items.insert(key, bytes.clone());
                        while cache.bytes > 16 << 20 || cache.items.len() > 4096 {
                            let (_, old) = cache.items.pop_front().unwrap();
                            cache.bytes -= old.len();
                        }
                    }
                }
                return Ok(bytes);
            }
        }
        Err("EIO")
    }

    // Caller holds a short transaction during staging only. On a dedup hit,
    // verify the bytes already present before referencing them in a new root.
    pub(super) fn put(&self, kind: Kind, data: &[u8], stats: &mut Stats) -> Result<String> {
        if data.len() > MAX_FILE {
            return Err("EFBIG");
        }
        let id = digest(kind, data);
        if self
            .db
            .execute(
                "INSERT OR IGNORE INTO workspace_artifacts VALUES(?1,?2,?3)",
                params![self.scope, id, data],
            )
            .map_err(io)?
            == 0
        {
            if self.fetch(&self.scope, kind, &id)?.as_deref() != Some(data) {
                return Err("EIO");
            }
        } else {
            let n = self
                .db
                .execute(
                    "INSERT INTO workspace_usage VALUES(?1,?2,1)
                ON CONFLICT(scope) DO UPDATE SET bytes=bytes+excluded.bytes,objects=objects+1
                WHERE bytes+excluded.bytes<=2147483648 AND objects<250000",
                    params![self.scope, data.len() as i64],
                )
                .map_err(io)?;
            if n != 1 {
                return Err("ENOSPC");
            }
            stats.new_objects += 1;
            stats.bytes_stored += data.len();
        }
        Ok(id)
    }

    pub(super) fn stage<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        let tx = rusqlite::Transaction::new_unchecked(&self.db, TransactionBehavior::Immediate)
            .map_err(io)?;
        let result = f()?;
        tx.commit().map_err(io)?;
        Ok(result)
    }

    /// Import a trusted, quiescent checkout. Never follow symlinks.
    pub fn import(&self, dir: &Path) -> Result<(String, Stats)> {
        self.import_with_layers(dir, &[])
    }

    /// Attach verified tenant manifests directly to the new root. Every
    /// subsequent write, including edits below a mount, uses the agent scope.
    pub fn import_with_layers(
        &self,
        dir: &Path,
        layers: &[(&str, &str)],
    ) -> Result<(String, Stats)> {
        if !dir.symlink_metadata().map_err(io)?.is_dir() {
            return Err("ENOTDIR");
        }
        let mut stats = Stats::default();
        let mut count = 0;
        let mut mounts = BTreeMap::new();
        for &(name, id) in layers {
            check_name(name)?;
            if mounts.contains_key(name) || mounts.len() >= MAX_CHILDREN {
                return Err("EINVAL");
            }
            let scope = self.layers.as_deref().ok_or("EINVAL")?;
            let bytes = self.fetch(scope, Kind::Dir, id)?.ok_or("EIO")?;
            let entries = serde_json::from_slice(&bytes).map_err(io)?;
            stats.manifests_read += 1;
            mounts.insert(
                name.to_owned(),
                Entry {
                    kind: Kind::Dir,
                    id: id.to_owned(),
                    mode: 0o755,
                    size: span(&entries),
                },
            );
        }
        let root = self.stage(|| self.walk(dir, 0, &mut count, &mut stats, mounts))?;
        Ok((root.id, stats))
    }

    fn walk(
        &self,
        dir: &Path,
        prefix: usize,
        count: &mut usize,
        stats: &mut Stats,
        mut entries: BTreeMap<String, Entry>,
    ) -> Result<Entry> {
        for item in fs::read_dir(dir).map_err(io)? {
            let item = item.map_err(io)?;
            let name = item.file_name().into_string().map_err(io)?;
            check_name(&name)?;
            if entries.contains_key(&name) {
                return Err("EEXIST");
            }
            *count += 1;
            if *count > MAX_NODES || entries.len() >= MAX_CHILDREN {
                return Err("ENOSPC");
            }
            if prefix + name.len() > MAX_PATH {
                return Err("ENAMETOOLONG");
            }
            let path = item.path();
            let meta = path.symlink_metadata().map_err(io)?;
            let entry = if meta.is_dir() {
                let mut sub = self.walk(
                    &path,
                    prefix + name.len() + 1,
                    count,
                    stats,
                    BTreeMap::new(),
                )?;
                sub.mode = mode(&meta);
                sub
            } else if meta.is_file() {
                let mut bytes = Vec::new();
                fs::File::open(&path)
                    .map_err(io)?
                    .take(MAX_FILE as u64 + 1)
                    .read_to_end(&mut bytes)
                    .map_err(io)?;
                let id = self.put_file(&bytes, stats)?;
                Entry {
                    kind: Kind::File,
                    mode: mode(&meta),
                    id,
                    size: bytes.len(),
                }
            } else if meta.is_symlink() {
                let target = fs::read_link(path)
                    .map_err(io)?
                    .into_os_string()
                    .into_string()
                    .map_err(io)?;
                Entry::link(&target)?
            } else {
                return Err("EINVAL");
            };
            entries.insert(name, entry);
        }
        self.manifest(entries, 0o755, stats)
    }

    pub(super) fn manifest(
        &self,
        entries: BTreeMap<String, Entry>,
        mode: u32,
        stats: &mut Stats,
    ) -> Result<Entry> {
        let size = span(&entries);
        if size > MAX_PATH {
            return Err("ENAMETOOLONG");
        }
        let body = serde_json::to_vec(&entries).map_err(io)?;
        let id = self.put(Kind::Dir, &body, stats)?;
        Ok(Entry {
            kind: Kind::Dir,
            id,
            mode,
            size,
        })
    }
}

#[cfg(unix)]
fn mode(meta: &fs::Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    meta.permissions().mode() & 0o777
}
#[cfg(not(unix))]
fn mode(meta: &fs::Metadata) -> u32 {
    if meta.is_dir() {
        0o755
    } else {
        0o644
    }
}

pub const CHUNK: usize = 256 * 1024;
impl Store {
    // The marker distinguishes multi-part files from legacy whole-file hashes.
    pub(super) fn put_file(&self, bytes: &[u8], stats: &mut Stats) -> Result<String> {
        if bytes.len() > MAX_FILE {
            return Err("EFBIG");
        }
        if bytes.len() <= CHUNK {
            return self.put(Kind::File, bytes, stats);
        }
        let parts = bytes
            .chunks(CHUNK)
            .map(|part| self.put(Kind::File, part, stats))
            .collect::<Result<Vec<_>>>()?;
        let manifest = serde_json::to_vec(&parts).map_err(io)?;
        Ok(format!(
            "chunks:{}",
            self.put(Kind::File, &manifest, stats)?
        ))
    }
    pub(super) fn file(
        &self,
        id: &str,
        size: usize,
        start: usize,
        end: usize,
        stats: &mut Stats,
    ) -> Result<Arc<Vec<u8>>> {
        if size > MAX_FILE || start > end || end > size {
            return Err("EIO");
        }
        let Some(hash) = id.strip_prefix("chunks:") else {
            let data = self.get(Kind::File, id, stats)?;
            if data.len() != size {
                return Err("EIO");
            }
            return Ok(if start == 0 && end == size {
                data
            } else {
                Arc::new(data[start..end].to_vec())
            });
        };
        let bytes = self.get(Kind::File, hash, stats)?;
        let parts: Vec<String> = serde_json::from_slice(&bytes).map_err(io)?;
        if parts.len() != size.div_ceil(CHUNK) {
            return Err("EIO");
        }
        let mut data = Vec::with_capacity(end - start);
        for (i, hash) in parts
            .iter()
            .enumerate()
            .take(end.div_ceil(CHUNK))
            .skip(start / CHUNK)
        {
            let part = self.get(Kind::File, hash, stats)?;
            let offset = i * CHUNK;
            if part.len() != (size - offset).min(CHUNK) {
                return Err("EIO");
            }
            data.extend_from_slice(&part[start.saturating_sub(offset)..(end - offset).min(CHUNK)]);
        }
        Ok(Arc::new(data))
    }
}
