//! Append-only object-scoped artifacts. Only trusted workers open the database.
use super::*;
use rusqlite::{params, Connection, TransactionBehavior};
use sha2::{Digest, Sha256};
use std::{fs, io::Read, path::Path, time::Duration};

pub struct Store {
    db: Connection,
    scope: String,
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
        })
    }

    pub(super) fn get(&self, kind: Kind, id: &str) -> Result<Vec<u8>> {
        let data:Vec<u8> = self.db.query_row(
            "SELECT body FROM workspace_artifacts WHERE scope=?1 AND digest=?2 AND length(body)<=?3",
            params![self.scope,id,MAX_FILE as i64],|r|r.get(0)).map_err(io)?;
        if digest(kind, &data) != id {
            return Err("EIO");
        }
        Ok(data)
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
            if self.get(kind, &id)? != data {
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
        if !dir.symlink_metadata().map_err(io)?.is_dir() {
            return Err("ENOTDIR");
        }
        let mut stats = Stats::default();
        let mut count = 0;
        let root = self.stage(|| self.walk(dir, 0, &mut count, &mut stats))?;
        Ok((root.id, stats))
    }

    fn walk(
        &self,
        dir: &Path,
        prefix: usize,
        count: &mut usize,
        stats: &mut Stats,
    ) -> Result<Entry> {
        let mut entries = BTreeMap::new();
        for item in fs::read_dir(dir).map_err(io)? {
            let item = item.map_err(io)?;
            let name = item.file_name().into_string().map_err(io)?;
            check_name(&name)?;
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
                let mut sub = self.walk(&path, prefix + name.len() + 1, count, stats)?;
                sub.mode = mode(&meta);
                sub
            } else if meta.is_file() {
                let mut bytes = Vec::new();
                fs::File::open(&path)
                    .map_err(io)?
                    .take(MAX_FILE as u64 + 1)
                    .read_to_end(&mut bytes)
                    .map_err(io)?;
                let id = self.put(Kind::File, &bytes, stats)?;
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
