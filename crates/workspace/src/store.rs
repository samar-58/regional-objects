//! Append-only object-scoped artifacts. Only the owner and trusted workers access this database.
use super::*;
use ring::digest::{Context, SHA256};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

const MAX_POOLED_CONNS: usize = 16;

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub(super) fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    ring::digest::digest(&SHA256, data)
        .as_ref()
        .try_into()
        .unwrap()
}

pub(super) fn sha256_hex(data: &[u8]) -> String {
    encode_hex(&sha256_bytes(data))
}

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
    path: Option<PathBuf>,
    #[cfg(feature = "s3")]
    remote: Option<remote::Remote>,
    entries: Arc<Mutex<Entries>>,
    conns: Arc<Mutex<Vec<Connection>>>,
}

impl ArtifactCache {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path: Some(path),
            #[cfg(feature = "s3")]
            remote: None,
            entries: Arc::default(),
            conns: Arc::default(),
        }
    }

    #[cfg(feature = "s3")]
    pub(super) fn with_remote(remote: remote::Remote) -> Self {
        Self {
            path: None,
            entries: Arc::default(),
            remote: Some(remote),
            conns: Arc::default(),
        }
    }

    #[cfg(feature = "s3")]
    pub fn s3(bucket: &str, prefix: &str) -> Result<Self> {
        Ok(Self::with_remote(remote::Remote::s3(bucket, prefix)?))
    }

    /// Explicit opt-in, shared by the owner and the worker. Never fall back to
    /// an empty local database on a missing feature or invalid S3 configuration.
    pub fn configured(path: Option<PathBuf>) -> Result<Option<Self>> {
        use std::env;
        fn setting(key: &str) -> Result<Option<String>> {
            match env::var(key) {
                Ok(v) if !v.trim().is_empty() => Ok(Some(v)),
                Err(env::VarError::NotPresent) => Ok(None),
                _ => Err("invalid workspace configuration"),
            }
        }
        let bucket = setting("REGIONAL_WORKSPACE_S3_BUCKET")?;
        let prefix = setting("REGIONAL_WORKSPACE_S3_PREFIX")?;
        match setting("REGIONAL_WORKSPACE_BACKEND")?.as_deref() {
            None | Some("sqlite") if bucket.is_none() && prefix.is_none() => {
                Ok(path.map(Self::new))
            }
            Some("s3") if path.is_some() => {
                Err("remove workspace_db and REGIONAL_WORKSPACE_DB for S3 workspaces")
            }
            #[cfg(feature = "s3")]
            Some("s3") => Self::s3(
                &bucket.ok_or("missing REGIONAL_WORKSPACE_S3_BUCKET")?,
                &prefix.ok_or("missing REGIONAL_WORKSPACE_S3_PREFIX")?,
            )
            .map(Some),
            #[cfg(not(feature = "s3"))]
            Some("s3") => Err("REGIONAL_WORKSPACE_BACKEND=s3 requires the s3 feature"),
            _ => Err("set REGIONAL_WORKSPACE_BACKEND to sqlite or s3 and check workspace settings"),
        }
    }

    /// Copy one quiescent tenant's immutable data. The authority is unchanged.
    #[cfg(feature = "s3")]
    pub fn migrate_sqlite(&self, source: &Path, tenant: &str) -> Result<Stats> {
        self.remote
            .as_ref()
            .ok_or("migration requires S3 workspace storage")?
            .migrate(source, tenant)
    }

    pub fn open(&self, scope: &str) -> Result<Store> {
        #[cfg(feature = "s3")]
        if let Some(remote) = &self.remote {
            return Ok(Store {
                db: None,
                pool: None,
                scope: scope.to_owned(),
                layers: layer_scope(scope),
                cache: Some(self.entries.clone()),
                remote: Some(Box::new(remote::Session::new(remote.clone(), scope)?)),
            });
        }
        let path = self.path.as_ref().ok_or("EINVAL")?;
        let pooled = self.conns.lock().ok().and_then(|mut c| c.pop());
        let db = match pooled {
            Some(conn) => conn,
            None => open_sqlite(path)?,
        };
        Ok(Store {
            db: Some(db),
            pool: Some(self.conns.clone()),
            #[cfg(feature = "s3")]
            remote: None,
            scope: scope.to_owned(),
            layers: layer_scope(scope),
            cache: Some(self.entries.clone()),
        })
    }
}

pub struct Store {
    db: Option<Connection>,
    pool: Option<Arc<Mutex<Vec<Connection>>>>,
    #[cfg(feature = "s3")]
    remote: Option<Box<remote::Session>>,
    scope: String,
    pub(super) layers: Option<String>,
    cache: Option<Arc<Mutex<Entries>>>,
}

impl Drop for Store {
    fn drop(&mut self) {
        if let (Some(pool), Some(db)) = (self.pool.take(), self.db.take()) {
            if db.is_autocommit() {
                if let Ok(mut conns) = pool.lock() {
                    if conns.len() < MAX_POOLED_CONNS {
                        conns.push(db);
                    }
                }
            }
        }
    }
}

pub(super) fn digest(kind: Kind, data: &[u8]) -> String {
    let mut h = Context::new(&SHA256);
    h.update(match kind {
        Kind::Dir => b"regional-dir-v1\0".as_slice(),
        Kind::File => b"regional-file-v1\0".as_slice(),
        Kind::Symlink => unreachable!(),
    });
    h.update(data);
    encode_hex(h.finish().as_ref())
}

fn layer_scope(scope: &str) -> Option<String> {
    scope
        .strip_prefix("agent/")
        .and_then(|key| key.split_once('/'))
        .map(|(tenant, _)| format!("layer/{tenant}"))
}

fn open_sqlite(path: &Path) -> Result<Connection> {
    let db = Connection::open(path).map_err(io)?;
    db.busy_timeout(Duration::from_secs(2)).map_err(io)?;
    // WAL mode gives concurrent readers/writers and single-fsync commits.
    let _: String = db
        .query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))
        .map_err(io)?;
    db.execute_batch(
        "PRAGMA synchronous=FULL;
        PRAGMA cache_size=-16384;
        PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS workspace_artifacts (
            scope TEXT NOT NULL, digest TEXT NOT NULL, body BLOB NOT NULL,
            UNIQUE(scope,digest)
        );
        CREATE TABLE IF NOT EXISTS workspace_links (
            scope TEXT NOT NULL, digest TEXT NOT NULL, owner TEXT NOT NULL,
            PRIMARY KEY(scope,digest)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS workspace_uploads (
            scope TEXT NOT NULL, id TEXT NOT NULL, spec TEXT NOT NULL, expires INTEGER NOT NULL,
            PRIMARY KEY(scope,id)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS workspace_parts (
            scope TEXT NOT NULL, id TEXT NOT NULL, offset INTEGER NOT NULL, data BLOB NOT NULL,
            UNIQUE(scope,id,offset),
            FOREIGN KEY(scope,id) REFERENCES workspace_uploads(scope,id) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS workspace_usage (
            scope TEXT PRIMARY KEY, bytes INTEGER NOT NULL, objects INTEGER NOT NULL
        ) WITHOUT ROWID;",
    )
    .map_err(io)?;
    Ok(db)
}

impl Store {
    pub fn open(path: &Path, scope: &str) -> Result<Self> {
        let db = open_sqlite(path)?;
        Ok(Self {
            db: Some(db),
            pool: None,
            #[cfg(feature = "s3")]
            remote: None,
            scope: scope.into(),
            cache: None,
            layers: layer_scope(scope),
        })
    }

    fn sqlite(&self) -> Result<&Connection> {
        self.db.as_ref().ok_or("EIO")
    }

    /// Only the operator can populate a tenant's immutable dependency pool.
    pub fn open_layers(path: &Path, tenant: &str) -> Result<Self> {
        check_name(tenant)?;
        Self::open(path, &format!("layer/{tenant}"))
    }

    fn fetch(&self, scope: &str, kind: Kind, id: &str) -> Result<Option<Vec<u8>>> {
        #[cfg(feature = "s3")]
        if let Some(remote) = &self.remote {
            let data = remote.fetch(scope, id)?;
            if data.as_ref().is_some_and(|bytes| digest(kind, bytes) != id) {
                return Err("EIO");
            }
            return Ok(data);
        }
        let data: Option<Vec<u8>> = self
            .sqlite()?
            .prepare_cached(
                "SELECT CASE WHEN length(body)<=?3 THEN body END
             FROM workspace_artifacts WHERE scope=?1 AND digest=?2
             UNION ALL SELECT CASE WHEN length(body)<=?3 THEN body END
             FROM workspace_links l JOIN workspace_artifacts a ON a.scope=l.owner AND a.digest=l.digest
             WHERE l.scope=?1 AND l.digest=?2 LIMIT 1",
            )
            .map_err(io)?
            .query_row(params![scope, id, MAX_FILE as i64], |r| r.get(0))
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
                stats.bytes_fetched += bytes.len();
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
        stats.bytes_staged += data.len();
        let id = digest(kind, data);
        #[cfg(feature = "s3")]
        if let Some(remote) = &self.remote {
            remote.put(&id, data, stats)?;
            return Ok(id);
        }
        if self
            .sqlite()?
            .prepare_cached("INSERT OR IGNORE INTO workspace_artifacts VALUES(?1,?2,?3)")
            .map_err(io)?
            .execute(params![self.scope, id, data])
            .map_err(io)?
            == 0
        {
            let matched: Option<bool> = self
                .sqlite()?
                .prepare_cached(
                    "SELECT length(body)<=?4 AND body=?3 FROM workspace_artifacts WHERE scope=?1 AND digest=?2",
                )
                .map_err(io)?
                .query_row(params![self.scope, id, data, MAX_FILE as i64], |r| r.get(0))
                .optional()
                .map_err(io)?;
            if matched != Some(true) {
                return Err("EIO");
            }
            stats.bytes_rechecked += data.len();
        } else {
            let n = self
                .sqlite()?
                .prepare_cached(
                    "INSERT INTO workspace_usage VALUES(?1,?2,1)
                ON CONFLICT(scope) DO UPDATE SET bytes=bytes+excluded.bytes,objects=objects+1
                WHERE bytes+excluded.bytes<=2147483648 AND objects<250000",
                )
                .map_err(io)?
                .execute(params![self.scope, data.len() as i64])
                .map_err(io)?;
            if n != 1 {
                return Err("ENOSPC");
            }
            stats.new_objects += 1;
            stats.bytes_stored += data.len();
        }
        Ok(id)
    }

    // Streaming imports keep uncommitted S3 pack locations in this session
    // until finish publishes the complete index. SQLite uses short transactions.
    pub(super) fn stage_files<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        #[cfg(feature = "s3")]
        if self.remote.is_some() {
            return f();
        }
        self.stage(f)
    }

    pub(super) fn stage<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        #[cfg(feature = "s3")]
        if let Some(remote) = &self.remote {
            return remote.stage(f);
        }
        let tx =
            rusqlite::Transaction::new_unchecked(self.sqlite()?, TransactionBehavior::Immediate)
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
            mounts.insert(name.to_owned(), self.layer_entry(id, &mut stats)?);
        }
        let root = self.stage(|| self.walk(dir, 0, &mut count, &mut stats, mounts))?;
        Ok((root.id, stats))
    }

    fn layer_entry(&self, id: &str, stats: &mut Stats) -> Result<Entry> {
        let scope = self.layers.as_deref().ok_or("EINVAL")?;
        let bytes = self.fetch(scope, Kind::Dir, id)?.ok_or("EIO")?;
        let entries = serde_json::from_slice(&bytes).map_err(io)?;
        stats.manifests_read += 1;
        Ok(Entry {
            kind: Kind::Dir,
            id: id.to_owned(),
            mode: 0o755,
            size: span(&entries),
        })
    }

    /// Stage a new root over a previously linked fork. Resolve the mount
    /// strictly in the tenant layer namespace and never shadow a source path.
    pub fn mount_layer(&self, root: &str, name: &str, layer: &str) -> Result<String> {
        check_name(name)?;
        let mut stats = Stats::default();
        let bytes = self.get(Kind::Dir, root, &mut stats)?;
        let mut entries: BTreeMap<String, Entry> = serde_json::from_slice(&bytes).map_err(io)?;
        if entries.contains_key(name) {
            return Err("EEXIST");
        }
        if entries.len() >= MAX_CHILDREN {
            return Err("ENOSPC");
        }
        entries.insert(name.to_owned(), self.layer_entry(layer, &mut stats)?);
        self.stage(|| self.manifest(entries, 0o755, &mut stats).map(|e| e.id))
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
        self.put_parts(parts, stats)
    }

    pub(super) fn put_parts(&self, mut parts: Vec<String>, stats: &mut Stats) -> Result<String> {
        // A truncate to exactly one chunk returns to the single-blob format.
        if parts.len() == 1 {
            return Ok(parts.pop().unwrap());
        }
        let manifest = serde_json::to_vec(&parts).map_err(io)?;
        Ok(format!(
            "chunks:{}",
            self.put(Kind::File, &manifest, stats)?
        ))
    }

    pub(super) fn file_parts(
        &self,
        hash: &str,
        size: usize,
        stats: &mut Stats,
    ) -> Result<Vec<String>> {
        let bytes = self.get(Kind::File, hash, stats)?;
        let parts: Vec<String> = serde_json::from_slice(&bytes).map_err(io)?;
        if size <= CHUNK
            || parts.len() != size.div_ceil(CHUNK)
            || parts.iter().any(|id| {
                id.len() != 64
                    || !id
                        .bytes()
                        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
            })
        {
            return Err("EIO");
        }
        Ok(parts)
    }

    pub(super) fn blob(&self, id: &str, size: usize, stats: &mut Stats) -> Result<Arc<Vec<u8>>> {
        let bytes = self.get(Kind::File, id, stats)?;
        if bytes.len() != size {
            return Err("EIO");
        }
        stats.blobs_read += 1;
        stats.bytes_read += size;
        Ok(bytes)
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Upload {
    pub path: String,
    pub size: usize,
    pub sha256: String,
    pub digest: String,
    pub generation: u64,
}

impl Store {
    pub fn begin(&self, id: &str, spec: &Upload) -> Result<()> {
        check_path(&spec.path)?;
        if spec.size > MAX_FILE
            || spec.sha256.len() != 64
            || !spec
                .sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err("EINVAL");
        }
        #[cfg(feature = "s3")]
        if let Some(remote) = &self.remote {
            return remote.begin(id, spec);
        }
        self.stage(|| {
            self.sqlite()?
                .execute(
                    "DELETE FROM workspace_uploads WHERE scope=?1 AND expires<=unixepoch()",
                    [&self.scope],
                )
                .map_err(io)?;
            let count: i64 = self
                .sqlite()?
                .query_row(
                    "SELECT count(*) FROM workspace_uploads WHERE scope=?1",
                    [&self.scope],
                    |r| r.get(0),
                )
                .map_err(io)?;
            if let Ok(old) = self.upload(id) {
                return if &old == spec {
                    Ok(())
                } else {
                    Err("ECONFLICT")
                };
            }
            if count >= 8 {
                return Err("ENOSPC");
            }
            self.sqlite()?
                .execute(
                    "INSERT INTO workspace_uploads VALUES(?1,?2,?3,unixepoch()+3600)",
                    params![self.scope, id, serde_json::to_string(spec).map_err(io)?],
                )
                .map_err(io)?;
            Ok(())
        })
    }
    fn upload(&self, id: &str) -> Result<Upload> {
        const SPEC: &str = "SELECT spec FROM workspace_uploads
            WHERE scope=?1 AND id=?2 AND expires>unixepoch()";
        let raw: String = self
            .sqlite()?
            .prepare_cached(SPEC)
            .map_err(io)?
            .query_row(params![self.scope, id], |r| r.get(0))
            .optional()
            .map_err(io)?
            .ok_or("ENOENT")?;
        serde_json::from_str(&raw).map_err(io)
    }
    pub fn part(&self, id: &str, offset: usize, data: &[u8]) -> Result<()> {
        #[cfg(feature = "s3")]
        if let Some(remote) = &self.remote {
            return remote.part(id, offset, data);
        }
        const INSERT: &str = "INSERT OR IGNORE INTO workspace_parts VALUES (?1,?2,?3,?4)";
        const SAME: &str = "SELECT data=?4 FROM workspace_parts
            WHERE scope=?1 AND id=?2 AND offset=?3";
        self.stage(|| {
            let spec = self.upload(id)?;
            if !offset.is_multiple_of(CHUNK)
                || offset >= spec.size
                || data.len() != (spec.size - offset).min(CHUNK)
            {
                return Err("EINVAL");
            }
            let values = params![self.scope, id, offset as i64, data];
            if self
                .sqlite()?
                .prepare_cached(INSERT)
                .map_err(io)?
                .execute(values)
                .map_err(io)?
                == 0
            {
                let same: bool = self
                    .sqlite()?
                    .prepare_cached(SAME)
                    .map_err(io)?
                    .query_row(values, |r| r.get(0))
                    .map_err(io)?;
                if !same {
                    return Err("ECONFLICT");
                }
            }
            Ok(())
        })
    }
    pub fn parts(&self, id: &str) -> Result<Vec<i64>> {
        #[cfg(feature = "s3")]
        if let Some(remote) = &self.remote {
            return remote.parts(id);
        }
        self.upload(id)?;
        let mut stmt = self
            .sqlite()?
            .prepare_cached(
                "SELECT offset FROM workspace_parts WHERE scope=?1 AND id=?2 ORDER BY offset",
            )
            .map_err(io)?;
        let rows = stmt
            .query_map(params![self.scope, id], |r| r.get(0))
            .map_err(io)?;
        rows.collect::<rusqlite::Result<Vec<_>>>().map_err(io)
    }
    pub fn assemble(&self, id: &str) -> Result<(Upload, Vec<u8>)> {
        #[cfg(feature = "s3")]
        if let Some(remote) = &self.remote {
            return remote.assemble(id);
        }
        let spec = self.upload(id)?;
        let mut bytes = Vec::with_capacity(spec.size);
        let mut stmt = self
            .sqlite()?
            .prepare_cached(
                "SELECT offset,data FROM workspace_parts WHERE scope=?1 AND id=?2 ORDER BY offset",
            )
            .map_err(io)?;
        let mut rows = stmt.query(params![self.scope, id]).map_err(io)?;
        while let Some(row) = rows.next().map_err(io)? {
            let part: Vec<u8> = row.get(1).map_err(io)?;
            if row.get::<_, i64>(0).map_err(io)? != bytes.len() as i64
                || bytes.len() + part.len() > spec.size
            {
                return Err("incomplete_upload");
            }
            bytes.extend(part);
        }
        if bytes.len() != spec.size {
            return Err("incomplete_upload");
        }
        if sha256_hex(&bytes) != spec.sha256 {
            return Err("checksum_mismatch");
        }
        Ok((spec, bytes))
    }
    pub fn discard(&self, id: &str) -> Result<()> {
        #[cfg(feature = "s3")]
        if let Some(remote) = &self.remote {
            return remote.discard(id);
        }
        self.sqlite()?
            .prepare_cached("DELETE FROM workspace_uploads WHERE scope=?1 AND id=?2")
            .map_err(io)?
            .execute(params![self.scope, id])
            .map_err(io)?;
        Ok(())
    }

    /// Resolve each reachable hash to a physical owner, flattening fork chains.
    /// Only metadata is copied. An unrelated or unpublished root is never linked.
    pub fn fork_into(&self, root: &str, dest: &str) -> Result<()> {
        let tenant = self
            .scope
            .strip_prefix("agent/")
            .and_then(|s| s.split_once('/'))
            .ok_or("EINVAL")?
            .0;
        if !dest.starts_with(&format!("agent/{tenant}/")) || dest == self.scope {
            return Err("EINVAL");
        }
        #[cfg(feature = "s3")]
        if let Some(remote) = &self.remote {
            return remote.fork(self, root, dest);
        }
        const OWNER: &str = "SELECT scope FROM workspace_artifacts WHERE scope=?1 AND digest=?2
            UNION ALL SELECT owner FROM workspace_links WHERE scope=?1 AND digest=?2
            UNION ALL SELECT scope FROM workspace_artifacts WHERE scope=?3 AND digest=?2 LIMIT 1";
        const LINK: &str = "INSERT OR IGNORE INTO workspace_links VALUES(?1,?2,?3)";
        const COUNT: &str = "SELECT count(*) FROM workspace_links WHERE scope=?1";
        self.stage(|| {
            let db = self.sqlite()?;
            let mut linked: i64 = db
                .prepare_cached(COUNT)
                .map_err(io)?
                .query_row([dest], |r| r.get(0))
                .map_err(io)?;
            let mut owner_stmt = db.prepare_cached(OWNER).map_err(io)?;
            let mut link_stmt = db.prepare_cached(LINK).map_err(io)?;
            let mut queue = vec![(Kind::Dir, root.to_string())];
            let mut seen = std::collections::HashSet::new();
            while let Some((kind, id)) = queue.pop() {
                if !seen.insert((kind, id.clone())) {
                    continue;
                }
                if seen.len() > 250000 {
                    return Err("ENOSPC");
                }
                let part = id.strip_prefix("chunks:");
                let hash = part.unwrap_or(&id);
                let owner: String = owner_stmt
                    .query_row(params![self.scope, hash, self.layers], |r| r.get(0))
                    .map_err(io)?;
                if owner != dest {
                    linked += link_stmt.execute(params![dest, hash, owner]).map_err(io)? as i64;
                    if linked > 250000 {
                        return Err("ENOSPC");
                    }
                }
                if kind == Kind::Dir {
                    let bytes = self.fetch(&owner, kind, hash)?.ok_or("EIO")?;
                    let entries: BTreeMap<String, Entry> =
                        serde_json::from_slice(&bytes).map_err(io)?;
                    queue.extend(
                        entries
                            .into_values()
                            .filter(|e| e.kind != Kind::Symlink)
                            .map(|e| (e.kind, e.id)),
                    );
                } else if part.is_some() {
                    let bytes = self.fetch(&owner, kind, hash)?.ok_or("EIO")?;
                    let chunks: Vec<String> = serde_json::from_slice(&bytes).map_err(io)?;
                    queue.extend(chunks.into_iter().map(|id| (Kind::File, id)));
                }
            }
            Ok(())
        })
    }
}
