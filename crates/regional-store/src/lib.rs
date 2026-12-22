//! Conditional regional authority. See README.md for retry and capacity semantics.
use futures::{StreamExt, TryStreamExt};
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion};
use ring::digest::{digest as sha256, SHA256};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

pub type Head = (i64, Vec<u8>, Option<i64>);
pub type Result<T> = std::result::Result<T, Error>;
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] object_store::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Invalid(&'static str),
    #[error("shard busy, retry")]
    Busy,
}

const FORMAT: &str = "heads-v2-sha256-high12-json128";
const SHARDS: u16 = 4096;
const SCAN_CONCURRENCY: usize = 16;
const RECORDS: usize = 128;
const META_LIMIT: usize = 512 * 1024;
pub const SNAPSHOT_LIMIT: usize = 16 * 1024 * 1024;
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    epoch: i64,
    revision: i64,
    digest: String,
    due: Option<i64>,
    operation: String,
    writer: i64,
}
type Shard = BTreeMap<String, Record>;

type AlarmHints = Arc<Vec<(i64, String)>>;
type AlarmCache = BTreeMap<u16, (UpdateVersion, AlarmHints)>;

#[derive(Clone)]
pub struct RegionalStore {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    ready: Arc<AtomicBool>,
    alarms: Arc<Mutex<AlarmCache>>,
    snapshot_reads: Arc<AtomicU64>,
}

fn digest(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let d = sha256(&SHA256, bytes);
    let mut out = String::with_capacity(64);
    for &b in d.as_ref() {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn conflict(e: &object_store::Error) -> bool {
    matches!(
        e,
        object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }
    )
}

fn validate_version(version: &UpdateVersion) -> Result<()> {
    if [version.e_tag.as_deref(), version.version.as_deref()]
        .into_iter()
        .flatten()
        .any(|s| !s.trim().is_empty())
    {
        Ok(())
    } else {
        Err(Error::Invalid("missing conditional write validator"))
    }
}

async fn contention_delay(attempt: usize) {
    let millis = rand::random_range(1..=(1u64 << attempt.min(6)));
    tokio::time::sleep(Duration::from_millis(millis)).await;
}

impl RegionalStore {
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> Result<Self> {
        let prefix = Path::parse(prefix).map_err(|_| Error::Invalid("invalid prefix"))?;
        if prefix.as_ref().is_empty() {
            return Err(Error::Invalid("empty prefix"));
        }
        Ok(Self {
            store,
            prefix,
            ready: Arc::default(),
            alarms: Arc::default(),
            snapshot_reads: Arc::default(),
        })
    }
    #[cfg(feature = "s3")]
    pub fn from_s3_env(bucket: &str, prefix: &str) -> Result<Self> {
        Self::new(Self::s3_client(bucket)?, prefix)
    }

    /// Share the authority's timeout and conditional-write configuration with
    /// other stores. Call qualify_provider before relying on compare-and-swap.
    #[cfg(feature = "s3")]
    pub fn s3_client(bucket: &str) -> Result<Arc<dyn ObjectStore>> {
        use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
        let store = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_config(
                object_store::aws::AmazonS3ConfigKey::Client(
                    object_store::ClientConfigKey::Timeout,
                ),
                "15s",
            )
            .with_config(
                object_store::aws::AmazonS3ConfigKey::Client(
                    object_store::ClientConfigKey::ConnectTimeout,
                ),
                "3s",
            )
            .with_retry(object_store::RetryConfig {
                max_retries: 3,
                retry_timeout: Duration::from_secs(20),
                backoff: object_store::BackoffConfig {
                    init_backoff: Duration::from_millis(50),
                    max_backoff: Duration::from_secs(1),
                    base: 2.0,
                },
            })
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()?;
        Ok(Arc::new(store))
    }
    /// Call once during startup before serving authority operations.
    pub async fn qualify_provider(&self) -> Result<()> {
        let path = self
            .prefix
            .clone()
            .join("cas-probes-v1")
            .join(format!("{:032x}", rand::random::<u128>()));
        self.store
            .put_opts(&path, "first".into(), PutMode::Create.into())
            .await?;
        let result = self.check_probe(&path).await;
        // Only the acknowledged creator cleans up its own randomized path.
        let cleanup = self.store.delete(&path).await;
        result?;
        cleanup?;
        Ok(())
    }

    async fn probe_version(&self, path: &Path, expected: &[u8]) -> Result<UpdateVersion> {
        let (bytes, version) = self.read(path, 128).await?.ok_or(Error::Busy)?;
        if bytes != expected {
            return Err(Error::Invalid("CAS probe bytes changed unexpectedly"));
        }
        validate_version(&version)?;
        Ok(version)
    }

    async fn check_probe(&self, path: &Path) -> Result<()> {
        let first = self.probe_version(path, b"first").await?;
        self.store
            .put_opts(path, "second".into(), PutMode::Update(first.clone()).into())
            .await?;
        self.probe_version(path, b"second").await?;
        for mode in [PutMode::Update(first), PutMode::Create] {
            match self
                .store
                .put_opts(path, "invalid".into(), mode.into())
                .await
            {
                Err(e) if conflict(&e) => (),
                Err(e) => return Err(e.into()),
                Ok(_) => return Err(Error::Invalid("provider accepted conflicting CAS probe")),
            }
            self.probe_version(path, b"second").await?;
        }
        Ok(())
    }
    fn shard_id(key: &str) -> Result<u16> {
        if key.is_empty() || key.len() > 256 {
            return Err(Error::Invalid("invalid key length"));
        }
        let hash = sha256(&SHA256, key.as_bytes());
        let h = hash.as_ref();
        Ok(u16::from_be_bytes([h[0], h[1]]) >> 4)
    }
    fn shard_path(&self, id: u16) -> Path {
        self.prefix.clone().join(FORMAT).join(format!("{id:03x}"))
    }
    fn blob_path(&self, hash: &str) -> Path {
        self.prefix.clone().join("snapshots-v1").join(hash)
    }

    async fn check_format(&self, initialize: bool) -> Result<()> {
        if self.ready.load(Ordering::Acquire) {
            return Ok(());
        }
        let legacy = self.prefix.clone().join("heads-v1");
        if self.store.list(Some(&legacy)).try_next().await?.is_some() {
            return Err(Error::Invalid(
                "legacy v1 authority requires offline migration",
            ));
        }
        let marker = self.prefix.clone().join("authority-format");
        let mut observed = self.read(&marker, 128).await?;
        if observed.is_none() {
            if !initialize {
                return Ok(());
            }
            match self
                .store
                .put_opts(&marker, FORMAT.into(), PutMode::Create.into())
                .await
            {
                Ok(_) => (),
                Err(e) if conflict(&e) => (),
                Err(e) => return Err(e.into()),
            }
            observed = self.read(&marker, 128).await?;
        }
        if observed.ok_or(Error::Busy)?.0 != FORMAT.as_bytes() {
            return Err(Error::Invalid("unsupported authority format"));
        }
        self.ready.store(true, Ordering::Release);
        Ok(())
    }
    async fn read(&self, path: &Path, limit: usize) -> Result<Option<(Vec<u8>, UpdateVersion)>> {
        let get = match self.store.get(path).await {
            Ok(get) => get,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if get.meta.size > limit as u64 {
            return Err(Error::Invalid("oversized object"));
        }
        let version = UpdateVersion {
            e_tag: get.meta.e_tag.clone(),
            version: get.meta.version.clone(),
        };
        let mut bytes = Vec::new();
        let mut stream = get.into_stream();
        while let Some(chunk) = stream.try_next().await? {
            if chunk.len() > limit - bytes.len() {
                return Err(Error::Invalid("oversized stream"));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(Some((bytes, version)))
    }
    async fn shard(&self, id: u16) -> Result<(Shard, PutMode)> {
        let Some((bytes, version)) = self.read(&self.shard_path(id), META_LIMIT).await? else {
            return Ok((Shard::new(), PutMode::Create));
        };
        let rows: Shard = serde_json::from_slice(&bytes)?;
        if rows.len() > RECORDS {
            return Err(Error::Invalid("oversized shard"));
        }
        for (key, r) in &rows {
            if Self::shard_id(key)? != id
                || r.epoch < 1
                || r.revision < 0
                || (r.revision == 0
                    && (!r.digest.is_empty()
                        || r.due.is_some()
                        || r.writer != 0
                        || !r.operation.is_empty()))
                || (r.revision > 0
                    && (r.writer < 1
                        || r.writer > r.epoch
                        || r.operation.is_empty()
                        || r.operation.len() > 128
                        || r.digest.len() != 64
                        || !r
                            .digest
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))))
            {
                return Err(Error::Invalid("invalid head"));
            }
        }
        Ok((rows, PutMode::Update(version)))
    }
    async fn save(&self, id: u16, rows: &Shard, mode: PutMode) -> Result<bool> {
        if let PutMode::Update(version) = &mode {
            validate_version(version)?;
        }
        let bytes = serde_json::to_vec(rows)?;
        if bytes.len() > META_LIMIT {
            return Err(Error::Invalid("shard byte limit"));
        }
        match self
            .store
            .put_opts(&self.shard_path(id), bytes.into(), mode.into())
            .await
        {
            Ok(_) => Ok(true),
            Err(e) if conflict(&e) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }
    pub async fn acquire(&self, key: &str) -> Result<i64> {
        let id = Self::shard_id(key)?;
        self.check_format(true).await?;
        for attempt in 0..32 {
            if attempt > 0 {
                contention_delay(attempt - 1).await;
            }
            let (mut rows, mode) = self.shard(id).await?;
            if rows.len() == RECORDS && !rows.contains_key(key) {
                return Err(Error::Invalid("shard full"));
            }
            let r = rows.entry(key.into()).or_default();
            let epoch = r
                .epoch
                .checked_add(1)
                .ok_or(Error::Invalid("epoch exhausted"))?;
            r.epoch = epoch;
            if self.save(id, &rows, mode).await? {
                return Ok(epoch);
            }
        }
        Err(Error::Busy)
    }
    /// Snapshot blob GETs issued by this store and its clones.
    pub fn snapshot_reads(&self) -> u64 {
        self.snapshot_reads.load(Ordering::Relaxed)
    }
    async fn snapshot(&self, hash: &str, missing: Error) -> Result<Vec<u8>> {
        self.snapshot_reads.fetch_add(1, Ordering::Relaxed);
        let (bytes, _) = self
            .read(&self.blob_path(hash), SNAPSHOT_LIMIT)
            .await?
            .ok_or(missing)?;
        if digest(&bytes) != hash {
            return Err(Error::Invalid("snapshot checksum mismatch"));
        }
        Ok(bytes)
    }
    pub async fn load(&self, key: &str) -> Result<Option<Head>> {
        // No head has revision -1, so this always returns the head.
        Ok(self.load_changed(key, -1).await?.flatten())
    }
    /// As [`RegionalStore::load`], but `Ok(None)` when the committed revision
    /// is still `cached` (an unpublished key counts as revision 0). That case
    /// reads only the authoritative shard; otherwise the snapshot named by
    /// that same shard read is fetched and returned as `Ok(Some(head))`.
    pub async fn load_changed(&self, key: &str, cached: i64) -> Result<Option<Option<Head>>> {
        let id = Self::shard_id(key)?;
        self.check_format(false).await?;
        let (rows, _) = self.shard(id).await?;
        let record = rows.get(key).filter(|r| r.revision > 0);
        if record.map_or(0, |r| r.revision) == cached {
            return Ok(None);
        }
        Ok(Some(match record {
            Some(r) => Some((
                r.revision,
                self.snapshot(&r.digest, Error::Invalid("missing snapshot"))
                    .await?,
                r.due,
            )),
            None => None,
        }))
    }
    pub async fn publish(
        &self,
        key: &str,
        epoch: i64,
        previous: i64,
        snapshot: &[u8],
        due: Option<i64>,
        operation: &str,
    ) -> Result<bool> {
        let id = Self::shard_id(key)?;
        if epoch < 1 || previous < 0 {
            return Err(Error::Invalid("invalid epoch or revision"));
        }
        if snapshot.len() > SNAPSHOT_LIMIT || operation.is_empty() || operation.len() > 128 {
            return Err(Error::Invalid("invalid snapshot or operation length"));
        }
        let revision = previous
            .checked_add(1)
            .ok_or(Error::Invalid("revision exhausted"))?;
        let hash = digest(snapshot);
        let mut uploaded = false;
        self.check_format(true).await?;
        for attempt in 0..32 {
            if attempt > 0 {
                contention_delay(attempt - 1).await;
            }
            let (mut rows, mode) = self.shard(id).await?;
            let Some(r) = rows.get_mut(key) else {
                return Ok(false);
            };
            if r.writer == epoch && r.revision == revision && r.operation == operation {
                return if r.digest == hash && r.due == due {
                    Ok(true)
                } else {
                    Err(Error::Invalid("operation reused with different payload"))
                };
            }
            if r.epoch != epoch || r.revision != previous {
                return Ok(false);
            }
            if !uploaded {
                match self
                    .store
                    .put_opts(
                        &self.blob_path(&hash),
                        snapshot.to_vec().into(),
                        PutMode::Create.into(),
                    )
                    .await
                {
                    Ok(_) => (),
                    Err(e) if conflict(&e) => {
                        self.snapshot(&hash, Error::Busy).await?;
                    }
                    Err(e) => return Err(e.into()),
                }
                uploaded = true;
            }
            r.writer = epoch;
            r.revision = revision;
            r.digest = hash.clone();
            r.due = due;
            r.operation = operation.into();
            if self.save(id, &rows, mode).await? {
                return Ok(true);
            }
        }
        Err(Error::Busy)
    }
    pub async fn due_keys(&self, now: i64) -> Result<Vec<String>> {
        let mut due = Vec::new();
        self.check_format(false).await?;
        let prefix = self.prefix.clone().join(FORMAT);
        let mut shards = self
            .store
            .list(Some(&prefix))
            .map(|item| async move {
                let meta = item?;
                let path = meta.location;
                let id = path
                    .filename()
                    .and_then(|name| u16::from_str_radix(name, 16).ok())
                    .filter(|&id| id < SHARDS && self.shard_path(id) == path)
                    .ok_or(Error::Invalid("invalid shard path"))?;
                let listed = UpdateVersion {
                    e_tag: meta.e_tag,
                    version: meta.version,
                };
                let cacheable = listed.e_tag.as_deref().is_some_and(|v| !v.is_empty())
                    || listed.version.as_deref().is_some_and(|v| !v.is_empty());
                if cacheable {
                    if let Some((version, hints)) = self.alarms.lock().unwrap().get(&id) {
                        if version == &listed {
                            return Ok(hints.clone());
                        }
                    }
                }
                let (rows, mode) = self.shard(id).await?;
                let hints = Arc::new(
                    rows.into_iter()
                        .filter_map(|(key, row)| row.due.map(|t| (t, key)))
                        .collect::<Vec<_>>(),
                );
                // A concurrent replacement can make LIST and GET describe different bodies.
                if cacheable && mode == PutMode::Update(listed.clone()) {
                    self.alarms
                        .lock()
                        .unwrap()
                        .insert(id, (listed, hints.clone()));
                }
                Ok::<_, Error>(hints)
            })
            .buffer_unordered(SCAN_CONCURRENCY);
        while let Some(hints) = shards.try_next().await? {
            due.extend(hints.iter().filter(|(time, _)| *time <= now).cloned());
        }
        due.sort_unstable();
        Ok(due.into_iter().map(|(_, key)| key).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn representative_capacity() {
        let mut shards = BTreeMap::<u16, Shard>::new();
        let record = Record {
            epoch: 2,
            revision: 1,
            digest: "a".repeat(64),
            due: Some(1700000000),
            operation: "publish-00000001".into(),
            writer: 2,
        };
        for n in 0..100_000 {
            let key = format!("tenant-{:03}/object-{n:08}", n % 100);
            shards
                .entry(RegionalStore::shard_id(&key).unwrap())
                .or_default()
                .insert(key, record.clone());
        }
        let mut bytes = 0;
        let mut max_bytes = 0;
        let mut max_rows = 0;
        for shard in shards.values() {
            let size = serde_json::to_vec(shard).unwrap().len();
            assert!(size <= META_LIMIT && shard.len() <= RECORDS);
            bytes += size;
            max_bytes = max_bytes.max(size);
            max_rows = max_rows.max(shard.len());
        }
        println!(
            "occupied={} bytes={bytes} max_bytes={max_bytes} max_rows={max_rows}",
            shards.len()
        );
    }
}
