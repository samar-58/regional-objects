//! Ingress API, ownership cache, publication and the alarm scheduler.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, Transaction};
use serde_json::{json, Value};

use crate::backend::{Backend, BackendError, Head, HeadCheck, SqliteAuthority};
use crate::commit_metrics::{CommitMetrics, CommitMetricsSnapshot, Stage};
use crate::error::{Error, Result};
use crate::handler::{unknown_type, Handler, Registry};
use crate::hint;
use crate::key::{event_id_ok, validate_event_id, ObjectKey};
use crate::store::{self, Staged, Stored, Turn};
use crate::warm::{Resident, Warm};

use self::read_cache::{CachedRead, ReadCache};

mod builtins;
pub(crate) mod read_cache;

/// Resource bounds. Defaults suit the beta qualification envelope.
#[derive(Debug, Clone)]
pub struct Limits {
    /// Serialized command size.
    pub max_command_bytes: usize,
    /// Serialized reply size; larger replies become rejections.
    pub max_reply_bytes: usize,
    /// Object database size; larger turns become rejections.
    pub max_state_bytes: usize,
    /// Concurrent API calls per worker (shared by all `Runtime`s on one worker).
    pub max_inflight: usize,
    /// Callers queued on one key, including the active one.
    pub max_waiters_per_key: usize,
    pub max_alarms_per_object: usize,
    /// Most recent receipts kept per object. Older event IDs may re-execute.
    pub receipt_retention: usize,
    /// Keys visited per tick.
    pub max_tick_keys: usize,
    /// Alarm deliveries per key per tick.
    pub max_alarms_per_key_per_tick: usize,
    /// Fresh ownership/publication attempts per turn before `Contended`.
    pub max_publish_attempts: usize,
    /// Warm local object copies kept per worker.
    pub max_cached_objects: usize,
    /// Database image bytes those copies may hold in memory. Least recently
    /// used idle copies are dropped past this and reload on their next use.
    /// Copies in use are never dropped, so concurrent turns can exceed it.
    pub max_cached_bytes: usize,
    /// Cap on `events` page size.
    pub max_events_page: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_command_bytes: 64 * 1024,
            max_reply_bytes: 256 * 1024,
            max_state_bytes: 8 * 1024 * 1024,
            max_inflight: 64,
            max_waiters_per_key: 32,
            max_alarms_per_object: 256,
            receipt_retention: 4096,
            max_tick_keys: 256,
            max_alarms_per_key_per_tick: 16,
            max_publish_attempts: 6,
            max_cached_objects: 1024,
            max_cached_bytes: 128 * 1024 * 1024,
            max_events_page: 100,
        }
    }
}

#[derive(Clone)]
pub struct Config {
    pub registry: Registry,
    pub limits: Limits,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            registry: Registry::builtin(),
            limits: Limits::default(),
        }
    }
}

/// Outcome of one scheduler pass.
#[derive(Debug, Clone, Default)]
pub struct TickReport {
    /// Alarm deliveries published (applied or rejected).
    pub fired: usize,
    /// Keys visited.
    pub visited: usize,
    /// `(key, error)` for keys that could not make progress.
    pub failures: Vec<(String, String)>,
}

#[derive(Default)]
struct SlotState {
    /// Epoch this worker believes it owns.
    epoch: Option<i64>,
    /// Revision of the local copy, if it is a verified published head.
    rev: Option<i64>,
    /// Wake hint from the same confirmed publication as rev.
    due: Option<i64>,
    /// Warm in-memory database at `rev` for snapshots up to `ReadCopy::MEMORY_LIMIT`.
    /// Keeps SQLite pages and `prepare_cached` statements in RAM without disk I/O.
    conn: Option<Warm>,
    /// True when the local copy is stored on disk at `slot.path` (fallback for
    /// snapshots larger than `ReadCopy::MEMORY_LIMIT` or corrupt/empty payloads).
    /// `conn` takes precedence when both exist.
    has_file: bool,
    /// Derived only from the verified image at `rev`.
    reads: ReadCache,
}

impl SlotState {
    fn invalidate(&mut self) {
        self.rev = None;
        self.conn = None;
        self.reads = ReadCache::default();
    }

    fn invalidate_keep_conn(&mut self) {
        self.rev = None;
        self.reads = ReadCache::default();
    }
}

struct Slot {
    state: Mutex<SlotState>,
    waiters: AtomicUsize,
    /// Local copy. Unique per slot generation, so a copy being deleted after
    /// eviction never aliases the copy of a later slot for the same key.
    path: PathBuf,
    /// Worker clock value of the last lookup, for eviction order.
    used: AtomicU64,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let st = self.state.get_mut().unwrap_or_else(|e| e.into_inner());
        st.conn = None;
        if st.has_file {
            store::remove(&self.path);
        }
    }
}

/// Ownership cache and local object copies shared by every `Runtime` handle
/// on one worker.
pub(crate) struct Worker {
    pub(crate) backend: Arc<dyn Backend>,
    dir: PathBuf,
    owns_dir: bool,
    slots: Mutex<HashMap<String, Arc<Slot>>>,
    /// Image bytes held by warm in-memory copies, on either turn path.
    pub(crate) resident: Resident,
    inflight: AtomicUsize,
    pub(crate) commit_metrics: CommitMetrics,
    scratch: AtomicU64,
    /// Slot generation counter and LRU clock.
    clock: AtomicU64,
    /// Last key visited by each truncated tick scope (empty for all types).
    tick_cursors: Mutex<HashMap<String, String>>,
    /// Open owned objects, for backends that publish page deltas.
    #[cfg(feature = "replicated-log")]
    pub(crate) hot: Option<crate::hot::Hot>,
    /// Exclusive lock on `dir/.owner` while this worker lives, so a later
    /// process can tell an abandoned cache directory from a live one.
    _owner: Option<fs::File>,
}

/// Create `path` readable and writable by this user only (missing parents
/// too). Open objects are installed from staged files (templates and
/// restored heads), which do not get SQLite's 0644 creation mode, so the
/// directories themselves keep other users out of live databases.
#[cfg(feature = "replicated-log")]
fn private_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)?;
        // `mode` does not apply to a directory that already existed.
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))
    }
    #[cfg(not(unix))]
    fs::create_dir_all(path)
}

/// Name of the lock file inside each owned worker directory.
const OWNER_LOCK: &str = ".owner";

/// Delete sibling worker directories left behind by processes that died
/// without cleaning up (for example after SIGKILL). A directory is removed
/// only if nobody holds its owner lock, or, for a directory with no lock
/// file, if it has not been modified for a minute (so a worker that is
/// just being created is never removed).
fn sweep_abandoned(parent: &Path) {
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let path = entry.path();
        let worker_dir = (name.starts_with('w') || name.starts_with('p'))
            && name[1..].chars().all(|c| c.is_ascii_digit() || c == '-');
        if !worker_dir || !path.is_dir() {
            continue;
        }
        let abandoned = match fs::File::open(path.join(OWNER_LOCK)) {
            // Holding the lock proves the owner is gone; it is released
            // again when the file closes at the end of this arm.
            Ok(file) => file.try_lock().is_ok(),
            Err(_) => entry
                .metadata()
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .is_some_and(|age| age > Duration::from_secs(60)),
        };
        if abandoned {
            let _ = fs::remove_dir_all(&path);
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if self.owns_dir {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
}

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn unique() -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!(
        "{}-{}-{nanos}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    )
}

pub(crate) fn backoff(attempt: usize) {
    let jitter = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos())
        % 1000;
    let ms = (1u64 << attempt.min(6)).min(50);
    std::thread::sleep(Duration::from_millis(ms) + Duration::from_micros(jitter as u64));
}

impl Worker {
    fn new(backend: Arc<dyn Backend>, dir: PathBuf, owns_dir: bool) -> Result<Self> {
        if owns_dir {
            let _ = fs::remove_dir_all(&dir);
            if let Some(parent) = dir.parent() {
                sweep_abandoned(parent);
            }
        }
        // A worker that keeps open objects keeps its whole directory private
        // from the start, so nobody else can replace `.owner` (which would
        // let a sweep delete a live worker) or `hot` (which holds the open
        // databases, installed from staged files rather than created by
        // SQLite).
        #[cfg(feature = "replicated-log")]
        if backend.deltas().is_some() {
            private_dir(&dir)?;
        }
        fs::create_dir_all(&dir)?;
        let owner = if owns_dir {
            let file = fs::File::create(dir.join(OWNER_LOCK))?;
            file.try_lock()
                .map_err(|e| Error::Local(format!("lock worker directory: {e}")))?;
            Some(file)
        } else {
            None
        };
        #[cfg(feature = "replicated-log")]
        if backend.deltas().is_some() {
            private_dir(&dir.join("hot"))?;
        }
        Ok(Self {
            _owner: owner,
            owns_dir,
            slots: Mutex::new(HashMap::new()),
            resident: Resident::default(),
            inflight: AtomicUsize::new(0),
            commit_metrics: CommitMetrics::default(),
            scratch: AtomicU64::new(0),
            clock: AtomicU64::new(0),
            tick_cursors: Mutex::new(HashMap::new()),
            #[cfg(feature = "replicated-log")]
            hot: backend
                .deltas()
                .is_some()
                .then(|| crate::hot::Hot::new(dir.join("hot"))),
            backend,
            dir,
        })
    }

    fn local_path(&self, key: &str, generation: u64) -> PathBuf {
        self.dir.join(format!(
            "{}-{generation}.sqlite",
            &store::hex(key.as_bytes())[..40]
        ))
    }

    fn scratch_path(&self) -> PathBuf {
        self.dir.join(format!(
            "scratch-{}.sqlite",
            self.scratch.fetch_add(1, Ordering::Relaxed)
        ))
    }

    /// Slot for `key`, creating it if needed. At capacity, evicts a bounded
    /// batch of the least recently used idle slots; slots referenced by a
    /// caller are never evicted. Evicted copies are deleted after the map lock
    /// is released (when the evicted `Arc`s drop).
    fn slot(&self, key: &str, limits: &Limits) -> Result<Arc<Slot>> {
        let now = self.clock.fetch_add(1, Ordering::Relaxed);
        let mut evicted: Vec<Arc<Slot>> = Vec::new();
        let result = {
            let mut slots = lock(&self.slots);
            if let Some(s) = slots.get(key) {
                s.used.store(now, Ordering::Relaxed);
                return Ok(s.clone());
            }
            let cap = limits.max_cached_objects;
            if slots.len() >= cap {
                // Only the map holds an idle slot's Arc, and new references
                // are only handed out under this lock, so count == 1 is stable.
                let mut idle: Vec<(u64, &String)> = slots
                    .iter()
                    .filter(|(_, s)| Arc::strong_count(s) == 1)
                    .map(|(k, s)| (s.used.load(Ordering::Relaxed), k))
                    .collect();
                // Free room for this insert plus headroom, so the O(N) scan
                // is amortized over many misses.
                let want = (slots.len() + 1 - cap.min(slots.len()))
                    .max(cap / 8)
                    .max(1)
                    .min(idle.len());
                if want > 0 && want < idle.len() {
                    idle.select_nth_unstable(want - 1);
                }
                let victims: Vec<String> = idle[..want].iter().map(|(_, k)| (*k).clone()).collect();
                for k in victims {
                    if let Some(s) = slots.remove(&k) {
                        evicted.push(s);
                    }
                }
            }
            if slots.len() >= cap {
                Err(Error::Overloaded("active object limit"))
            } else {
                let s = Arc::new(Slot {
                    state: Mutex::new(SlotState::default()),
                    waiters: AtomicUsize::new(0),
                    path: self.local_path(key, now),
                    used: AtomicU64::new(now),
                });
                slots.insert(key.to_owned(), s.clone());
                Ok(s)
            }
        };
        drop(evicted); // file deletion outside the map lock
        result
    }

    /// Drop the least recently used idle in-memory copies until they fit
    /// `max_cached_bytes`, with headroom so the O(N) scan is amortized over
    /// many turns. Slots keep their epoch, so the next turn reloads the head
    /// without taking ownership again.
    fn trim(&self, limits: &Limits) {
        let max = limits.max_cached_bytes;
        if self.resident.bytes() <= max {
            return;
        }
        let target = max - max / 8;
        #[cfg(feature = "replicated-log")]
        if let Some(hot) = &self.hot {
            hot.trim(&self.resident, target);
            return;
        }
        let mut dropped = Vec::new();
        {
            let slots = lock(&self.slots);
            let mut idle: Vec<&Arc<Slot>> = slots
                .values()
                .filter(|s| Arc::strong_count(s) == 1)
                .collect();
            idle.sort_unstable_by_key(|s| s.used.load(Ordering::Relaxed));
            let mut left = self.resident.bytes();
            for slot in idle {
                if left <= target {
                    break;
                }
                if let Ok(mut state) = slot.state.try_lock() {
                    if let Some(warm) = state.conn.take() {
                        left = left.saturating_sub(warm.bytes());
                        dropped.push(warm);
                    }
                }
            }
        }
        drop(dropped); // close databases outside the map lock
    }
}

/// Trims the cache when a call ends. Declare it first, so it runs after the
/// call has released its own slot.
struct TrimOnExit<'a>(&'a Worker, &'a Limits);
impl Drop for TrimOnExit<'_> {
    fn drop(&mut self) {
        self.0.trim(self.1);
    }
}

/// Process-shared workers by canonical authority path. Weak, so a worker (its
/// connections and local copies) is released when its last handle drops; the
/// file identity detects an authority file replaced at the same path.
struct SharedEntry {
    worker: Weak<Worker>,
    identity: Option<(u64, u64)>,
}

static SHARED: OnceLock<Mutex<HashMap<PathBuf, SharedEntry>>> = OnceLock::new();

#[cfg(unix)]
fn file_identity(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
}

#[cfg(not(unix))]
fn file_identity(_path: &Path) -> Option<(u64, u64)> {
    None
}

/// Replace the local copy with `head` and record its revision, which is
/// returned. The copy is untrusted (`rev = None`) until restore completes.
fn restore_head(
    st: &mut SlotState,
    path: &Path,
    head: Option<Head>,
    resident: &Resident,
) -> Result<i64> {
    st.invalidate();
    match head {
        None => {
            if st.has_file {
                store::remove(path);
                st.has_file = false;
            }
            st.conn = Some(resident.hold(store::open_local_memory()?, 0));
            st.due = None;
            st.rev = Some(0);
            Ok(0)
        }
        Some((rev, bytes, due)) => {
            if (1..=ReadCopy::MEMORY_LIMIT).contains(&bytes.len()) {
                if st.has_file {
                    store::remove(path);
                    st.has_file = false;
                }
                let conn = store::open_local_memory_from(&bytes)?;
                st.conn = Some(resident.hold(conn, bytes.len()));
            } else {
                store::restore(path, Some(&bytes))?;
                st.has_file = true;
            }
            st.due = due;
            st.rev = Some(rev);
            Ok(rev)
        }
    }
}

struct Admit<'a>(&'a AtomicUsize);
impl Drop for Admit<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

// Every handler invocation gets its own writable database. Handlers can make
// temporary changes in their transaction without touching the owner's file.
enum ReadCopy {
    Memory(Connection),
    File(Scratch),
}

impl ReadCopy {
    // Cap the extra image per in-flight read. Larger snapshots keep the
    // file-backed path, which can use a filesystem copy-on-write clone.
    const MEMORY_LIMIT: usize = 2 * 1024 * 1024;

    fn in_memory(reader: impl std::io::Read, len: usize) -> Result<Self> {
        let mut conn = Connection::open_in_memory()?;
        conn.deserialize_read_exact(rusqlite::MAIN_DB, reader, len, false)?;
        Ok(Self::Memory(conn))
    }

    fn from_file(worker: &Worker, path: &Path, len: u64) -> Result<Self> {
        if (1..=Self::MEMORY_LIMIT as u64).contains(&len) {
            return Self::in_memory(fs::File::open(path)?, len as usize);
        }
        let scratch = Scratch(worker.scratch_path());
        fs::copy(path, &scratch.0)?;
        Ok(Self::File(scratch))
    }

    fn from_bytes(worker: &Worker, bytes: &[u8]) -> Result<Self> {
        if (1..=Self::MEMORY_LIMIT).contains(&bytes.len()) {
            return Self::in_memory(bytes, bytes.len());
        }
        let scratch = Scratch(worker.scratch_path());
        store::restore(&scratch.0, Some(bytes))?;
        Ok(Self::File(scratch))
    }
}

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        store::remove(&self.0);
    }
}

enum Published {
    Clean,
    AfterUncertainty,
    Fenced,
    Unknown(String),
}

pub(crate) enum TurnOut {
    Existing(Stored),
    Fresh(Stored),
    Idle,
}

/// Handle to the durable object engine. Cheap to open repeatedly: handles
/// opened on the same authority path in one process share a worker (warm
/// object copies, owned epochs, in-flight limit) while any of them is alive.
/// When the last handle drops the worker and its local copies are released,
/// and a later open reads the authority file afresh. `Send + Sync`.
pub struct Runtime {
    pub(crate) worker: Arc<Worker>,
    registry: Registry,
    pub(crate) limits: Limits,
}

fn objects_dir(authority: &Path) -> PathBuf {
    PathBuf::from(format!("{}.objects", authority.display()))
}

fn backend_err(e: BackendError) -> Error {
    match e {
        BackendError::Busy(d) | BackendError::Unavailable(d) => Error::Backend {
            retryable: true,
            detail: d,
        },
        BackendError::Invalid(d) => Error::Backend {
            retryable: false,
            detail: d,
        },
    }
}

impl Runtime {
    /// Open the process-shared worker on the SQLite authority file at `path`
    /// with the enabled builtin types. Local object copies live in
    /// `<path>.objects/`.
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with(path, Config::default())
    }

    /// As [`Runtime::open`] with a custom registry and limits.
    pub fn open_with(path: &Path, config: Config) -> Result<Self> {
        let mut map = lock(SHARED.get_or_init(Default::default));
        if let Ok(canonical) = path.canonicalize() {
            let identity = file_identity(&canonical);
            if let Some(w) = map
                .get(&canonical)
                .filter(|e| e.identity == identity)
                .and_then(|e| e.worker.upgrade())
            {
                return Ok(Self {
                    worker: w,
                    registry: config.registry,
                    limits: config.limits,
                });
            }
        }
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let backend = SqliteAuthority::open(path, 4).map_err(backend_err)?;
        let canonical = path.canonicalize()?;
        let identity = file_identity(&canonical);
        // A fresh directory per worker: a worker being dropped on another
        // thread may still be deleting its own directory.
        let dir = objects_dir(&canonical).join(format!("p{}", unique()));
        let worker = Arc::new(Worker::new(Arc::new(backend), dir, true)?);
        map.retain(|_, e| e.worker.strong_count() > 0);
        map.insert(
            canonical,
            SharedEntry {
                worker: Arc::downgrade(&worker),
                identity,
            },
        );
        Ok(Self {
            worker,
            registry: config.registry,
            limits: config.limits,
        })
    }

    /// An independent worker on the SQLite authority at `path`: its own
    /// connections, ownership cache and local directory (removed on drop).
    /// Use it to model a separate process.
    pub fn open_worker(path: &Path, config: Config) -> Result<Self> {
        let backend = SqliteAuthority::open(path, 4).map_err(backend_err)?;
        let dir = objects_dir(path).join(format!("w{}", unique()));
        let worker = Arc::new(Worker::new(Arc::new(backend), dir, true)?);
        Ok(Self {
            worker,
            registry: config.registry,
            limits: config.limits,
        })
    }

    /// An independent worker on any [`Backend`] (e.g. the regional object
    /// store). Local copies go in a fresh subdirectory of `local_dir`. For a
    /// backend that publishes page deltas that subdirectory is private
    /// (0700 on Unix). `local_dir` must be dedicated to this runtime and
    /// writable only by trusted principals: workers delete abandoned sibling
    /// directories in it and open their lock files, so a shared directory,
    /// even a sticky one, lets others plant entries that a worker acts on.
    pub fn open_with_backend(
        backend: Arc<dyn Backend>,
        local_dir: &Path,
        config: Config,
    ) -> Result<Self> {
        let dir = local_dir.join(format!("w{}", unique()));
        let worker = Arc::new(Worker::new(backend, dir, true)?);
        Ok(Self {
            worker,
            registry: config.registry,
            limits: config.limits,
        })
    }

    /// Commit-path totals shared by handles on this worker.
    pub fn commit_metrics(&self) -> CommitMetricsSnapshot {
        self.worker.commit_metrics.snapshot()
    }

    /// Database image bytes this worker's warm copies hold in memory now
    /// (see [`Limits::max_cached_bytes`]).
    pub fn cached_bytes(&self) -> usize {
        self.worker.resident.bytes()
    }

    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    fn admit(&self) -> Result<Admit<'_>> {
        let n = self.worker.inflight.fetch_add(1, Ordering::AcqRel) + 1;
        let guard = Admit(&self.worker.inflight);
        if n > self.limits.max_inflight {
            return Err(Error::Overloaded("in-flight request limit"));
        }
        Ok(guard)
    }

    fn resolve(&self, key: &str) -> Result<(ObjectKey, Arc<dyn Handler>)> {
        let k = ObjectKey::parse(key)?;
        let h = self
            .registry
            .get(k.kind())
            .cloned()
            .ok_or_else(|| unknown_type(k.kind()))?;
        Ok((k, h))
    }

    pub(crate) fn call<T>(
        &self,
        f: impl Fn(&dyn Backend) -> std::result::Result<T, BackendError>,
    ) -> Result<T> {
        let mut attempt = 0;
        loop {
            match f(self.worker.backend.as_ref()) {
                Err(BackendError::Busy(_)) if attempt < 5 => {
                    attempt += 1;
                    backoff(attempt);
                }
                other => return other.map_err(backend_err),
            }
        }
    }

    // ----- ingress -------------------------------------------------------

    /// Submit `command` as `event_id` to `key` and wait for publication.
    /// Returns the receipt (see README). Idempotent per `(key, event_id)`.
    pub fn send(&self, key: &str, event_id: &str, command: Value) -> Result<Value> {
        self.send_fresh(key, event_id, command).map(|(_, r)| r)
    }

    /// As [`Runtime::send`], also reporting whether *this call* published the
    /// receipt on its first, observed publication attempt (`true`) or not
    /// (`false`: replayed, or confirmed only after an uncertain attempt).
    /// Drive external effects only from `true`; a claim confirmed after
    /// uncertainty stays `started` for reconciliation and is never dispatched.
    pub fn send_fresh(&self, key: &str, event_id: &str, command: Value) -> Result<(bool, Value)> {
        let (k, handler) = self.resolve(key)?;
        validate_event_id(event_id)?;
        if !command.is_object() {
            return Err(Error::InvalidCommand(
                "command must be a JSON object".into(),
            ));
        }
        let size = command.to_string().len();
        if size > self.limits.max_command_bytes {
            return Err(Error::TooLarge {
                what: "command",
                limit: self.limits.max_command_bytes,
                actual: size,
            });
        }
        handler
            .admit_external(&command)
            .map_err(Error::InvalidCommand)?;
        let digest = store::digest(&command);
        let _admit = self.admit()?;
        let out = self.run_turn(&k, handler.as_ref(), event_id, &mut |conn, turn| {
            store::stage_event(conn, turn, event_id, &command, &digest, None)
        })?;
        match out {
            TurnOut::Fresh(s) => s.into_result(key).map(|v| (true, v)),
            TurnOut::Existing(s) => s.into_result(key).map(|v| (false, v)),
            TurnOut::Idle => Err(Error::Local("event turn produced no receipt".into())),
        }
    }

    /// Handler view of the published head, unwrapped. `None` if the object
    /// was never published. Never creates storage or takes ownership.
    pub fn inspect(&self, key: &str) -> Result<Option<Value>> {
        let (k, handler) = self.resolve(key)?;
        let _admit = self.admit()?;
        self.read_published(&k, Some(&read_cache::Inspection(&handler)), |tx, _, _| {
            handler.inspect(tx).map_err(Error::Handler)
        })
    }

    /// Read the handler view, wake hint and latest receipt at a single published revision.
    pub fn inspect_evidence(&self, key: &str) -> Result<Option<PublishedInspection>> {
        let (k, handler) = self.resolve(key)?;
        let _admit = self.admit()?;
        self.read_published(&k, None, |tx, revision, due| {
            let (pending_dispatch, next_alarm) = hint::decode(due);
            let receipt = store::receipts_after(tx, revision - 1, 1)?
                .first()
                .map(|row| row.to_json(key));
            Ok(PublishedInspection {
                revision,
                pending_dispatch,
                next_alarm,
                receipt,
                state: handler.inspect(tx).map_err(Error::Handler)?,
            })
        })
    }

    /// Published receipt for `event_id` (including `rt:alarm:*` deliveries).
    pub fn receipt(&self, key: &str, event_id: &str) -> Result<Option<Value>> {
        let (k, _) = self.resolve(key)?;
        if !event_id_ok(event_id) {
            return Err(Error::InvalidEventId("malformed".into()));
        }
        let _admit = self.admit()?;
        Ok(self
            .read_published(&k, Some(&read_cache::Receipt(event_id)), |tx, _, _| {
                store::find_receipt(tx, event_id)
            })?
            .flatten()
            .map(|s| s.to_json(key)))
    }

    /// Published history after `after_revision`, ascending, at most
    /// `min(limit, max_events_page)` entries of
    /// `{"revision","event_id","status","reply"|"error"}`. `None` if the
    /// object does not exist. Bounded by receipt retention.
    pub fn events(
        &self,
        key: &str,
        after_revision: i64,
        limit: usize,
    ) -> Result<Option<Vec<Value>>> {
        let (k, _) = self.resolve(key)?;
        let limit = limit.min(self.limits.max_events_page);
        let _admit = self.admit()?;
        self.read_published(&k, None, |tx, _, _| {
            Ok(store::receipts_after(tx, after_revision, limit)?
                .into_iter()
                .map(|s| {
                    let mut v = s.to_json(key);
                    let outcome = if s.status == "applied" { "reply" } else { "error" };
                    json!({"revision": v["revision"], "event_id": v["event_id"], "status": v["status"], outcome: v[outcome].take()})
                })
                .collect())
        })
    }

    /// Published wake-index entry: `{"revision","pending","next_alarm"}`.
    pub fn wake_state(&self, key: &str) -> Result<Option<Value>> {
        let (k, _) = self.resolve(key)?;
        let _admit = self.admit()?;
        self.read_published(&k, None, |tx, rev, due| {
            let detail = store::pending_of(tx)?;
            let (_, alarm) = hint::decode(due);
            Ok(json!({"revision": rev, "pending": detail, "next_alarm": alarm}))
        })
    }

    /// Keys of `type_name` objects whose published head says they await an
    /// external driver, sorted. Found by authority scan alone.
    pub fn ready(&self, type_name: &str) -> Result<Vec<String>> {
        let prefix = format!("{type_name}/");
        let mut keys: Vec<String> = self
            .call(|b| b.due_keys(-1))?
            .into_iter()
            .filter(|k| k.starts_with(&prefix))
            .collect();
        keys.sort();
        keys.dedup();
        Ok(keys)
    }

    /// Deliver due alarms. Returns the number delivered.
    pub fn tick(&self, now: i64) -> Result<usize> {
        self.tick_report(now).map(|r| r.fired)
    }

    /// As [`Runtime::tick`] with per-key failures. Errors only when the
    /// authority scan fails, or nothing was delivered and a key hit a storage
    /// failure; a failing handler never blocks other keys.
    pub fn tick_report(&self, now: i64) -> Result<TickReport> {
        self.tick_prefix(now, "")
    }

    /// Deliver due alarms only for objects of the given type. A worker
    /// dedicated to one type can safely share its authority with others.
    pub fn tick_type(&self, type_name: &str, now: i64) -> Result<TickReport> {
        ObjectKey::parse(&format!("{type_name}/t/n"))?;
        self.tick_prefix(now, &format!("{type_name}/"))
    }

    fn tick_prefix(&self, now: i64, prefix: &str) -> Result<TickReport> {
        if !(0..=hint::MAX_TIME).contains(&now) {
            return Err(Error::InvalidCommand(format!("now {now} out of range")));
        }
        let all = self.call(|b| b.due_keys(now))?;
        let mut candidates: Vec<String> = Vec::new();
        if !all.is_empty() {
            let pending: HashSet<String> = self.call(|b| b.due_keys(-1))?.into_iter().collect();
            candidates.extend(all.into_iter().filter(|k| !pending.contains(k)));
            if !pending.is_empty() {
                let later: HashSet<String> =
                    self.call(|b| b.due_keys(-3 - now))?.into_iter().collect();
                candidates.extend(
                    self.call(|b| b.due_keys(-2))?
                        .into_iter()
                        .filter(|k| !later.contains(k)),
                );
            }
        }
        let mut seen = HashSet::new();
        // Both idle and pending objects can carry alarms. Scope the combined
        // candidate list before applying the delivery budget.
        candidates.retain(|k| k.starts_with(prefix) && seen.insert(k.clone()));
        if candidates.len() > self.limits.max_tick_keys {
            // Rotate through bounded batches so a permanently failing prefix
            // cannot starve later due keys.
            let mut cursors = lock(&self.worker.tick_cursors);
            let start = cursors
                .get(prefix)
                .and_then(|c| candidates.iter().position(|k| k == c))
                .map_or(0, |i| i + 1)
                % candidates.len();
            candidates.rotate_left(start);
            candidates.truncate(self.limits.max_tick_keys);
            if let Some(last) = candidates.last() {
                cursors.insert(prefix.to_owned(), last.clone());
            }
        }

        let mut report = TickReport::default();
        let mut infra: Option<Error> = None;
        for key in candidates {
            report.visited += 1;
            let (k, handler) = match self.resolve(&key) {
                Ok(x) => x,
                Err(e) => {
                    report.failures.push((key, e.to_string()));
                    continue;
                }
            };
            for _ in 0..self.limits.max_alarms_per_key_per_tick {
                let turn = self.admit().and_then(|_admit| {
                    self.run_turn(&k, handler.as_ref(), "rt:alarm", &mut |conn, t| {
                        store::stage_alarm(conn, t, now)
                    })
                });
                match turn {
                    Ok(TurnOut::Fresh(_)) => report.fired += 1,
                    Ok(_) => break,
                    Err(e) => {
                        report.failures.push((key.clone(), e.to_string()));
                        if matches!(e, Error::Backend { .. } | Error::Local(_)) && infra.is_none() {
                            infra = Some(e);
                        }
                        break;
                    }
                }
            }
        }
        match infra {
            Some(e) if report.fired == 0 => Err(e),
            _ => Ok(report),
        }
    }

    // ----- turn machinery ------------------------------------------------

    fn read_published<T>(
        &self,
        k: &ObjectKey,
        query: Option<&dyn CachedRead<T>>,
        f: impl FnOnce(&Transaction<'_>, i64, Option<i64>) -> Result<T>,
    ) -> Result<Option<T>> {
        let _trim = TrimOnExit(&self.worker, &self.limits);
        #[cfg(feature = "replicated-log")]
        if let Some(hot) = &self.worker.hot {
            return self.hot_read(hot, k, query, f);
        }
        let key = k.as_str();
        let slot = lock(&self.worker.slots).get(key).cloned();
        let mut verified = None;
        if let Some(slot) = &slot {
            slot.used.store(
                self.worker.clock.fetch_add(1, Ordering::Relaxed),
                Ordering::Relaxed,
            );
            if let Ok(mut state) = slot.state.try_lock() {
                if let Some(rev) = state.rev.filter(|&rev| rev > 0) {
                    // Always check the authority, including on a result hit.
                    // Only a miss needs the local file and a private transaction.
                    match self.call(|b| b.load_changed(key, rev))? {
                        HeadCheck::Unchanged => {
                            if let Some(value) = query.and_then(|q| q.lookup(&state.reads)) {
                                return Ok(Some(value));
                            }
                            if let Some(conn) = state.conn.as_mut() {
                                let serialized = conn.serialize(rusqlite::MAIN_DB)?;
                                let copy = ReadCopy::from_bytes(&self.worker, &serialized)?;
                                verified = Some((copy, rev, state.due));
                            } else if state.has_file {
                                if let Some(meta) =
                                    slot.path.metadata().ok().filter(|m| m.is_file())
                                {
                                    let copy =
                                        ReadCopy::from_file(&self.worker, &slot.path, meta.len())?;
                                    verified = Some((copy, rev, state.due));
                                }
                            }
                        }
                        HeadCheck::Changed(None) => {
                            restore_head(&mut state, &slot.path, None, &self.worker.resident)?;
                            return Ok(None);
                        }
                        HeadCheck::Changed(Some(head)) => {
                            let copy = ReadCopy::from_bytes(&self.worker, &head.1)?;
                            let rev = restore_head(
                                &mut state,
                                &slot.path,
                                Some(head),
                                &self.worker.resident,
                            )?;
                            verified = Some((copy, rev, state.due));
                        }
                    }
                }
            }
        }
        let (copy, rev, due) = match verified {
            Some(meta) => meta,
            None => {
                let Some((rev, bytes, due)) = self.call(|b| b.load(key))? else {
                    return Ok(None);
                };
                let copy = ReadCopy::from_bytes(&self.worker, &bytes)?;
                // A read-only worker may never own a turn. Seed an idle slot on
                // its first published read, without displacing a concurrent writer.
                if let Ok(slot) = self.worker.slot(key, &self.limits) {
                    if let Ok(mut state) = slot.state.try_lock() {
                        if (state.rev.is_none() && state.epoch.is_none())
                            || (state.conn.is_none()
                                && (!state.has_file || !slot.path.exists())
                                && state.rev == Some(rev))
                        {
                            restore_head(
                                &mut state,
                                &slot.path,
                                Some((rev, bytes, due)),
                                &self.worker.resident,
                            )?;
                        }
                    }
                }
                (copy, rev, due)
            }
        };
        drop(slot); // The private copy can outlive eviction of the original.
        let mut conn = match copy {
            ReadCopy::Memory(conn) => conn,
            ReadCopy::File(ref scratch) => store::open_local(&scratch.0)?,
        };
        let tx = conn.transaction()?;
        store::check_published(&tx, key, rev)?;
        let value = f(&tx, rev, due)?;
        // A turn may have published while the handler ran on its private copy.
        // Never wait for a writer or install an old result on a newer revision.
        if let Some(query) = query {
            self.worker.remember(key, rev, query, &value);
        }
        Ok(Some(value))
    }

    /// Own `key`, restore its head, stage one turn and publish it. Returns
    /// only after publication (or with nothing to publish).
    fn run_turn(
        &self,
        k: &ObjectKey,
        handler: &dyn Handler,
        event_id: &str,
        stage: &mut dyn FnMut(&mut rusqlite::Connection, &Turn<'_>) -> Result<Staged>,
    ) -> Result<TurnOut> {
        let _trim = TrimOnExit(&self.worker, &self.limits);
        #[cfg(feature = "replicated-log")]
        if let Some(hot) = &self.worker.hot {
            return self.hot_turn(hot, k, handler, event_id, stage);
        }
        let key = k.as_str();
        let slot = self.worker.slot(key, &self.limits)?;
        struct Waiter<'a>(&'a AtomicUsize);
        impl Drop for Waiter<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        let queued = slot.waiters.fetch_add(1, Ordering::AcqRel) + 1;
        let _waiter = Waiter(&slot.waiters);
        if queued > self.limits.max_waiters_per_key {
            return Err(Error::Overloaded("per-object queue limit"));
        }
        let metrics = &self.worker.commit_metrics;
        let mut st = metrics.time(Stage::SlotWait, || lock(&slot.state));
        let path = slot.path.clone();

        for attempt in 0..self.limits.max_publish_attempts.max(1) {
            if attempt > 0 {
                backoff(attempt);
            }
            let epoch = match st.epoch {
                Some(e) => e,
                None => {
                    let e = metrics.time(Stage::Acquire, || self.call(|b| b.acquire(key)))?;
                    st.epoch = Some(e);
                    e
                }
            };
            // `st.rev` is only ever a confirmed published revision, so a
            // present copy at that revision needs no snapshot transfer.
            // Set when the head came from a non-linearizable owner check.
            let mut unverified = false;
            let prev = metrics.time(Stage::Head, || {
                let has_local = st.conn.is_some() || (st.has_file && path.exists());
                let head = match st.rev.filter(|_| has_local) {
                    Some(rev) => {
                        unverified = !self.worker.backend.turn_head_is_linearizable();
                        match self.call(|b| b.turn_head(key, rev))? {
                            HeadCheck::Unchanged => return Ok(rev),
                            HeadCheck::Changed(head) => head,
                        }
                    }
                    None => self.call(|b| b.load(key))?,
                };
                let bytes = head.as_ref().map_or(0, |(_, bytes, _)| bytes.len());
                let rev = restore_head(&mut st, &path, head, &self.worker.resident)?;
                if bytes > 0 {
                    metrics
                        .restored_bytes
                        .fetch_add(bytes as u64, Ordering::Relaxed);
                }
                Ok::<_, Error>(rev)
            })?;
            let turn = Turn {
                key,
                prev,
                handler,
                limits: &self.limits,
                metrics,
            };
            let staged = metrics.time(Stage::LocalTransaction, || {
                if let Some(conn) = st.conn.as_mut() {
                    Ok::<_, Error>(stage(conn, &turn))
                } else {
                    let mut conn = store::open_local(&path)?;
                    Ok::<_, Error>(stage(&mut conn, &turn))
                }
            })?;
            let (receipt, due) = match staged {
                Err(e) => {
                    st.invalidate();
                    return Err(e);
                }
                // Nothing to publish means no fenced publication confirmed the
                // head this turn read. Recheck it linearizably before
                // concluding there is no work.
                Ok(Staged::Idle) if unverified => match self.call(|b| b.load_changed(key, prev))? {
                    HeadCheck::Unchanged => return Ok(TurnOut::Idle),
                    HeadCheck::Changed(head) => {
                        restore_head(&mut st, &path, head, &self.worker.resident)?;
                        continue;
                    }
                },
                Ok(Staged::Idle) => return Ok(TurnOut::Idle),
                Ok(Staged::Existing(s)) => return Ok(TurnOut::Existing(s)),
                Ok(Staged::Committed { receipt, hint }) => (receipt, hint),
            };
            st.invalidate_keep_conn(); // local copy is now ahead of the head until published
            enum SnapshotBytes<'a> {
                Serialized(rusqlite::serialize::Data<'a>),
                Owned(Vec<u8>),
            }
            impl std::ops::Deref for SnapshotBytes<'_> {
                type Target = [u8];
                fn deref(&self) -> &[u8] {
                    match self {
                        SnapshotBytes::Serialized(d) => d,
                        SnapshotBytes::Owned(v) => v,
                    }
                }
            }
            let bytes = metrics.time(Stage::SnapshotRead, || {
                if let Some(conn) = st.conn.as_mut() {
                    conn.serialize(rusqlite::MAIN_DB)
                        .map(SnapshotBytes::Serialized)
                        .map_err(Error::from)
                } else {
                    fs::read(&path)
                        .map(SnapshotBytes::Owned)
                        .map_err(Error::from)
                }
            })?;
            let byte_len = bytes.len();
            metrics
                .snapshot_read_bytes
                .fetch_add(byte_len as u64, Ordering::Relaxed);
            if byte_len > self.limits.max_state_bytes {
                drop(bytes);
                st.conn = None;
                return Err(Error::TooLarge {
                    what: "object state",
                    limit: self.limits.max_state_bytes,
                    actual: byte_len,
                });
            }
            let op = metrics.time(Stage::SnapshotHash, || {
                if self.worker.backend.needs_op_id() {
                    format!("{epoch}-{prev}-{}", &store::hex(&bytes)[..32])
                } else {
                    String::new()
                }
            });
            let published = metrics.time(Stage::Publish, || {
                self.publish(key, epoch, prev, &bytes, due, &op)
            });
            // The turn is already published here, so failing to move the copy
            // to disk must not fail the call. Keep the copy in memory; a
            // later turn tries again.
            let spilled = matches!(published, Published::Clean | Published::AfterUncertainty)
                && byte_len > ReadCopy::MEMORY_LIMIT
                && matches!(bytes, SnapshotBytes::Serialized(_))
                && store::restore(&path, Some(&bytes)).is_ok();
            drop(bytes);
            if spilled {
                st.conn = None;
                st.has_file = true;
            } else if let Some(warm) = st.conn.as_mut() {
                warm.resize(byte_len);
            }
            match published {
                Published::Clean => {
                    st.rev = Some(prev + 1);
                    st.due = due;
                    return Ok(TurnOut::Fresh(receipt));
                }
                Published::AfterUncertainty => {
                    // Committed, but not observed on first try: never report
                    // fresh, so effects are not dispatched on this path.
                    st.rev = Some(prev + 1);
                    st.due = due;
                    return Ok(TurnOut::Existing(receipt));
                }
                Published::Fenced => {
                    // Fenced: another owner took over or advanced the head.
                    // Re-acquire and replay against the new head; a receipt
                    // committed meanwhile is returned as Existing.
                    st.epoch = None;
                    st.conn = None;
                }
                Published::Unknown(detail) => {
                    st.epoch = None;
                    st.conn = None;
                    return Err(Error::Unconfirmed {
                        key: key.into(),
                        event_id: event_id.into(),
                        detail,
                    });
                }
            }
        }
        Err(Error::Contended { key: key.into() })
    }

    /// Publish with retries on identical arguments.
    fn publish(
        &self,
        key: &str,
        epoch: i64,
        prev: i64,
        bytes: &[u8],
        due: Option<i64>,
        op: &str,
    ) -> Published {
        let backend = self.worker.backend.as_ref();
        let mut last = String::new();
        for attempt in 0..4 {
            if attempt > 0 {
                backoff(attempt + 1);
            }
            let metrics = &self.worker.commit_metrics;
            metrics
                .publish_attempt_bytes
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            let result = metrics.time(Stage::PublishAttempt, || {
                backend.publish(key, epoch, prev, bytes, due, op)
            });
            match result {
                Ok(true) if attempt == 0 => return Published::Clean,
                // Accepted only on a replay of an attempt whose outcome we did
                // not observe: some other reader may already have acted on it.
                Ok(true) => return Published::AfterUncertainty,
                Ok(false) if attempt > 0 && self.landed(key, prev, bytes) => {
                    return Published::AfterUncertainty
                }
                Ok(false) => return Published::Fenced,
                Err(BackendError::Invalid(m)) => return Published::Unknown(m),
                Err(BackendError::Busy(m)) | Err(BackendError::Unavailable(m)) => last = m,
            }
        }
        if self.landed(key, prev, bytes) {
            return Published::AfterUncertainty;
        }
        Published::Unknown(last)
    }

    fn landed(&self, key: &str, prev: i64, bytes: &[u8]) -> bool {
        matches!(self.worker.backend.load(key), Ok(Some((rev, snap, _))) if rev == prev + 1 && snap == bytes)
    }
}

/// Operator evidence from one committed object snapshot.
pub struct PublishedInspection {
    pub revision: i64,
    pub pending_dispatch: bool,
    pub next_alarm: Option<i64>,
    pub receipt: Option<Value>,
    pub state: Value,
}
