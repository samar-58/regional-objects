//! Authority abstraction. The runtime only needs conditional head publication,
//! consistent head reads and a due-hint scan, so the same turn logic runs on
//! the local SQLite [`Authority`] and on the regional object-store authority.

use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use regional_objects::authority::Authority;

/// Committed head: `(revision, snapshot bytes, due hint)`. Revision 0 never
/// appears in a head; an acquired-but-unpublished key loads as `None`.
pub type Head = (i64, Vec<u8>, Option<i64>);

/// Result of [`Backend::load_changed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeadCheck {
    /// The committed revision is still the caller's cached revision.
    Unchanged,
    /// The committed head differs; this is it (`None`: never published).
    Changed(Option<Head>),
}

impl HeadCheck {
    /// Classify a full head against `cached` (revision 0 = never published).
    pub fn compare(head: Option<Head>, cached: i64) -> Self {
        if head.as_ref().map_or(0, |h| h.0) == cached {
            HeadCheck::Unchanged
        } else {
            HeadCheck::Changed(head)
        }
    }

    fn from_changed(changed: Option<Option<Head>>) -> Self {
        changed.map_or(HeadCheck::Unchanged, HeadCheck::Changed)
    }
}

#[derive(Debug, Clone)]
pub enum BackendError {
    /// Transient contention. The same call may be retried with identical arguments.
    Busy(String),
    /// Authority unreachable or I/O failed. For `publish` the outcome is
    /// unknown; retry with identical arguments (including `op_id`).
    Unavailable(String),
    /// Request refused as invalid (size limits, capacity, operation reuse).
    Invalid(String),
}

impl fmt::Display for BackendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BackendError::Busy(m) => write!(f, "busy: {m}"),
            BackendError::Unavailable(m) => write!(f, "unavailable: {m}"),
            BackendError::Invalid(m) => write!(f, "invalid: {m}"),
        }
    }
}

impl std::error::Error for BackendError {}

pub type BackendResult<T> = Result<T, BackendError>;

/// Synchronous authority contract. Implementations must be linearizable per
/// key. `publish` succeeds only if `epoch` is the key's current epoch and
/// `previous` its committed revision, and then sets revision `previous + 1`,
/// snapshot and due hint atomically. Retrying an uncertain publish with the
/// identical `op_id` and arguments must confirm an earlier success while that
/// revision is still the head.
///
/// `due_keys(now)` returns every key whose published hint is `<= now`, ordered
/// by `(due, key)`. Hints may be negative (see [`crate::hint`]).
pub trait Backend: Send + Sync + 'static {
    fn acquire(&self, key: &str) -> BackendResult<i64>;
    fn load(&self, key: &str) -> BackendResult<Option<Head>>;
    /// Consistent head read for a caller that already holds a verified copy
    /// of revision `cached`. Must be as linearizable as `load`; may skip
    /// transferring the snapshot when the head is unchanged. The default is
    /// a full `load`.
    fn load_changed(&self, key: &str, cached: i64) -> BackendResult<HeadCheck> {
        Ok(HeadCheck::compare(self.load(key)?, cached))
    }
    /// Head check at the start of a turn by the epoch's owner. A turn is
    /// published only through the fenced `publish`, so an implementation
    /// that fences publication may answer from its own committed state
    /// instead of a linearizable read. The default is `load_changed`.
    fn turn_head(&self, key: &str, cached: i64) -> BackendResult<HeadCheck> {
        self.load_changed(key, cached)
    }
    /// Whether `turn_head` is as linearizable as `load_changed`. If not, a
    /// turn that would publish nothing rechecks with `load_changed` before
    /// concluding there is no work, since it never reaches the fenced
    /// `publish`.
    fn turn_head_is_linearizable(&self) -> bool {
        true
    }
    /// Head for a turn about to stage on it. A backend whose publication is
    /// fenced may return state it has adopted but not yet committed, as
    /// long as that state is exposed only through a later publication by
    /// the same owner (see `turn_head_is_linearizable`). The default is
    /// `load`.
    fn turn_load(&self, key: &str) -> BackendResult<Option<Head>> {
        self.load(key)
    }
    fn publish(
        &self,
        key: &str,
        epoch: i64,
        previous: i64,
        snapshot: &[u8],
        due: Option<i64>,
        op_id: &str,
    ) -> BackendResult<bool>;
    fn due_keys(&self, now: i64) -> BackendResult<Vec<String>>;
    /// Page-delta publication, when the backend supports it. The runtime
    /// then keeps owned objects open and publishes only the pages each turn
    /// wrote (see [`DeltaBackend`]).
    #[cfg(feature = "replicated-log")]
    fn deltas(&self) -> Option<&dyn DeltaBackend> {
        None
    }
}

/// One published turn: the pages it wrote and the object's wake hint after it.
#[cfg(feature = "replicated-log")]
#[derive(Clone, Debug)]
pub struct TurnDelta {
    pub delta: regional_log::PageDelta,
    pub due: Option<i64>,
}

/// Publication of consecutive turns as page deltas.
///
/// `publish_turns(key, epoch, previous, turns)` publishes revisions
/// `previous + 1 ..= previous + turns.len()` atomically as a group:
///
/// * `Ok(true)`: all of them are committed.
/// * `Ok(false)`: none of them was published (the head is not `previous`,
///   or this owner was superseded). Reload and retry.
/// * `Err(_)`: the outcome is unknown. Some prefix of the turns may be
///   committed. Reload before staging again.
///
/// The head image is the previous image with the deltas applied in order.
#[cfg(feature = "replicated-log")]
pub trait DeltaBackend: Send + Sync {
    fn publish_turns(
        &self,
        key: &str,
        epoch: i64,
        previous: i64,
        turns: &[TurnDelta],
    ) -> BackendResult<bool>;
}

/// The root crate's single-file SQLite authority.
///
/// All mutations from this process go through one writer connection behind a
/// mutex, so in-process writers queue on a fair-ish lock instead of colliding
/// inside SQLite and sleeping in its busy-handler backoff. Reads use a small
/// pool of separate WAL reader connections, which never block on the writer.
/// Cross-process fencing is unchanged: every mutation is still a
/// `BEGIN IMMEDIATE` transaction on the shared file with `synchronous = FULL`,
/// and other processes' writers are serialized by SQLite's file lock.
pub struct SqliteAuthority {
    writer: Mutex<Authority>,
    readers: Vec<Mutex<Authority>>,
    next_reader: AtomicUsize,
}

impl SqliteAuthority {
    /// `connections` is the number of reader connections (at least one); one
    /// additional connection is opened for writes.
    pub fn open(path: &Path, connections: usize) -> BackendResult<Self> {
        let writer = Mutex::new(Authority::open(path).map_err(sql)?);
        let readers = (0..connections.max(1))
            .map(|_| Authority::open(path).map(Mutex::new).map_err(sql))
            .collect::<BackendResult<Vec<_>>>()?;
        Ok(Self {
            writer,
            readers,
            next_reader: AtomicUsize::new(0),
        })
    }

    fn write<T>(&self, f: impl FnOnce(&mut Authority) -> rusqlite::Result<T>) -> BackendResult<T> {
        let mut a = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        f(&mut a).map_err(sql)
    }

    fn read<T>(&self, f: impl FnOnce(&Authority) -> rusqlite::Result<T>) -> BackendResult<T> {
        let n = self.readers.len();
        let start = self.next_reader.fetch_add(1, Ordering::Relaxed) % n;
        for i in 0..n {
            if let Ok(a) = self.readers[(start + i) % n].try_lock() {
                return f(&a).map_err(sql);
            }
        }
        // All busy: queue on the rotating start so waiters spread out.
        let a = self.readers[start]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        f(&a).map_err(sql)
    }
}

fn sql(e: rusqlite::Error) -> BackendError {
    match e.sqlite_error_code() {
        Some(rusqlite::ErrorCode::DatabaseBusy) | Some(rusqlite::ErrorCode::DatabaseLocked) => {
            BackendError::Busy(e.to_string())
        }
        _ => BackendError::Unavailable(e.to_string()),
    }
}

impl Backend for SqliteAuthority {
    fn acquire(&self, key: &str) -> BackendResult<i64> {
        self.write(|a| a.acquire(key))
    }
    fn load(&self, key: &str) -> BackendResult<Option<Head>> {
        self.read(|a| a.load(key))
    }
    fn load_changed(&self, key: &str, cached: i64) -> BackendResult<HeadCheck> {
        self.read(|a| a.load_changed(key, cached))
            .map(HeadCheck::from_changed)
    }
    fn publish(
        &self,
        key: &str,
        epoch: i64,
        previous: i64,
        snapshot: &[u8],
        due: Option<i64>,
        _op_id: &str,
    ) -> BackendResult<bool> {
        // A local commit either returns or errors; an error before COMMIT
        // returned leaves the head unchanged or advanced, and the caller's
        // receipt lookup resolves which.
        self.write(|a| a.publish(key, epoch, previous, snapshot, due))
    }
    fn due_keys(&self, now: i64) -> BackendResult<Vec<String>> {
        self.read(|a| a.due_keys(now))
    }
}

#[cfg(feature = "regional-store")]
pub use store_adapter::RegionalStoreBackend;

#[cfg(feature = "regional-store")]
mod store_adapter {
    use super::*;
    use regional_store::{Error as StoreError, RegionalStore};
    use std::future::Future;
    use std::sync::{mpsc, Condvar};

    /// Drives the async [`RegionalStore`] from synchronous runtime threads.
    /// `new` runs `qualify_provider` once and fails if CAS semantics are not met.
    ///
    /// A dedicated OS thread builds and owns a multi-thread Tokio runtime and
    /// is the only place it is dropped, so this type can be created and
    /// dropped anywhere. Calls spawn onto that runtime and block the caller
    /// on a channel; at most `max_concurrent` operations are in flight and
    /// further callers wait. Call from `spawn_blocking` or plain threads,
    /// never directly from async code.
    pub struct RegionalStoreBackend {
        store: RegionalStore,
        handle: tokio::runtime::Handle,
        permits: Arc<(Mutex<usize>, Condvar)>,
        _shutdown: mpsc::Sender<()>,
    }

    use std::sync::Arc;

    impl RegionalStoreBackend {
        pub fn new(
            store: RegionalStore,
            worker_threads: usize,
            max_concurrent: usize,
        ) -> std::io::Result<Self> {
            let (handle_tx, handle_rx) = mpsc::channel();
            let (shutdown_tx, shutdown_rx) = mpsc::channel::<()>();
            let threads = worker_threads.max(1);
            std::thread::Builder::new()
                .name("regional-store".into())
                .spawn(move || {
                    let rt = tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(threads)
                        .thread_name("regional-store-io")
                        .enable_all()
                        .build();
                    match rt {
                        Ok(rt) => {
                            let _ = handle_tx.send(Ok(rt.handle().clone()));
                            // Park until the backend is dropped, then drop the
                            // runtime here, outside any async context.
                            let _ = shutdown_rx.recv();
                            rt.shutdown_timeout(std::time::Duration::from_secs(5));
                        }
                        Err(e) => {
                            let _ = handle_tx.send(Err(e));
                        }
                    }
                })?;
            let handle = handle_rx
                .recv()
                .map_err(|_| std::io::Error::other("store thread exited"))??;
            // Verify the provider's conditional-write semantics before use.
            let probe = store.clone();
            let (tx, rx) = mpsc::sync_channel(1);
            handle.spawn(async move {
                let _ = tx.send(probe.qualify_provider().await);
            });
            rx.recv()
                .map_err(|_| std::io::Error::other("store qualification dropped"))?
                .map_err(|e| {
                    std::io::Error::other(format!("store failed CAS qualification: {e}"))
                })?;
            Ok(Self {
                store,
                handle,
                permits: Arc::new((Mutex::new(max_concurrent.max(1)), Condvar::new())),
                _shutdown: shutdown_tx,
            })
        }

        fn run<T, F>(&self, op: impl FnOnce(RegionalStore) -> F) -> BackendResult<T>
        where
            T: Send + 'static,
            F: Future<Output = regional_store::Result<T>> + Send + 'static,
        {
            let (lock, cv) = &*self.permits;
            {
                let mut free = lock.lock().unwrap_or_else(|e| e.into_inner());
                while *free == 0 {
                    free = cv.wait(free).unwrap_or_else(|e| e.into_inner());
                }
                *free -= 1;
            }
            struct Permit<'a>(&'a (Mutex<usize>, Condvar));
            impl Drop for Permit<'_> {
                fn drop(&mut self) {
                    *self.0 .0.lock().unwrap_or_else(|e| e.into_inner()) += 1;
                    self.0 .1.notify_one();
                }
            }
            let _permit = Permit(&self.permits);
            let (tx, rx) = mpsc::sync_channel(1);
            let fut = op(self.store.clone());
            self.handle.spawn(async move {
                let _ = tx.send(fut.await);
            });
            rx.recv()
                .map_err(|_| BackendError::Unavailable("store runtime dropped request".into()))?
                .map_err(map)
        }
    }

    fn map(e: StoreError) -> BackendError {
        match e {
            StoreError::Busy => BackendError::Busy("shard busy".into()),
            StoreError::Invalid(m) => BackendError::Invalid(m.into()),
            other => BackendError::Unavailable(other.to_string()),
        }
    }

    impl Backend for RegionalStoreBackend {
        fn acquire(&self, key: &str) -> BackendResult<i64> {
            let key = key.to_owned();
            self.run(move |s| async move { s.acquire(&key).await })
        }
        fn load(&self, key: &str) -> BackendResult<Option<Head>> {
            let key = key.to_owned();
            self.run(move |s| async move { s.load(&key).await })
        }
        fn load_changed(&self, key: &str, cached: i64) -> BackendResult<HeadCheck> {
            let key = key.to_owned();
            self.run(move |s| async move { s.load_changed(&key, cached).await })
                .map(HeadCheck::from_changed)
        }
        fn publish(
            &self,
            key: &str,
            epoch: i64,
            previous: i64,
            snapshot: &[u8],
            due: Option<i64>,
            op_id: &str,
        ) -> BackendResult<bool> {
            let (key, snapshot, op) = (key.to_owned(), snapshot.to_vec(), op_id.to_owned());
            self.run(
                move |s| async move { s.publish(&key, epoch, previous, &snapshot, due, &op).await },
            )
        }
        fn due_keys(&self, now: i64) -> BackendResult<Vec<String>> {
            self.run(move |s| async move { s.due_keys(now).await })
        }
    }
}
