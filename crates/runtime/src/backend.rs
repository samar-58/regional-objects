//! Authority abstraction. The runtime only needs conditional head publication,
//! consistent head reads and a due-hint scan, so the same turn logic runs on
//! the local SQLite [`Authority`] and on the regional object-store authority.

use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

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
    /// Whether `publish` inspects its `op_id` argument. Backends that ignore
    /// `op_id` let the runtime skip hashing every published snapshot.
    fn needs_op_id(&self) -> bool {
        true
    }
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

const AUTH_MAX_BATCH: usize = 128;
const AUTH_BATCH_WINDOW: Duration = Duration::from_micros(600);
const AUTH_IDLE_LINGER: Duration = Duration::from_micros(150);
const AUTH_QUEUE_CAP: usize = 4096;

enum AuthCmd {
    Acquire {
        key: String,
        reply: mpsc::SyncSender<BackendResult<i64>>,
    },
    Publish {
        key: String,
        epoch: i64,
        previous: i64,
        snapshot: Vec<u8>,
        due: Option<i64>,
        reply: mpsc::SyncSender<BackendResult<bool>>,
    },
}

enum AuthPendingReply {
    Acquire(mpsc::SyncSender<BackendResult<i64>>, i64),
    Publish(mpsc::SyncSender<BackendResult<bool>>, bool),
}

impl AuthPendingReply {
    fn send(self) {
        match self {
            AuthPendingReply::Acquire(tx, v) => {
                let _ = tx.send(Ok(v));
            }
            AuthPendingReply::Publish(tx, v) => {
                let _ = tx.send(Ok(v));
            }
        }
    }

    fn send_err(self, e: BackendError) {
        match self {
            AuthPendingReply::Acquire(tx, _) => {
                let _ = tx.send(Err(e));
            }
            AuthPendingReply::Publish(tx, _) => {
                let _ = tx.send(Err(e));
            }
        }
    }
}

impl AuthCmd {
    fn fail(self, e: BackendError) {
        match self {
            AuthCmd::Acquire { reply, .. } => {
                let _ = reply.send(Err(e));
            }
            AuthCmd::Publish { reply, .. } => {
                let _ = reply.send(Err(e));
            }
        }
    }
}

struct InFlightGuard<'a>(&'a AtomicUsize);
impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn authority_writer_loop(
    mut auth: Authority,
    rx: mpsc::Receiver<AuthCmd>,
    in_flight: Arc<AtomicUsize>,
) {
    let mut batch: Vec<AuthCmd> = Vec::with_capacity(AUTH_MAX_BATCH);
    let mut prev_batch_len = 1usize;
    loop {
        batch.clear();
        let Ok(first) = rx.recv() else {
            break;
        };
        batch.push(first);
        while batch.len() < AUTH_MAX_BATCH {
            match rx.try_recv() {
                Ok(cmd) => batch.push(cmd),
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => break,
            }
        }
        // Adaptive group commit: commit immediately when only one caller is
        // active (zero added latency for single-caller traffic), and coalesce
        // concurrent writers into a single fsynced transaction.
        if batch.len() < AUTH_MAX_BATCH
            && (prev_batch_len > 1 || in_flight.load(Ordering::Acquire) > batch.len())
        {
            let deadline = Instant::now() + AUTH_BATCH_WINDOW;
            while batch.len() < AUTH_MAX_BATCH {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                let wait = (deadline - now).min(AUTH_IDLE_LINGER);
                match rx.recv_timeout(wait) {
                    Ok(cmd) => {
                        batch.push(cmd);
                        while batch.len() < AUTH_MAX_BATCH {
                            match rx.try_recv() {
                                Ok(cmd) => batch.push(cmd),
                                Err(mpsc::TryRecvError::Empty) => break,
                                Err(mpsc::TryRecvError::Disconnected) => break,
                            }
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => break,
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
            }
        }
        prev_batch_len = batch.len();

        let tx = match auth.begin_immediate() {
            Ok(tx) => tx,
            Err(e) => {
                let err = sql(e);
                for cmd in batch.drain(..) {
                    cmd.fail(err.clone());
                }
                continue;
            }
        };

        let mut replies = Vec::with_capacity(batch.len());
        let mut abort_err: Option<BackendError> = None;
        let mut iter = batch.drain(..);
        for cmd in iter.by_ref() {
            match cmd {
                AuthCmd::Acquire { key, reply } => match Authority::acquire_in_tx(&tx, &key) {
                    Ok(epoch) => replies.push(AuthPendingReply::Acquire(reply, epoch)),
                    Err(e) => {
                        let err = sql(e);
                        let _ = reply.send(Err(err.clone()));
                        abort_err = Some(err);
                        break;
                    }
                },
                AuthCmd::Publish {
                    key,
                    epoch,
                    previous,
                    snapshot,
                    due,
                    reply,
                } => match Authority::publish_in_tx(&tx, &key, epoch, previous, &snapshot, due) {
                    Ok(ok) => replies.push(AuthPendingReply::Publish(reply, ok)),
                    Err(e) => {
                        let err = sql(e);
                        let _ = reply.send(Err(err.clone()));
                        abort_err = Some(err);
                        break;
                    }
                },
            }
        }

        if let Some(err) = abort_err {
            drop(tx);
            for r in replies {
                r.send_err(err.clone());
            }
            for cmd in iter {
                cmd.fail(err.clone());
            }
            continue;
        }

        match tx.commit() {
            Ok(()) => {
                for r in replies {
                    r.send();
                }
            }
            Err(e) => {
                let err = sql(e);
                for r in replies {
                    r.send_err(err.clone());
                }
            }
        }
    }
}

/// The root crate's single-file SQLite authority.
///
/// All mutations from this process flow through a single-writer group-commit
/// thread, so concurrent in-process writers share one `BEGIN IMMEDIATE`
/// transaction (`synchronous = FULL`) instead of serializing one fsync per
/// turn. Reads use a small pool of separate WAL reader connections, which never
/// block on the writer. Cross-process fencing is unchanged: every batch is a
/// `BEGIN IMMEDIATE` transaction on the shared file with `synchronous = FULL`,
/// and other processes' writers are serialized by SQLite's file lock.
pub struct SqliteAuthority {
    tx: Option<mpsc::SyncSender<AuthCmd>>,
    writer: Option<JoinHandle<()>>,
    in_flight_writes: Arc<AtomicUsize>,
    readers: Vec<Mutex<Authority>>,
    next_reader: AtomicUsize,
}

impl Drop for SqliteAuthority {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(handle) = self.writer.take() {
            let _ = handle.join();
        }
    }
}

impl SqliteAuthority {
    /// `connections` is the number of reader connections (at least one); one
    /// additional connection is opened for the group-commit writer.
    pub fn open(path: &Path, connections: usize) -> BackendResult<Self> {
        let writer_auth = Authority::open(path).map_err(sql)?;
        let readers = (0..connections.max(1))
            .map(|_| Authority::open(path).map(Mutex::new).map_err(sql))
            .collect::<BackendResult<Vec<_>>>()?;
        let (tx, rx) = mpsc::sync_channel(AUTH_QUEUE_CAP);
        let in_flight_writes = Arc::new(AtomicUsize::new(0));
        let in_flight_bg = Arc::clone(&in_flight_writes);
        let writer = thread::Builder::new()
            .name("authority-writer".into())
            .spawn(move || authority_writer_loop(writer_auth, rx, in_flight_bg))
            .map_err(|e| BackendError::Unavailable(format!("spawn authority writer: {e}")))?;
        Ok(Self {
            tx: Some(tx),
            writer: Some(writer),
            in_flight_writes,
            readers,
            next_reader: AtomicUsize::new(0),
        })
    }

    fn send_write<T>(
        &self,
        make: impl FnOnce(mpsc::SyncSender<BackendResult<T>>) -> AuthCmd,
    ) -> BackendResult<T> {
        let Some(tx) = &self.tx else {
            return Err(BackendError::Unavailable("authority writer closed".into()));
        };
        self.in_flight_writes.fetch_add(1, Ordering::AcqRel);
        let _guard = InFlightGuard(&self.in_flight_writes);
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        tx.send(make(reply_tx))
            .map_err(|_| BackendError::Unavailable("authority writer stopped".into()))?;
        reply_rx
            .recv()
            .map_err(|_| BackendError::Unavailable("authority writer stopped".into()))?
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
        self.send_write(|reply| AuthCmd::Acquire {
            key: key.to_owned(),
            reply,
        })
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
        self.send_write(|reply| AuthCmd::Publish {
            key: key.to_owned(),
            epoch,
            previous,
            snapshot: snapshot.to_vec(),
            due,
            reply,
        })
    }
    fn needs_op_id(&self) -> bool {
        false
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
