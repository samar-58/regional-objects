//! Durable SQLite-backed [`Replica`] with single-writer group commit,
//! background log compaction into durable bases, background WAL checkpoints,
//! and separate read connections.

use std::collections::{HashMap, HashSet, VecDeque};
use std::os::raw::{c_char, c_int, c_void};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use regional_log::{
    fold_base, plan_append, plan_install, plan_seal, stored_delta_bytes, AppendReply,
    AppendRequest, Base, Entry, Epoch, Hash, InstallAction, InstallPlan, InstallReply,
    InstallRequest, KeyHint, KeyMeta, LogPos, Payload, Replica, ReplicaError, SealReply, Seq,
    Stored, DEFAULT_COMPACT_BYTES, DEFAULT_COMPACT_ENTRIES,
};
use rusqlite::{ffi, params, Connection, OpenFlags, OptionalExtension};
use tokio::sync::oneshot;

const DEFAULT_MAX_BATCH: usize = 256;
const DEFAULT_BATCH_WINDOW: Duration = Duration::from_millis(1);
const DEFAULT_IDLE_LINGER: Duration = Duration::from_micros(250);
const DEFAULT_MAX_READ_CONNS: usize = 16;
const DEFAULT_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const WRITER_QUEUE_CAP: usize = 4096;
/// WAL frames after a commit that trigger a checkpoint (SQLite's default
/// `wal_autocheckpoint`).
const DEFAULT_CHECKPOINT_FRAMES: u32 = 1000;
/// The writer finishes a background checkpoint itself once at most
/// `checkpoint_frames / FINISH_DIVISOR` frames remain un-backfilled.
const FINISH_DIVISOR: i32 = 4;
/// The writer checkpoints itself, whatever the background state, once the WAL
/// holds `checkpoint_frames * HARD_CAP_FACTOR` frames.
const HARD_CAP_FACTOR: i32 = 16;
/// Without the background checkpointer, the writer checkpoints when idle, or
/// after a batch once the WAL holds `checkpoint_frames * WRITER_CAP_FACTOR`
/// frames.
const WRITER_CAP_FACTOR: i32 = 2;
/// Default compacted entries deleted per group commit.
const DEFAULT_GC_CHUNK: u64 = 32;
/// Writer idle time after which it collects compacted entries, or (without
/// the background checkpointer) checkpoints, on its own.
const IDLE_AFTER: Duration = Duration::from_millis(2);
/// Compacted entries on disk above which request batches also collect them
/// (the writer may never be idle under saturation).
const GC_BACKLOG_HIGH: u64 = 512;

/// Tuning parameters for [`SqliteReplica`].
#[derive(Clone, Debug)]
pub struct SqliteConfig {
    /// Maximum number of write requests committed in a single SQLite transaction.
    pub max_batch: usize,
    /// Maximum time to hold the first request in a batch while waiting for more.
    pub batch_window: Duration,
    /// Maximum idle gap between consecutive arrivals before flushing a partial batch.
    pub idle_linger: Duration,
    /// Maximum number of idle read connections retained in the pool.
    pub max_read_conns: usize,
    /// SQLite busy timeout applied to writer and reader connections, clamped
    /// to `i32::MAX` milliseconds (the largest value SQLite accepts).
    pub busy_timeout: Duration,
    /// Compactable tail entry count that triggers folding into a durable base.
    /// `0` disables the entry-count trigger.
    pub compact_entries: u64,
    /// Compactable tail delta bytes that trigger folding into a durable base.
    /// `0` disables the byte-size trigger.
    pub compact_bytes: usize,
    /// WAL frame count after a commit that starts a checkpoint cycle. Replaces
    /// SQLite's inline `wal_autocheckpoint`, which runs inside `COMMIT` and
    /// blocks the writer for the whole copy and database fsync. A background
    /// thread copies the bulk of the WAL with PASSIVE checkpoints; the writer
    /// then backfills the small remainder itself, after a batch's replies are
    /// sent, so its next transaction restarts the WAL from the beginning.
    /// `0` disables checkpoints (the WAL then grows until close).
    pub checkpoint_frames: u32,
    /// Run the bulk of each checkpoint on a background thread. Only takes
    /// effect when the linked SQLite has the WAL-reset fix (3.51.3+, 3.50.7,
    /// 3.44.6); see [`SqliteReplica::background_checkpoints`]. Otherwise the
    /// writer is the only connection that ever checkpoints: it checkpoints
    /// while idle (2 ms without requests), or after a batch's replies once the
    /// WAL holds 2x `checkpoint_frames`.
    pub background_checkpoints: bool,
    /// Compacted entries deleted per idle-time collection transaction.
    /// Deleting an entry walks its overflow chain page by page, so deleting a
    /// whole compacted prefix inside a group commit stalls every request in
    /// it. The writer instead collects `gc_chunk` entries at a time whenever
    /// it has been idle for 2 ms. Under saturation, once more than 512
    /// compacted entries are waiting, request batches also delete as many as
    /// they appended plus `gc_chunk`, so the backlog stays bounded. `0`
    /// disables collection (compacted entries then stay on disk, invisible to
    /// every query).
    pub gc_chunk: u64,
    /// Test-only pause points in the background threads.
    #[cfg(test)]
    pub(crate) gates: test_gates::Gates,
}

impl Default for SqliteConfig {
    fn default() -> Self {
        Self {
            max_batch: DEFAULT_MAX_BATCH,
            batch_window: DEFAULT_BATCH_WINDOW,
            idle_linger: DEFAULT_IDLE_LINGER,
            max_read_conns: DEFAULT_MAX_READ_CONNS,
            busy_timeout: DEFAULT_BUSY_TIMEOUT,
            compact_entries: DEFAULT_COMPACT_ENTRIES,
            compact_bytes: DEFAULT_COMPACT_BYTES,
            checkpoint_frames: DEFAULT_CHECKPOINT_FRAMES,
            background_checkpoints: true,
            gc_chunk: DEFAULT_GC_CHUNK,
            #[cfg(test)]
            gates: test_gates::Gates::default(),
        }
    }
}

/// Whether the linked SQLite has the fix for the WAL-reset race
/// (<https://sqlite.org/wal.html#the_wal_reset_bug>): fixed in 3.51.3, with
/// backports in 3.50.7 and 3.44.6. In affected versions a checkpoint that
/// starts on one connection while another connection's commit resets the WAL
/// can mark part of that commit as already checkpointed, and a later
/// checkpoint then skips it. Background checkpoints use a second connection,
/// so they are only enabled on fixed versions.
fn sqlite_has_wal_reset_fix(version: i32) -> bool {
    version >= 3_051_003
        || (3_050_007..3_051_000).contains(&version)
        || (3_044_006..3_045_000).contains(&version)
}

/// Cumulative writer-thread timings, for benchmarks and diagnostics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriterStats {
    /// Group-commit batches processed.
    pub batches: u64,
    /// Write commands processed.
    pub commands: u64,
    /// Total and maximum time spent applying a batch, from its first command
    /// until its replies were sent (includes `COMMIT`).
    pub batch_us_total: u64,
    pub batch_us_max: u64,
    /// Total and maximum `COMMIT` time (WAL write and fsync).
    pub commit_us_total: u64,
    pub commit_us_max: u64,
    /// Compactions applied, and the writer-thread time spent writing them.
    pub compactions: u64,
    pub compact_us_total: u64,
    pub compact_us_max: u64,
    /// Compaction results rejected because the key changed after the fold
    /// was dispatched (install, concurrent compaction or truncation), or
    /// whose write failed and was rolled back to its savepoint.
    pub compactions_discarded: u64,
    /// Background folds run on the compactor thread, and their time.
    pub folds: u64,
    pub fold_us_total: u64,
    pub fold_us_max: u64,
    /// Compacted entries still on disk awaiting deletion (a gauge).
    pub gc_backlog: u64,
    /// WAL checkpoints run on the writer thread (blocking it), and their time.
    pub checkpoints: u64,
    pub checkpoint_us_total: u64,
    pub checkpoint_us_max: u64,
    /// PASSIVE checkpoints run on the background checkpointer, and their time.
    pub bg_checkpoints: u64,
    pub bg_checkpoint_us_total: u64,
    pub bg_checkpoint_us_max: u64,
}

#[derive(Default)]
struct StatsCell {
    batches: AtomicU64,
    commands: AtomicU64,
    batch_us_total: AtomicU64,
    batch_us_max: AtomicU64,
    commit_us_total: AtomicU64,
    commit_us_max: AtomicU64,
    compactions: AtomicU64,
    compact_us_total: AtomicU64,
    compact_us_max: AtomicU64,
    compactions_discarded: AtomicU64,
    folds: AtomicU64,
    fold_us_total: AtomicU64,
    fold_us_max: AtomicU64,
    gc_backlog: AtomicU64,
    checkpoints: AtomicU64,
    checkpoint_us_total: AtomicU64,
    checkpoint_us_max: AtomicU64,
    bg_checkpoints: AtomicU64,
    bg_checkpoint_us_total: AtomicU64,
    bg_checkpoint_us_max: AtomicU64,
}

fn record(total: &AtomicU64, max: &AtomicU64, elapsed: Duration) {
    let us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
    total.fetch_add(us, Ordering::Relaxed);
    max.fetch_max(us, Ordering::Relaxed);
}

impl StatsCell {
    fn snapshot(&self) -> WriterStats {
        let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
        WriterStats {
            batches: l(&self.batches),
            commands: l(&self.commands),
            batch_us_total: l(&self.batch_us_total),
            batch_us_max: l(&self.batch_us_max),
            commit_us_total: l(&self.commit_us_total),
            commit_us_max: l(&self.commit_us_max),
            compactions: l(&self.compactions),
            compact_us_total: l(&self.compact_us_total),
            compact_us_max: l(&self.compact_us_max),
            compactions_discarded: l(&self.compactions_discarded),
            folds: l(&self.folds),
            fold_us_total: l(&self.fold_us_total),
            fold_us_max: l(&self.fold_us_max),
            gc_backlog: l(&self.gc_backlog),
            checkpoints: l(&self.checkpoints),
            checkpoint_us_total: l(&self.checkpoint_us_total),
            checkpoint_us_max: l(&self.checkpoint_us_max),
            bg_checkpoints: l(&self.bg_checkpoints),
            bg_checkpoint_us_total: l(&self.bg_checkpoint_us_total),
            bg_checkpoint_us_max: l(&self.bg_checkpoint_us_max),
        }
    }
}

enum ReplyTx<T> {
    Sync(mpsc::SyncSender<T>),
    Async(oneshot::Sender<T>),
}

impl<T> ReplyTx<T> {
    fn send(self, value: T) {
        match self {
            ReplyTx::Sync(tx) => {
                let _ = tx.send(value);
            }
            ReplyTx::Async(tx) => {
                let _ = tx.send(value);
            }
        }
    }
}

enum WriteCmd {
    Seal {
        key: String,
        epoch: Epoch,
        reply: ReplyTx<Result<SealReply, ReplicaError>>,
    },
    Append {
        key: String,
        req: AppendRequest,
        reply: ReplyTx<Result<AppendReply, ReplicaError>>,
    },
    Install {
        key: String,
        req: InstallRequest,
        reply: ReplyTx<Result<InstallReply, ReplicaError>>,
    },
    /// Result of a background fold for a [`CompactJob`]: the new base, or
    /// `None` if the compactor skipped or failed the job.
    Compacted {
        /// Job id (`0` for results not produced by a dispatched job).
        id: u64,
        key: String,
        from: Option<LogPos>,
        target: LogPos,
        base: Option<Base>,
    },
    /// Reply once every compaction dispatched so far is applied or discarded.
    Quiesce { reply: mpsc::SyncSender<()> },
    /// Stop accepting compaction work, drain the compactor and exit once every
    /// sender is gone.
    Shutdown,
}

impl WriteCmd {
    fn fail_unavailable(self, msg: String) {
        match self {
            WriteCmd::Seal { reply, .. } => reply.send(Err(ReplicaError::Unavailable(msg))),
            WriteCmd::Append { reply, .. } => reply.send(Err(ReplicaError::Unavailable(msg))),
            WriteCmd::Install { reply, .. } => reply.send(Err(ReplicaError::Unavailable(msg))),
            WriteCmd::Quiesce { reply } => {
                let _ = reply.send(());
            }
            WriteCmd::Compacted { .. } | WriteCmd::Shutdown => {}
        }
    }
}

/// Fold the committed log prefix `(from.seq, target.seq]` of `key` into a new
/// base, off the writer thread. `target` is the position the append's commit
/// index authorized; the fold must end exactly there.
struct CompactJob {
    id: u64,
    key: String,
    from: Option<LogPos>,
    target: LogPos,
}

enum PendingReply {
    Seal {
        tx: ReplyTx<Result<SealReply, ReplicaError>>,
        res: Result<SealReply, ReplicaError>,
    },
    Append {
        tx: ReplyTx<Result<AppendReply, ReplicaError>>,
        res: Result<AppendReply, ReplicaError>,
    },
    Install {
        tx: ReplyTx<Result<InstallReply, ReplicaError>>,
        res: Result<InstallReply, ReplicaError>,
    },
}

impl PendingReply {
    fn send(self) {
        match self {
            PendingReply::Seal { tx, res } => tx.send(res),
            PendingReply::Append { tx, res } => tx.send(res),
            PendingReply::Install { tx, res } => tx.send(res),
        }
    }

    fn send_unavailable(self, msg: String) {
        match self {
            PendingReply::Seal { tx, .. } => tx.send(Err(ReplicaError::Unavailable(msg))),
            PendingReply::Append { tx, .. } => tx.send(Err(ReplicaError::Unavailable(msg))),
            PendingReply::Install { tx, .. } => tx.send(Err(ReplicaError::Unavailable(msg))),
        }
    }
}

struct ReadPool {
    path: PathBuf,
    busy_timeout_ms: i32,
    max_idle: usize,
    idle: Mutex<Vec<Connection>>,
}

impl ReadPool {
    fn new(path: PathBuf, busy_timeout_ms: i32, max_idle: usize) -> Self {
        Self {
            path,
            busy_timeout_ms,
            max_idle,
            idle: Mutex::new(Vec::new()),
        }
    }

    fn checkout(&self) -> Result<PooledConn<'_>, ReplicaError> {
        let existing = self.idle.lock().unwrap_or_else(|e| e.into_inner()).pop();
        let conn = match existing {
            Some(c) => c,
            None => open_read_conn(&self.path, self.busy_timeout_ms)
                .map_err(|e| ReplicaError::Unavailable(format!("open read connection: {e}")))?,
        };
        Ok(PooledConn {
            pool: self,
            conn: Some(conn),
        })
    }

    fn drain(&self) {
        self.idle.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }
}

struct PooledConn<'a> {
    pool: &'a ReadPool,
    conn: Option<Connection>,
}

impl<'a> PooledConn<'a> {
    fn conn(&self) -> &Connection {
        self.conn.as_ref().expect("pooled connection present")
    }

    fn conn_mut(&mut self) -> &mut Connection {
        self.conn.as_mut().expect("pooled connection present")
    }
}

impl Drop for PooledConn<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            if !conn.is_autocommit() {
                return;
            }
            let mut idle = self.pool.idle.lock().unwrap_or_else(|e| e.into_inner());
            if idle.len() < self.pool.max_idle {
                idle.push(conn);
            }
        }
    }
}

/// Durable replica backed by a single SQLite database file in WAL mode with
/// `synchronous = FULL`.
///
/// All mutating requests (`seal`, `append`, `install`) flow through a
/// dedicated writer thread that group-commits batches in a single transaction
/// (one fsync per batch). Compaction folds run on a background thread and
/// are validated and applied in a later group commit; WAL checkpoints run
/// mostly on another background thread, never inside `COMMIT`. Read requests (`read`, `base`, `due`,
/// `hints`) use a separate pool of query-only connections and never block the
/// writer.
pub struct SqliteReplica {
    tx: Option<mpsc::SyncSender<WriteCmd>>,
    writer: Option<JoinHandle<()>>,
    readers: ReadPool,
    stats: Arc<StatsCell>,
    background_checkpoints: bool,
}

impl SqliteReplica {
    /// Open or create a durable replica at `path` with default settings.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, rusqlite::Error> {
        Self::open_with(path, SqliteConfig::default())
    }

    /// Open or create a durable replica at `path` with custom [`SqliteConfig`].
    pub fn open_with(path: impl AsRef<Path>, cfg: SqliteConfig) -> Result<Self, rusqlite::Error> {
        let path = path.as_ref().to_path_buf();
        let busy_ms = i32::try_from(cfg.busy_timeout.as_millis()).unwrap_or(i32::MAX);
        let conn = open_write_conn(&path, busy_ms)?;
        init_schema(&conn)?;
        let gc = if cfg.gc_chunk > 0 {
            find_compacted_entries(&conn)?
        } else {
            VecDeque::new()
        };

        let wal_frames = Arc::new(WalCounters::default());
        // SAFETY: the hook argument points into `wal_frames`, which the
        // writer state owns and drops after the connection (field order).
        unsafe {
            ffi::sqlite3_wal_hook(
                conn.handle(),
                Some(wal_hook),
                Arc::as_ptr(&wal_frames) as *mut c_void,
            );
        }

        let spawn_err = |what: &str, e: std::io::Error| {
            rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(format!(
                "spawn {what} thread: {e}"
            ))))
        };
        let (tx, rx) = mpsc::sync_channel(WRITER_QUEUE_CAP);
        let stats = Arc::new(StatsCell::default());

        let (jobs_tx, jobs_rx) = mpsc::channel::<CompactJob>();
        let compactor = {
            let path = path.clone();
            let out = tx.clone();
            let stats = Arc::clone(&stats);
            #[cfg(test)]
            let gate = cfg.gates.fold.clone();
            thread::Builder::new()
                .name("replica-compactor".into())
                .spawn(move || {
                    compactor_loop(
                        &path,
                        busy_ms,
                        jobs_rx,
                        out,
                        stats,
                        #[cfg(test)]
                        gate,
                    )
                })
                .map_err(|e| spawn_err("compactor", e))?
        };

        #[cfg(test)]
        let forced = cfg.gates.force_background_checkpoints;
        #[cfg(not(test))]
        let forced = false;
        let background = cfg.background_checkpoints
            && cfg.checkpoint_frames > 0
            && (forced || sqlite_has_wal_reset_fix(rusqlite::version_number()));
        let checkpointer = if background {
            Some(
                Checkpointer::start(
                    path.clone(),
                    busy_ms,
                    Arc::clone(&stats),
                    #[cfg(test)]
                    cfg.gates.checkpoint.clone(),
                )
                .map_err(|e| spawn_err("checkpointer", e))?,
            )
        } else {
            None
        };

        let readers = ReadPool::new(path, busy_ms, cfg.max_read_conns);
        let writer_stats = Arc::clone(&stats);
        let writer = thread::Builder::new()
            .name("replica-writer".into())
            .spawn(move || {
                let state = WriterState {
                    conn,
                    wal_frames,
                    metas: HashMap::new(),
                    stats: writer_stats,
                    jobs: Some(jobs_tx),
                    last_job: 0,
                    resolved_job: 0,
                    quiesce_waiters: Vec::new(),
                    checkpointer,
                    wal_gen: 0,
                    last_frames: 0,
                    ckpt_commit: u64::MAX,
                    gc_pending: gc_backlog(&gc),
                    gc,
                };
                writer_loop(state, rx, cfg);
                let _ = compactor.join();
            })
            .map_err(|e| spawn_err("writer", e))?;

        Ok(Self {
            tx: Some(tx),
            writer: Some(writer),
            readers,
            stats,
            background_checkpoints: background,
        })
    }

    /// Whether WAL checkpoints run on the background checkpointer (requires
    /// a SQLite with the WAL-reset fix; see [`SqliteConfig::background_checkpoints`]).
    pub fn background_checkpoints(&self) -> bool {
        self.background_checkpoints
    }

    /// Cumulative writer-thread timings.
    pub fn stats(&self) -> WriterStats {
        self.stats.snapshot()
    }

    /// Block until every compaction triggered by an already acknowledged
    /// append has been applied (and committed) or discarded.
    ///
    /// Compaction folds run on a background thread and land in a later group
    /// commit, so `base` can briefly trail the threshold crossing. Tests and
    /// tools that need a deterministic view call this first.
    pub fn wait_for_compactions(&self) {
        let (reply, done) = mpsc::sync_channel(1);
        if self.enqueue_blocking(WriteCmd::Quiesce { reply }).is_ok() {
            let _ = done.recv();
        }
    }

    /// Async seal for callers on a Tokio runtime (waits on the writer thread's
    /// group commit without consuming a blocking thread).
    pub async fn seal_async(&self, key: String, epoch: Epoch) -> Result<SealReply, ReplicaError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.try_enqueue(WriteCmd::Seal {
            key,
            epoch,
            reply: ReplyTx::Async(reply_tx),
        })?;
        reply_rx
            .await
            .map_err(|_| ReplicaError::Unavailable("writer thread stopped".into()))?
    }

    /// Async append for callers on a Tokio runtime (waits on the writer
    /// thread's group commit without consuming a blocking thread).
    pub async fn append_async(
        &self,
        key: String,
        req: AppendRequest,
    ) -> Result<AppendReply, ReplicaError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.try_enqueue(WriteCmd::Append {
            key,
            req,
            reply: ReplyTx::Async(reply_tx),
        })?;
        reply_rx
            .await
            .map_err(|_| ReplicaError::Unavailable("writer thread stopped".into()))?
    }

    /// Async install for callers on a Tokio runtime (waits on the writer
    /// thread's group commit without consuming a blocking thread).
    pub async fn install_async(
        &self,
        key: String,
        req: InstallRequest,
    ) -> Result<InstallReply, ReplicaError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.try_enqueue(WriteCmd::Install {
            key,
            req,
            reply: ReplyTx::Async(reply_tx),
        })?;
        reply_rx
            .await
            .map_err(|_| ReplicaError::Unavailable("writer thread stopped".into()))?
    }

    fn enqueue_blocking(&self, cmd: WriteCmd) -> Result<(), ReplicaError> {
        let Some(tx) = &self.tx else {
            return Err(ReplicaError::Unavailable("replica closed".into()));
        };
        tx.send(cmd)
            .map_err(|_| ReplicaError::Unavailable("writer thread stopped".into()))
    }

    fn try_enqueue(&self, cmd: WriteCmd) -> Result<(), ReplicaError> {
        let Some(tx) = &self.tx else {
            return Err(ReplicaError::Unavailable("replica closed".into()));
        };
        tx.try_send(cmd).map_err(|e| match e {
            mpsc::TrySendError::Full(_) => {
                ReplicaError::Unavailable("replica write queue full".into())
            }
            mpsc::TrySendError::Disconnected(_) => {
                ReplicaError::Unavailable("writer thread stopped".into())
            }
        })
    }
}

impl Drop for SqliteReplica {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            // The compactor holds a sender too, so the writer only sees the
            // channel close after this tells it to stop dispatching jobs.
            let _ = tx.send(WriteCmd::Shutdown);
        }
        if let Some(handle) = self.writer.take() {
            let _ = handle.join();
        }
        self.readers.drain();
    }
}

impl Replica for SqliteReplica {
    fn seal(&self, key: &str, epoch: Epoch) -> Result<SealReply, ReplicaError> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.enqueue_blocking(WriteCmd::Seal {
            key: key.to_owned(),
            epoch,
            reply: ReplyTx::Sync(reply_tx),
        })?;
        reply_rx
            .recv()
            .map_err(|_| ReplicaError::Unavailable("writer thread stopped".into()))?
    }

    fn append(&self, key: &str, req: &AppendRequest) -> Result<AppendReply, ReplicaError> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.enqueue_blocking(WriteCmd::Append {
            key: key.to_owned(),
            req: req.clone(),
            reply: ReplyTx::Sync(reply_tx),
        })?;
        reply_rx
            .recv()
            .map_err(|_| ReplicaError::Unavailable("writer thread stopped".into()))?
    }

    fn install(&self, key: &str, req: &InstallRequest) -> Result<InstallReply, ReplicaError> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.enqueue_blocking(WriteCmd::Install {
            key: key.to_owned(),
            req: req.clone(),
            reply: ReplyTx::Sync(reply_tx),
        })?;
        reply_rx
            .recv()
            .map_err(|_| ReplicaError::Unavailable("writer thread stopped".into()))?
    }

    fn base(&self, key: &str) -> Result<Option<Base>, ReplicaError> {
        let guard = self.readers.checkout()?;
        read_base_from_conn(guard.conn(), key).map_err(ReplicaError::Unavailable)
    }

    fn read(&self, key: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
        if from == 0 {
            return Err(ReplicaError::Invalid("read starts at seq 1".into()));
        }
        let mut guard = self.readers.checkout()?;
        let tx = guard
            .conn_mut()
            .transaction()
            .map_err(|e| ReplicaError::Unavailable(format!("sqlite read begin: {e}")))?;

        let base_seq: Option<i64> = tx
            .prepare_cached("SELECT seq FROM bases WHERE key = ?1")
            .map_err(|e| ReplicaError::Unavailable(format!("sqlite read base prepare: {e}")))?
            .query_row(params![key], |row| row.get(0))
            .optional()
            .map_err(|e| ReplicaError::Unavailable(format!("sqlite read base query: {e}")))?;
        if let Some(bs_i64) = base_seq {
            let Ok(bs) = u64::try_from(bs_i64) else {
                return Err(ReplicaError::Unavailable(
                    "corrupt negative base seq".into(),
                ));
            };
            if from <= bs {
                return Err(ReplicaError::Invalid("compacted".into()));
            }
        }

        if max == 0 {
            tx.finish()
                .map_err(|e| ReplicaError::Unavailable(format!("sqlite read finish: {e}")))?;
            return Ok(Vec::new());
        }
        let Ok(from_i64) = i64::try_from(from) else {
            tx.finish()
                .map_err(|e| ReplicaError::Unavailable(format!("sqlite read finish: {e}")))?;
            return Ok(Vec::new());
        };
        let limit_i64 = i64::try_from(max).unwrap_or(i64::MAX);

        let mut out = Vec::new();
        {
            let mut stmt = tx
                .prepare_cached(
                    "SELECT seq, hash, body FROM entries \
                     WHERE key = ?1 AND seq >= ?2 \
                     ORDER BY seq ASC LIMIT ?3",
                )
                .map_err(|e| ReplicaError::Unavailable(format!("sqlite read prepare: {e}")))?;

            let mut rows = stmt
                .query(params![key, from_i64, limit_i64])
                .map_err(|e| ReplicaError::Unavailable(format!("sqlite read query: {e}")))?;

            let mut expected_seq = from;
            while let Some(row) = rows
                .next()
                .map_err(|e| ReplicaError::Unavailable(format!("sqlite read step: {e}")))?
            {
                let seq_i64: i64 = row
                    .get(0)
                    .map_err(|e| ReplicaError::Unavailable(format!("sqlite read seq: {e}")))?;
                let Ok(seq) = u64::try_from(seq_i64) else {
                    return Err(ReplicaError::Unavailable("corrupt negative seq".into()));
                };
                if seq != expected_seq {
                    break;
                }
                let hash_blob: Vec<u8> = row
                    .get(1)
                    .map_err(|e| ReplicaError::Unavailable(format!("sqlite read hash: {e}")))?;
                let hash_arr: [u8; 32] = hash_blob
                    .try_into()
                    .map_err(|_| ReplicaError::Unavailable("corrupt hash length on disk".into()))?;
                let body: Vec<u8> = row
                    .get(2)
                    .map_err(|e| ReplicaError::Unavailable(format!("sqlite read body: {e}")))?;
                let entry = Entry::decode(&body).map_err(|e| {
                    ReplicaError::Unavailable(format!("corrupt entry on disk: {e}"))
                })?;
                out.push(Stored {
                    entry,
                    hash: Hash(hash_arr),
                });
                expected_seq += 1;
            }
        }

        tx.finish()
            .map_err(|e| ReplicaError::Unavailable(format!("sqlite read finish: {e}")))?;
        Ok(out)
    }

    fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        let guard = self.readers.checkout()?;
        let mut stmt = guard
            .conn()
            .prepare_cached(
                "SELECT key, due FROM due_index \
                 WHERE due <= ?1 \
                 ORDER BY due ASC, key ASC LIMIT ?2",
            )
            .map_err(|e| ReplicaError::Unavailable(format!("sqlite due prepare: {e}")))?;
        let mut rows = stmt
            .query(params![now, limit_i64])
            .map_err(|e| ReplicaError::Unavailable(format!("sqlite due query: {e}")))?;
        let mut out = Vec::new();
        while let Some(row) = rows
            .next()
            .map_err(|e| ReplicaError::Unavailable(format!("sqlite due step: {e}")))?
        {
            let key: String = row
                .get(0)
                .map_err(|e| ReplicaError::Unavailable(format!("sqlite due key: {e}")))?;
            let due: i64 = row
                .get(1)
                .map_err(|e| ReplicaError::Unavailable(format!("sqlite due ts: {e}")))?;
            out.push((key, due));
        }
        Ok(out)
    }

    fn hints(&self, keys: &[String]) -> Result<Vec<Option<KeyHint>>, ReplicaError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut guard = self.readers.checkout()?;
        let tx = guard
            .conn_mut()
            .transaction()
            .map_err(|e| ReplicaError::Unavailable(format!("sqlite hints begin: {e}")))?;

        let mut out = Vec::with_capacity(keys.len());
        {
            let mut tail_stmt = tx
                .prepare_cached(
                    "SELECT seq, epoch, hash FROM entries \
                     WHERE key = ?1 AND seq > COALESCE((SELECT seq FROM bases WHERE key = ?1), 0) \
                     ORDER BY seq DESC LIMIT 1",
                )
                .map_err(|e| {
                    ReplicaError::Unavailable(format!("sqlite hints tail prepare: {e}"))
                })?;
            let mut base_stmt = tx
                .prepare_cached("SELECT seq, epoch, hash FROM bases WHERE key = ?1")
                .map_err(|e| {
                    ReplicaError::Unavailable(format!("sqlite hints base prepare: {e}"))
                })?;
            let mut due_stmt = tx
                .prepare_cached("SELECT due FROM due_index WHERE key = ?1")
                .map_err(|e| ReplicaError::Unavailable(format!("sqlite hints due prepare: {e}")))?;

            for key in keys {
                let tail_row: Option<(i64, i64, Vec<u8>)> = tail_stmt
                    .query_row(params![key], |row| {
                        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                    })
                    .optional()
                    .map_err(|e| {
                        ReplicaError::Unavailable(format!("sqlite hints tail query: {e}"))
                    })?;

                let pos_row = match tail_row {
                    Some(r) => Some(r),
                    None => base_stmt
                        .query_row(params![key], |row| {
                            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                        })
                        .optional()
                        .map_err(|e| {
                            ReplicaError::Unavailable(format!("sqlite hints base query: {e}"))
                        })?,
                };

                let hint = match pos_row {
                    None => None,
                    Some((seq_i64, epoch_i64, hash_blob)) => {
                        let Ok(seq) = u64::try_from(seq_i64) else {
                            return Err(ReplicaError::Unavailable("corrupt negative seq".into()));
                        };
                        let hash_arr: [u8; 32] = hash_blob.try_into().map_err(|_| {
                            ReplicaError::Unavailable("corrupt hash length on disk".into())
                        })?;
                        let due: Option<i64> = due_stmt
                            .query_row(params![key], |row| row.get(0))
                            .optional()
                            .map_err(|e| {
                                ReplicaError::Unavailable(format!("sqlite hints due query: {e}"))
                            })?;
                        Some(KeyHint {
                            last: LogPos {
                                seq,
                                epoch: epoch_i64 as u64,
                                hash: Hash(hash_arr),
                            },
                            due,
                        })
                    }
                };
                out.push(hint);
            }
        }

        tx.finish()
            .map_err(|e| ReplicaError::Unavailable(format!("sqlite hints finish: {e}")))?;
        Ok(out)
    }
}

fn open_write_conn(path: &Path, busy_ms: i32) -> Result<Connection, rusqlite::Error> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_CREATE
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(path, flags)?;
    conn.pragma_update(None, "busy_timeout", busy_ms)?;
    let mode: String =
        conn.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "failed to enable WAL journal_mode (got {mode})"
        )));
    }
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.pragma_update(None, "cache_size", -CACHE_KIB)?;
    // When the WAL restarts, SQLite truncates the file back to this size if a
    // burst (a large install or a stalled checkpoint) grew it past that, so
    // the WAL's disk high-water mark does not persist. Steady-state cycles
    // stay well below it and never truncate.
    conn.pragma_update(None, "journal_size_limit", JOURNAL_SIZE_LIMIT)?;
    Ok(conn)
}

/// WAL file size kept after a restart (bytes).
const JOURNAL_SIZE_LIMIT: i64 = 16 * 1024 * 1024;

fn open_read_conn(path: &Path, busy_ms: i32) -> Result<Connection, rusqlite::Error> {
    // Open read-write with query_only=ON so SQLite can map/create the -shm file
    // in WAL mode even if the writer hasn't written yet, while strictly
    // preventing any writes on this connection.
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(path, flags)?;
    conn.pragma_update(None, "busy_timeout", busy_ms)?;
    conn.pragma_update(None, "query_only", "ON")?;
    conn.pragma_update(None, "cache_size", -CACHE_KIB)?;
    Ok(conn)
}

/// On-disk format.
/// - Version 1: `entries` as `WITHOUT ROWID`.
/// - Version 2: `entries` as a rowid table with `UNIQUE (key, seq)`.
/// - Version 3: adds durable `bases` table for compacted log prefixes.
/// - Version 4: entries at or below a key's base seq may remain on disk until
///   they are garbage-collected; every query ignores them. A version 3 file
///   is a valid version 4 file and is upgraded in place. Version 3 binaries
///   refuse version 4 files instead of misreading the leftover entries.
const FORMAT_VERSION: i64 = 4;
/// Older format that opens unchanged as [`FORMAT_VERSION`].
const UPGRADABLE_VERSION: i64 = 3;

fn init_schema(conn: &Connection) -> Result<(), rusqlite::Error> {
    let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let has_tables: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' \
         AND name IN ('entries', 'bases', 'promises'))",
        [],
        |r| r.get(0),
    )?;
    if has_tables && version != FORMAT_VERSION && version != UPGRADABLE_VERSION {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "replica database format {version} is not supported (expected {FORMAT_VERSION}); \
             recreate the replica and let the owner re-replicate"
        )));
    }
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS promises (
             key TEXT PRIMARY KEY,
             epoch INTEGER NOT NULL
         ) WITHOUT ROWID;

         CREATE TABLE IF NOT EXISTS entries (
             key TEXT NOT NULL,
             seq INTEGER NOT NULL,
             epoch INTEGER NOT NULL,
             hash BLOB NOT NULL,
             body BLOB NOT NULL,
             UNIQUE (key, seq)
         );

         CREATE TABLE IF NOT EXISTS bases (
             key TEXT PRIMARY KEY,
             seq INTEGER NOT NULL,
             epoch INTEGER NOT NULL,
             hash BLOB NOT NULL,
             turns INTEGER NOT NULL,
             due INTEGER,
             digest BLOB NOT NULL,
             image BLOB NOT NULL
         );

         CREATE TABLE IF NOT EXISTS due_index (
             key TEXT PRIMARY KEY,
             due INTEGER NOT NULL
         ) WITHOUT ROWID;

         CREATE INDEX IF NOT EXISTS idx_due_index_due_key ON due_index (due, key);",
    )?;
    conn.pragma_update(None, "user_version", FORMAT_VERSION)
}

/// Page cache per connection, in KiB (SQLite's negative `cache_size`).
const CACHE_KIB: i64 = 32 * 1024;

struct LazyTx<'a> {
    conn: &'a mut Connection,
    begun: bool,
    committed: bool,
}

impl<'a> LazyTx<'a> {
    fn new(conn: &'a mut Connection) -> Self {
        Self {
            conn,
            begun: false,
            committed: false,
        }
    }

    fn conn(&self) -> &Connection {
        self.conn
    }

    fn ensure_begun(&mut self) -> rusqlite::Result<()> {
        if !self.begun {
            self.conn.execute_batch("BEGIN IMMEDIATE")?;
            self.begun = true;
        }
        Ok(())
    }

    fn commit(mut self) -> rusqlite::Result<()> {
        if self.begun {
            self.conn.execute_batch("COMMIT")?;
            self.committed = true;
        }
        Ok(())
    }

    fn rollback(mut self) {
        if self.begun && !self.committed {
            let _ = self.conn.execute_batch("ROLLBACK");
            self.committed = true;
        }
    }
}

impl Drop for LazyTx<'_> {
    fn drop(&mut self) {
        if self.begun && !self.committed {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
    }
}

struct KeyCache {
    meta: KeyMeta,
    /// Per-tail-entry delta content bytes, parallel to `meta.tail`.
    entry_bytes: Vec<usize>,
    /// A background fold for this key is in flight.
    compacting: bool,
    /// Highest seq known committed (from appends' commit index), so a
    /// threshold crossing suppressed by an in-flight fold is retried when it
    /// lands. Lowered on truncation.
    committed: Seq,
}

/// Dispatch a fold once the committed, uncompacted prefix crosses either
/// threshold and no fold is in flight. Returns whether a job was queued.
fn schedule_compaction(
    cache: &mut KeyCache,
    key: &str,
    cfg: &SqliteConfig,
    new_jobs: &mut Vec<CompactJob>,
) -> bool {
    let base_seq = cache.meta.base_seq();
    if cache.compacting || cache.committed <= base_seq {
        return false;
    }
    let count = usize::try_from(cache.committed - base_seq)
        .unwrap_or(usize::MAX)
        .min(cache.meta.tail.len());
    let delta_bytes: usize = cache.entry_bytes[..count].iter().sum();
    let hit_entries = cfg.compact_entries > 0 && (count as u64) >= cfg.compact_entries;
    let hit_bytes = cfg.compact_bytes > 0 && delta_bytes >= cfg.compact_bytes;
    if count == 0 || !(hit_entries || hit_bytes) {
        return false;
    }
    let Some(target) = cache.meta.at(base_seq + count as u64).copied() else {
        return false;
    };
    cache.compacting = true;
    new_jobs.push(CompactJob {
        id: 0,
        key: key.to_owned(),
        from: cache.meta.base,
        target,
    });
    true
}

/// Records the WAL frame count after each commit (`sqlite3_wal_hook`).
/// Installing a hook disables SQLite's inline autocheckpoint, so the writer
/// checkpoints itself after replying (see [`SqliteConfig::checkpoint_frames`]).
unsafe extern "C" fn wal_hook(
    arg: *mut c_void,
    _db: *mut ffi::sqlite3,
    _name: *const c_char,
    frames: c_int,
) -> c_int {
    // SAFETY: `arg` is `Arc::as_ptr` of a `WalCounters` that outlives the
    // connection.
    let cell = unsafe { &*(arg as *const WalCounters) };
    cell.frames.store(frames, Ordering::Relaxed);
    cell.commits.fetch_add(1, Ordering::Relaxed);
    ffi::SQLITE_OK
}

/// Updated by [`wal_hook`] after every commit on the writer connection.
#[derive(Default)]
struct WalCounters {
    /// Frames in the WAL after the last commit.
    frames: AtomicI32,
    /// Commits that wrote to the WAL.
    commits: AtomicU64,
}

struct WriterState {
    // Field order matters: `conn` drops (closes) before `wal_frames`.
    conn: Connection,
    wal_frames: Arc<WalCounters>,
    metas: HashMap<String, KeyCache>,
    stats: Arc<StatsCell>,
    /// Sender for background folds; `None` after shutdown.
    jobs: Option<mpsc::Sender<CompactJob>>,
    /// Id of the last job sent to the compactor. Ids are assigned in order
    /// and the single compactor answers in order.
    last_job: u64,
    /// Highest job id whose result arrived (or that can no longer arrive).
    resolved_job: u64,
    /// Waiters, each released once every job up to its watermark resolved.
    quiesce_waiters: Vec<(u64, mpsc::SyncSender<()>)>,
    checkpointer: Option<Checkpointer>,
    /// Incremented whenever the WAL frame count drops (the WAL restarted), so
    /// a background report from an earlier WAL generation is not trusted.
    wal_gen: u64,
    last_frames: i32,
    /// WAL commit count at the writer's last own checkpoint, so it does not
    /// repeat one until another commit changes the WAL.
    ckpt_commit: u64,
    /// Sequence numbers covered by `gc`.
    gc_pending: u64,
    /// Compacted entry ranges `(key, lo..=hi)` still on disk.
    gc: VecDeque<GcRange>,
}

struct GcRange {
    key: String,
    lo: Seq,
    hi: Seq,
}

/// A `Compacted` result arrived (or was dropped): the key may compact again.
fn resolve_job(resolved_job: &mut u64, metas: &mut HashMap<String, KeyCache>, id: u64, key: &str) {
    *resolved_job = (*resolved_job).max(id);
    if let Some(cache) = metas.get_mut(key) {
        cache.compacting = false;
    }
}

impl WriterState {
    /// Send this batch's jobs, in order, after its commit.
    fn dispatch(&mut self, jobs: Vec<CompactJob>) {
        for mut job in jobs {
            self.last_job += 1;
            job.id = self.last_job;
            let key = job.key.clone();
            let sent = self.jobs.as_ref().is_some_and(|tx| tx.send(job).is_ok());
            if !sent {
                // No result will ever arrive for this job.
                let id = self.last_job;
                resolve_job(&mut self.resolved_job, &mut self.metas, id, &key);
            }
        }
    }

    /// Jobs queued by a batch that rolled back are never sent, so waiters it
    /// registered must not wait for later jobs that reuse those ids.
    fn clamp_waiters(&mut self, from: usize) {
        let last = self.last_job;
        for (mark, _) in &mut self.quiesce_waiters[from..] {
            *mark = (*mark).min(last);
        }
    }

    /// Release every waiter whose jobs have all resolved. A watermark past
    /// `last_job` belongs to jobs of a batch that rolled back, which were
    /// never sent.
    fn release_waiters(&mut self) {
        let (resolved, last) = (self.resolved_job, self.last_job);
        self.quiesce_waiters.retain(|(mark, waiter)| {
            if resolved >= (*mark).min(last) {
                let _ = waiter.send(());
                false
            } else {
                true
            }
        });
    }
}

fn writer_loop(mut state: WriterState, rx: mpsc::Receiver<WriteCmd>, cfg: SqliteConfig) {
    let mut batch = Vec::with_capacity(cfg.max_batch.max(1));
    loop {
        let gc_pending = cfg.gc_chunk > 0 && !state.gc.is_empty();
        let idle_after = (gc_pending || writer_checkpoint_due(&state, &cfg)).then_some(IDLE_AFTER);
        match collect_batch(&rx, &cfg, &mut batch, idle_after) {
            Collected::Closed => break,
            Collected::Idle => {
                if gc_pending {
                    idle_gc(&mut state, &cfg);
                }
                maybe_checkpoint(&mut state, &cfg, true);
                continue;
            }
            Collected::Batch => {}
        }
        let started = Instant::now();
        let n = batch.len() as u64;
        process_batch(&mut state, &cfg, &mut batch);
        let st = &state.stats;
        st.batches.fetch_add(1, Ordering::Relaxed);
        st.commands.fetch_add(n, Ordering::Relaxed);
        record(&st.batch_us_total, &st.batch_us_max, started.elapsed());
        state.release_waiters();
        maybe_checkpoint(&mut state, &cfg, false);
    }
    // Stop background checkpoints before the writer connection closes.
    state.checkpointer.take();
}

/// Compactor thread: folds committed prefixes on its own read connection and
/// hands each result back to the writer, which validates and applies it in a
/// group commit. Exits when the writer drops the job sender.
fn compactor_loop(
    path: &Path,
    busy_ms: i32,
    jobs: mpsc::Receiver<CompactJob>,
    out: mpsc::SyncSender<WriteCmd>,
    stats: Arc<StatsCell>,
    #[cfg(test)] gate: Option<Arc<test_gates::Gate>>,
) {
    let mut conn: Option<Connection> = None;
    for job in jobs {
        #[cfg(test)]
        if let Some(g) = &gate {
            g.pass();
        }
        let started = Instant::now();
        if conn.is_none() {
            conn = open_read_conn(path, busy_ms).ok();
        }
        let base = conn.as_mut().and_then(|c| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| fold_job(c, &job)))
                .ok()
                .and_then(Result::ok)
                .flatten()
        });
        if base.is_none() {
            // Reopen next time in case the connection is the problem.
            conn = None;
        }
        record(&stats.fold_us_total, &stats.fold_us_max, started.elapsed());
        stats.folds.fetch_add(1, Ordering::Relaxed);
        let reply = WriteCmd::Compacted {
            id: job.id,
            key: job.key,
            from: job.from,
            target: job.target,
            base,
        };
        if out.send(reply).is_err() {
            return;
        }
    }
}

/// Read `job.from` and the committed entries `(from.seq, target.seq]` in one
/// read transaction and fold them. `Ok(None)` means the stored state no
/// longer matches the job (the writer would reject the result anyway).
fn fold_job(conn: &mut Connection, job: &CompactJob) -> Result<Option<Base>, String> {
    let tx = conn
        .transaction()
        .map_err(|e| format!("compact read begin: {e}"))?;
    // `fold_base` verifies the base digest, so skip the duplicate check here.
    let current = read_base_unverified(&tx, &job.key)?;
    if current.as_ref().map(|b| b.pos) != job.from {
        return Ok(None);
    }
    let from_seq = job.from.map_or(0, |p| p.seq);
    let up_to = job.target.seq;
    if up_to <= from_seq {
        return Ok(None);
    }
    let from_i64 = i64::try_from(from_seq).map_err(|_| "seq exceeds i64".to_owned())?;
    let up_to_i64 = i64::try_from(up_to).map_err(|_| "seq exceeds i64".to_owned())?;
    let mut entries = Vec::with_capacity((up_to - from_seq) as usize);
    {
        let mut stmt = tx
            .prepare_cached(
                "SELECT hash, body FROM entries \
                 WHERE key = ?1 AND seq > ?2 AND seq <= ?3 ORDER BY seq ASC",
            )
            .map_err(|e| format!("prepare compact entries: {e}"))?;
        let mut rows = stmt
            .query(params![job.key, from_i64, up_to_i64])
            .map_err(|e| format!("query compact entries: {e}"))?;
        while let Some(row) = rows
            .next()
            .map_err(|e| format!("step compact entries: {e}"))?
        {
            let hash_blob: Vec<u8> = row.get(0).map_err(|e| format!("hash: {e}"))?;
            let hash_arr: [u8; 32] = hash_blob
                .try_into()
                .map_err(|_| "corrupt hash length on disk".to_owned())?;
            let body: Vec<u8> = row.get(1).map_err(|e| format!("body: {e}"))?;
            let entry = Entry::decode(&body).map_err(|e| format!("decode entry: {e}"))?;
            entries.push(Stored {
                entry,
                hash: Hash(hash_arr),
            });
        }
    }
    tx.finish()
        .map_err(|e| format!("compact read finish: {e}"))?;
    // The stored prefix must still end at the authorized position. Its chain
    // hash commits to every entry before it.
    if entries.len() as u64 != up_to - from_seq
        || entries.last().map(Stored::pos) != Some(job.target)
    {
        return Ok(None);
    }
    fold_base(current.as_ref(), &entries)
        .map(Some)
        .map_err(|e| format!("fold base: {e}"))
}

/// Without the background checkpointer: a checkpoint is due and the writer
/// has not already run one since the last commit.
fn writer_checkpoint_due(state: &WriterState, cfg: &SqliteConfig) -> bool {
    let frames = state.wal_frames.frames.load(Ordering::Relaxed);
    state.checkpointer.is_none()
        && cfg.checkpoint_frames > 0
        && i64::from(frames) >= i64::from(cfg.checkpoint_frames)
        && state.wal_frames.commits.load(Ordering::Relaxed) != state.ckpt_commit
}

/// Checkpoint policy, run after each batch's replies are sent. Commits are
/// durable without it: under `synchronous = FULL` the WAL is fsynced at
/// commit, and every checkpoint fsyncs the database before SQLite may reuse
/// WAL frames.
///
/// SQLite only restarts the WAL from the beginning when it is completely
/// backfilled at the start of a write transaction. A background checkpoint
/// alone rarely achieves that under steady load (the writer appends while it
/// copies), so the WAL would grow without bound and every commit would extend
/// the file. Instead the background thread copies the bulk, and the writer
/// backfills the small remainder itself.
fn maybe_checkpoint(state: &mut WriterState, cfg: &SqliteConfig, idle: bool) {
    if cfg.checkpoint_frames == 0 {
        return;
    }
    let frames = state.wal_frames.frames.load(Ordering::Relaxed);
    let commits = state.wal_frames.commits.load(Ordering::Relaxed);
    if frames < state.last_frames {
        state.wal_gen += 1;
    }
    state.last_frames = frames;
    let threshold = i32::try_from(cfg.checkpoint_frames).unwrap_or(i32::MAX);
    if frames < threshold {
        return;
    }
    if commits == state.ckpt_commit {
        // Already checkpointed since the last commit; nothing new to copy.
        return;
    }
    let finish_inline = match &state.checkpointer {
        // Prefer idle time; checkpoint after a batch only past the cap.
        None => idle || frames >= threshold.saturating_mul(WRITER_CAP_FACTOR),
        Some(ck) => {
            let mut st = ck.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            let hard_cap = threshold.saturating_mul(HARD_CAP_FACTOR);
            if st.running || st.request.is_some() {
                if frames < hard_cap {
                    return;
                }
                // Backpressure: the background checkpoint is not keeping up.
                // Wait for it, then checkpoint here before taking more writes.
                while st.running || st.request.is_some() {
                    st = ck.shared.cv.wait(st).unwrap_or_else(|e| e.into_inner());
                }
            }
            let report = st.report.take();
            let small = (threshold / FINISH_DIVISOR).max(1);
            let caught_up = report.is_some_and(|r| {
                r.gen == state.wal_gen && r.complete && frames.saturating_sub(r.backfilled) <= small
            });
            if caught_up || frames >= hard_cap {
                true
            } else {
                st.request = Some(state.wal_gen);
                ck.shared.cv.notify_one();
                false
            }
        }
    };
    if finish_inline {
        let started = Instant::now();
        let _ = passive_checkpoint(&state.conn);
        state.ckpt_commit = commits;
        let st = &state.stats;
        st.checkpoints.fetch_add(1, Ordering::Relaxed);
        record(
            &st.checkpoint_us_total,
            &st.checkpoint_us_max,
            started.elapsed(),
        );
    }
}

/// `PRAGMA wal_checkpoint(PASSIVE)`: copies committed frames into the
/// database without waiting for the writer or readers. Returns
/// `(frames in WAL, frames backfilled)`.
fn passive_checkpoint(conn: &Connection) -> rusqlite::Result<(i32, i32)> {
    conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
        Ok((row.get::<_, i32>(1)?, row.get::<_, i32>(2)?))
    })
}

#[derive(Clone, Copy)]
struct CkptReport {
    gen: u64,
    /// The checkpoint ran without error and backfilled every frame that was
    /// in the WAL when it started.
    complete: bool,
    backfilled: i32,
}

#[derive(Default)]
struct CkptState {
    request: Option<u64>,
    running: bool,
    report: Option<CkptReport>,
    stop: bool,
}

struct CkptShared {
    state: Mutex<CkptState>,
    cv: Condvar,
}

/// Background PASSIVE checkpoints on a dedicated connection, requested by the
/// writer (see [`maybe_checkpoint`]).
struct Checkpointer {
    shared: Arc<CkptShared>,
    handle: Option<JoinHandle<()>>,
}

impl Checkpointer {
    fn start(
        path: PathBuf,
        busy_ms: i32,
        stats: Arc<StatsCell>,
        #[cfg(test)] gate: Option<Arc<test_gates::Gate>>,
    ) -> std::io::Result<Self> {
        let shared = Arc::new(CkptShared {
            state: Mutex::new(CkptState::default()),
            cv: Condvar::new(),
        });
        let worker = Arc::clone(&shared);
        let handle = thread::Builder::new()
            .name("replica-checkpoint".into())
            .spawn(move || {
                checkpointer_loop(
                    &path,
                    busy_ms,
                    &worker,
                    &stats,
                    #[cfg(test)]
                    gate,
                )
            })?;
        Ok(Self {
            shared,
            handle: Some(handle),
        })
    }
}

impl Drop for Checkpointer {
    fn drop(&mut self) {
        self.shared
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stop = true;
        self.shared.cv.notify_all();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn open_checkpoint_conn(path: &Path, busy_ms: i32) -> rusqlite::Result<Connection> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(path, flags)?;
    conn.pragma_update(None, "busy_timeout", busy_ms)?;
    // A checkpoint fsyncs the database according to the checkpointing
    // connection's own `synchronous` level. It must sync before the writer
    // can restart the WAL over the copied frames.
    conn.pragma_update(None, "synchronous", "FULL")?;
    Ok(conn)
}

fn checkpointer_loop(
    path: &Path,
    busy_ms: i32,
    shared: &CkptShared,
    stats: &StatsCell,
    #[cfg(test)] gate: Option<Arc<test_gates::Gate>>,
) {
    let mut conn: Option<Connection> = None;
    loop {
        let gen = {
            let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if st.stop {
                    return;
                }
                if let Some(gen) = st.request.take() {
                    st.running = true;
                    break gen;
                }
                st = shared.cv.wait(st).unwrap_or_else(|e| e.into_inner());
            }
        };
        #[cfg(test)]
        if let Some(g) = &gate {
            g.pass();
        }
        let started = Instant::now();
        if conn.is_none() {
            conn = open_checkpoint_conn(path, busy_ms).ok();
        }
        let result = conn.as_ref().map(passive_checkpoint);
        let report = match result {
            Some(Ok((log, backfilled))) => CkptReport {
                gen,
                complete: log >= 0 && backfilled == log,
                backfilled,
            },
            _ => {
                conn = None;
                CkptReport {
                    gen,
                    complete: false,
                    backfilled: 0,
                }
            }
        };
        stats.bg_checkpoints.fetch_add(1, Ordering::Relaxed);
        record(
            &stats.bg_checkpoint_us_total,
            &stats.bg_checkpoint_us_max,
            started.elapsed(),
        );
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        st.running = false;
        st.report = Some(report);
        drop(st);
        // Wake a writer waiting at the hard cap.
        shared.cv.notify_all();
    }
}

enum Collected {
    Batch,
    /// No command arrived within the idle timeout.
    Idle,
    /// Every sender is gone.
    Closed,
}

fn collect_batch(
    rx: &mpsc::Receiver<WriteCmd>,
    cfg: &SqliteConfig,
    batch: &mut Vec<WriteCmd>,
    idle_after: Option<Duration>,
) -> Collected {
    batch.clear();
    let first = match idle_after {
        None => match rx.recv() {
            Ok(cmd) => cmd,
            Err(_) => return Collected::Closed,
        },
        Some(timeout) => match rx.recv_timeout(timeout) {
            Ok(cmd) => cmd,
            Err(mpsc::RecvTimeoutError::Timeout) => return Collected::Idle,
            Err(mpsc::RecvTimeoutError::Disconnected) => return Collected::Closed,
        },
    };
    batch.push(first);
    let max_batch = cfg.max_batch.max(1);
    if batch.len() >= max_batch {
        return Collected::Batch;
    }

    while batch.len() < max_batch {
        match rx.try_recv() {
            Ok(cmd) => batch.push(cmd),
            Err(mpsc::TryRecvError::Empty) => break,
            Err(mpsc::TryRecvError::Disconnected) => return Collected::Batch,
        }
    }
    if batch.len() >= max_batch || cfg.batch_window.is_zero() {
        return Collected::Batch;
    }

    let batch_deadline = Instant::now() + cfg.batch_window;
    while batch.len() < max_batch {
        let now = Instant::now();
        if now >= batch_deadline {
            break;
        }
        let rem = batch_deadline - now;
        let wait = if cfg.idle_linger.is_zero() {
            rem
        } else {
            rem.min(cfg.idle_linger)
        };
        match rx.recv_timeout(wait) {
            Ok(cmd) => {
                batch.push(cmd);
                while batch.len() < max_batch {
                    match rx.try_recv() {
                        Ok(cmd) => batch.push(cmd),
                        Err(mpsc::TryRecvError::Empty) => break,
                        Err(mpsc::TryRecvError::Disconnected) => return Collected::Batch,
                    }
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => break,
            Err(mpsc::RecvTimeoutError::Disconnected) => return Collected::Batch,
        }
    }
    Collected::Batch
}

fn process_batch(state: &mut WriterState, cfg: &SqliteConfig, batch: &mut Vec<WriteCmd>) {
    let mut touched_keys: HashSet<String> = HashSet::new();
    let mut replies: Vec<PendingReply> = Vec::with_capacity(batch.len());
    let mut new_jobs: Vec<CompactJob> = Vec::new();
    let mut new_gc: Vec<GcRange> = Vec::new();
    let mut appended: u64 = 0;
    let waiters_before = state.quiesce_waiters.len();
    let mut iter = batch.drain(..);
    let mut tx = LazyTx::new(&mut state.conn);

    let mut abort_err: Option<String> = None;

    for cmd in iter.by_ref() {
        match cmd {
            WriteCmd::Seal { key, epoch, reply } => {
                if !state.metas.contains_key(&key) {
                    match load_key_meta(tx.conn(), &key) {
                        Ok(cache) => {
                            state.metas.insert(key.clone(), cache);
                        }
                        Err(e) => {
                            reply.send(Err(ReplicaError::Unavailable(e.clone())));
                            abort_err = Some(e);
                            break;
                        }
                    }
                }
                let plan = match plan_seal(&state.metas.get(&key).unwrap().meta, epoch) {
                    Ok(p) => p,
                    Err(e) => {
                        replies.push(PendingReply::Seal {
                            tx: reply,
                            res: Err(e),
                        });
                        continue;
                    }
                };
                if let Some(new_promised) = plan.promised {
                    touched_keys.insert(key.clone());
                    if let Err(e) = apply_promise(&mut tx, &key, new_promised) {
                        let msg = format!("sqlite seal write: {e}");
                        reply.send(Err(ReplicaError::Unavailable(msg.clone())));
                        abort_err = Some(msg);
                        break;
                    }
                    state.metas.get_mut(&key).unwrap().meta.promised = new_promised;
                }
                replies.push(PendingReply::Seal {
                    tx: reply,
                    res: Ok(plan.reply),
                });
            }
            WriteCmd::Append { key, req, reply } => {
                if !state.metas.contains_key(&key) {
                    match load_key_meta(tx.conn(), &key) {
                        Ok(cache) => {
                            state.metas.insert(key.clone(), cache);
                        }
                        Err(e) => {
                            reply.send(Err(ReplicaError::Unavailable(e.clone())));
                            abort_err = Some(e);
                            break;
                        }
                    }
                }
                let plan = match plan_append(&state.metas.get(&key).unwrap().meta, &req) {
                    Ok(p) => p,
                    Err(e) => {
                        replies.push(PendingReply::Append {
                            tx: reply,
                            res: Err(e),
                        });
                        continue;
                    }
                };
                if let Err(e) = validate_append_deltas(&plan.append) {
                    replies.push(PendingReply::Append {
                        tx: reply,
                        res: Err(e),
                    });
                    continue;
                }
                let has_mutation = plan.promised.is_some()
                    || plan.truncate_from.is_some()
                    || !plan.append.is_empty();
                if has_mutation {
                    touched_keys.insert(key.clone());
                    if let Err(e) = apply_append_plan(&mut tx, &key, &plan) {
                        let msg = format!("sqlite append write: {e}");
                        reply.send(Err(ReplicaError::Unavailable(msg.clone())));
                        abort_err = Some(msg);
                        break;
                    }
                    let cache = state.metas.get_mut(&key).unwrap();
                    if let Some(new_promised) = plan.promised {
                        cache.meta.promised = new_promised;
                    }
                    if let Some(from) = plan.truncate_from {
                        let keep = (from - cache.meta.base_seq() - 1) as usize;
                        cache.meta.tail.truncate(keep);
                        cache.entry_bytes.truncate(keep);
                        cache.committed = cache.committed.min(from - 1);
                    }
                    appended += plan.append.len() as u64;
                    for stored in &plan.append {
                        cache.meta.tail.push(stored.pos());
                        cache.entry_bytes.push(stored_delta_bytes(stored));
                    }
                }

                // Once the committed prefix crosses either threshold, fold it
                // into a new base on the compactor thread. The fold is
                // dispatched only after this batch commits, and its result is
                // validated against the then-current state before it is applied.
                let cache = state.metas.get_mut(&key).unwrap();
                cache.committed = cache.committed.max(plan.compactable);
                // On rollback the cache entry is evicted, which also clears
                // the flag for the undispatched job.
                if schedule_compaction(cache, &key, cfg, &mut new_jobs) {
                    touched_keys.insert(key.clone());
                }

                replies.push(PendingReply::Append {
                    tx: reply,
                    res: Ok(plan.reply),
                });
            }
            WriteCmd::Install { key, req, reply } => {
                if !state.metas.contains_key(&key) {
                    match load_key_meta(tx.conn(), &key) {
                        Ok(cache) => {
                            state.metas.insert(key.clone(), cache);
                        }
                        Err(e) => {
                            reply.send(Err(ReplicaError::Unavailable(e.clone())));
                            abort_err = Some(e);
                            break;
                        }
                    }
                }
                let plan = match plan_install(&state.metas.get(&key).unwrap().meta, &req) {
                    Ok(p) => p,
                    Err(e) => {
                        replies.push(PendingReply::Install {
                            tx: reply,
                            res: Err(e),
                        });
                        continue;
                    }
                };
                let has_mutation = plan.promised.is_some() || plan.action != InstallAction::Noop;
                if has_mutation {
                    touched_keys.insert(key.clone());
                    if let Err(e) = apply_install_plan(&mut tx, &key, &req.base, &plan) {
                        let msg = format!("sqlite install write: {e}");
                        reply.send(Err(ReplicaError::Unavailable(msg.clone())));
                        abort_err = Some(msg);
                        break;
                    }
                    let cache = state.metas.get_mut(&key).unwrap();
                    if let Some(new_promised) = plan.promised {
                        cache.meta.promised = new_promised;
                    }
                    if plan.action != InstallAction::Noop && cfg.gc_chunk > 0 {
                        // Entries at or below the new base are left for GC.
                        new_gc.push(GcRange {
                            key: key.clone(),
                            lo: cache.meta.base_seq() + 1,
                            hi: req.base.pos.seq,
                        });
                    }
                    match plan.action {
                        InstallAction::Noop => {}
                        InstallAction::AdvanceBase => {
                            cache.committed = cache.committed.max(req.base.pos.seq);
                            let drop_count = (req.base.pos.seq - cache.meta.base_seq()) as usize;
                            cache.meta.tail.drain(..drop_count);
                            cache.entry_bytes.drain(..drop_count);
                            cache.meta.base = Some(req.base.pos);
                        }
                        InstallAction::ReplaceAll => {
                            cache.meta.tail.clear();
                            cache.entry_bytes.clear();
                            cache.meta.base = Some(req.base.pos);
                            cache.committed = req.base.pos.seq;
                        }
                    }
                }
                replies.push(PendingReply::Install {
                    tx: reply,
                    res: Ok(plan.reply),
                });
            }
            WriteCmd::Compacted {
                id,
                key,
                from,
                target,
                base,
            } => {
                resolve_job(&mut state.resolved_job, &mut state.metas, id, &key);
                let Some(base) = base else {
                    continue;
                };
                if !state.metas.contains_key(&key) {
                    match load_key_meta(tx.conn(), &key) {
                        Ok(cache) => {
                            state.metas.insert(key.clone(), cache);
                        }
                        Err(e) => {
                            abort_err = Some(e);
                            break;
                        }
                    }
                }
                // Apply only if the base the fold started from is still
                // current, the fold ends at the position the commit index
                // authorized, and the stored entry at that seq still has that
                // position. The chain hash at that seq commits to every entry
                // before it, so the folded prefix is exactly what is stored
                // and exactly what was authorized.
                let cache = state.metas.get(&key).unwrap();
                let base_seq = cache.meta.base_seq();
                let current = cache.meta.base == from
                    && base.pos == target
                    && target.seq > base_seq
                    && cache.meta.at(target.seq) == Some(&target);
                if !current {
                    state
                        .stats
                        .compactions_discarded
                        .fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                let started = Instant::now();
                let applied = apply_compaction(&mut tx, &key, &base);
                let st = &state.stats;
                record(&st.compact_us_total, &st.compact_us_max, started.elapsed());
                match applied {
                    Ok(()) => {}
                    Err(SavepointError::RolledBack) => {
                        // Rolled back to its savepoint: the key is unchanged
                        // and the next threshold crossing retries. Other
                        // commands in the batch are unaffected.
                        st.compactions_discarded.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    Err(SavepointError::Fatal(msg)) => {
                        abort_err = Some(format!("sqlite compact write: {msg}"));
                        break;
                    }
                }
                st.compactions.fetch_add(1, Ordering::Relaxed);
                touched_keys.insert(key.clone());
                let count = (base.pos.seq - base_seq) as usize;
                let cache = state.metas.get_mut(&key).unwrap();
                cache.meta.base = Some(base.pos);
                cache.meta.tail.drain(..count);
                cache.entry_bytes.drain(..count);
                // A threshold crossing suppressed while this fold ran.
                if schedule_compaction(cache, &key, cfg, &mut new_jobs) {
                    touched_keys.insert(key.clone());
                }
                if cfg.gc_chunk > 0 {
                    new_gc.push(GcRange {
                        key,
                        lo: base_seq + 1,
                        hi: base.pos.seq,
                    });
                }
            }
            WriteCmd::Quiesce { reply } => {
                // Jobs from earlier commands in this batch get the next ids.
                let mark = state.last_job + new_jobs.len() as u64;
                state.quiesce_waiters.push((mark, reply));
            }
            WriteCmd::Shutdown => {
                // The compactor finishes queued jobs, sends their results and
                // exits, which closes the channel once the owner is gone.
                state.jobs = None;
            }
        }
    }

    // Compacted entries are normally collected while the writer is idle.
    // Under saturation the writer may never idle, so past a backlog bound a
    // batch that commits anyway also deletes as many as it appended (plus a
    // chunk), which keeps up with any append rate.
    let mut gc_done = 0;
    if abort_err.is_none() && tx.begun && cfg.gc_chunk > 0 && state.gc_pending > GC_BACKLOG_HIGH {
        match gc_step(&mut tx, &state.gc, cfg.gc_chunk.saturating_add(appended)) {
            Ok(done) => gc_done = done,
            Err(msg) => abort_err = Some(format!("sqlite gc: {msg}")),
        }
    }

    if let Some(msg) = abort_err {
        tx.rollback();
        for key in touched_keys {
            state.metas.remove(&key);
        }
        for pending in replies {
            pending.send_unavailable(msg.clone());
        }
        let remaining: Vec<WriteCmd> = iter.collect();
        for cmd in remaining {
            match cmd {
                WriteCmd::Compacted { id, key, .. } => {
                    resolve_job(&mut state.resolved_job, &mut state.metas, id, &key)
                }
                WriteCmd::Quiesce { reply } => state.quiesce_waiters.push((state.last_job, reply)),
                WriteCmd::Shutdown => state.jobs = None,
                other => other.fail_unavailable(msg.clone()),
            }
        }
        state.clamp_waiters(waiters_before);
        return;
    }

    let commit_started = Instant::now();
    let committed = tx.commit();
    record(
        &state.stats.commit_us_total,
        &state.stats.commit_us_max,
        commit_started.elapsed(),
    );
    if let Err(e) = committed {
        state.clamp_waiters(waiters_before);
        let msg = format!("sqlite commit failed: {e}");
        for key in touched_keys {
            state.metas.remove(&key);
        }
        for pending in replies {
            pending.send_unavailable(msg.clone());
        }
        return;
    }

    for pending in replies {
        pending.send();
    }
    advance_gc(&mut state.gc, gc_done);
    state.gc_pending -= gc_done;
    state.gc_pending += gc_backlog_of(&new_gc);
    state.gc.extend(new_gc);
    state
        .stats
        .gc_backlog
        .store(state.gc_pending, Ordering::Relaxed);
    state.dispatch(new_jobs);
}

/// Delete up to `budget` compacted entries from the front of `gc` inside
/// the open transaction. Returns how many sequence numbers were covered, for
/// [`advance_gc`] after the commit succeeds. A failed delete is rolled back to
/// a savepoint and covers nothing. `Err` means the savepoint could not be
/// rolled back or SQLite ended the outer transaction (for example on
/// `SQLITE_FULL`), so the caller must abandon the whole transaction: any
/// further statement would run in autocommit.
fn gc_step(tx: &mut LazyTx<'_>, gc: &VecDeque<GcRange>, budget: u64) -> Result<u64, String> {
    if gc.is_empty() || budget == 0 {
        return Ok(0);
    }
    let conn = tx.conn();
    with_savepoint(conn, "gc", || {
        let mut budget = budget;
        let mut covered = 0;
        // The base-seq bound keeps a stale range from ever touching live
        // entries, whatever happened to the key since it was queued.
        let mut stmt = conn.prepare_cached(
            "DELETE FROM entries WHERE key = ?1 AND seq >= ?2 AND seq <= ?3 \
             AND seq <= COALESCE((SELECT seq FROM bases WHERE key = ?1), 0)",
        )?;
        for range in gc {
            if budget == 0 {
                break;
            }
            let n = (range.hi - range.lo + 1).min(budget);
            let lo = i64::try_from(range.lo)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            let hi = i64::try_from(range.lo + n - 1)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            stmt.execute(params![range.key, lo, hi])?;
            budget -= n;
            covered += n;
        }
        Ok(covered)
    })
    .or_else(|e| match e {
        SavepointError::RolledBack => Ok(0),
        SavepointError::Fatal(msg) => Err(msg),
    })
}

enum SavepointError {
    /// The work failed and was rolled back to the savepoint; the outer
    /// transaction is intact.
    RolledBack,
    /// The outer transaction is gone or in an unknown state.
    Fatal(String),
}

/// Run `f` inside `SAVEPOINT name` within an already open transaction.
fn with_savepoint<T>(
    conn: &Connection,
    name: &str,
    f: impl FnOnce() -> rusqlite::Result<T>,
) -> Result<T, SavepointError> {
    if conn.is_autocommit() {
        return Err(SavepointError::Fatal("no open transaction".into()));
    }
    conn.execute_batch(&format!("SAVEPOINT {name}"))
        .map_err(|e| SavepointError::Fatal(format!("savepoint: {e}")))?;
    let result = f();
    let outcome = match result {
        Ok(v) => conn
            .execute_batch(&format!("RELEASE {name}"))
            .map(|()| v)
            .map_err(|e| SavepointError::Fatal(format!("release: {e}"))),
        Err(_) => match conn.execute_batch(&format!("ROLLBACK TO {name}; RELEASE {name}")) {
            Ok(()) => Err(SavepointError::RolledBack),
            Err(e) => Err(SavepointError::Fatal(format!("rollback to savepoint: {e}"))),
        },
    };
    // SQLite rolls back the whole transaction on some errors (SQLITE_FULL,
    // I/O errors, ...), after which statements would autocommit.
    if conn.is_autocommit() {
        return Err(SavepointError::Fatal("transaction was rolled back".into()));
    }
    outcome
}

fn gc_backlog(gc: &VecDeque<GcRange>) -> u64 {
    gc.iter().map(|g| g.hi - g.lo + 1).sum()
}

fn gc_backlog_of(gc: &[GcRange]) -> u64 {
    gc.iter().map(|g| g.hi.saturating_sub(g.lo) + 1).sum()
}

/// Collect one chunk of compacted entries in its own transaction while the
/// writer has nothing else to do.
///
/// The transaction commits with `synchronous = NORMAL` (no fsync), because
/// losing it is harmless: on reopen the leftover entries are invisible and
/// rediscovered by [`find_compacted_entries`]. It cannot affect any durable
/// commit: every later `FULL` commit, and every checkpoint, fsyncs the whole
/// WAL file first, which covers these frames too. `FULL` is restored and
/// verified before any other transaction; if that fails the writer stops
/// rather than commit acknowledged writes without fsync.
fn idle_gc(state: &mut WriterState, cfg: &SqliteConfig) {
    if state
        .conn
        .pragma_update(None, "synchronous", "NORMAL")
        .is_err()
    {
        restore_full_sync(&state.conn);
        return;
    }
    let done = {
        let mut tx = LazyTx::new(&mut state.conn);
        let done = match tx.ensure_begun() {
            Ok(()) => gc_step(&mut tx, &state.gc, cfg.gc_chunk).unwrap_or(0),
            Err(_) => 0,
        };
        // On error or no progress the transaction rolls back on drop.
        if done > 0 && tx.commit().is_ok() {
            done
        } else {
            0
        }
    };
    restore_full_sync(&state.conn);
    if done > 0 {
        advance_gc(&mut state.gc, done);
        state.gc_pending -= done;
        state
            .stats
            .gc_backlog
            .store(state.gc_pending, Ordering::Relaxed);
    }
}

/// Put the writer connection back to `synchronous = FULL` and verify it.
/// Panics (stopping the writer thread, so every later write fails as
/// unavailable) if it cannot, since commits must never skip their fsync.
fn restore_full_sync(conn: &Connection) {
    const FULL: i64 = 2;
    for _ in 0..3 {
        let _ = conn.pragma_update(None, "synchronous", "FULL");
        let level: rusqlite::Result<i64> =
            conn.pragma_query_value(None, "synchronous", |row| row.get(0));
        if level.is_ok_and(|l| l == FULL) {
            return;
        }
    }
    panic!("replica writer could not restore synchronous = FULL");
}

/// Drop `covered` sequence numbers from the front of the queue.
fn advance_gc(gc: &mut VecDeque<GcRange>, mut covered: u64) {
    while covered > 0 {
        let Some(front) = gc.front_mut() else {
            return;
        };
        let n = (front.hi - front.lo + 1).min(covered);
        front.lo += n;
        covered -= n;
        if front.lo > front.hi {
            gc.pop_front();
        }
    }
}

/// Compacted entries left on disk by an earlier process (format 4 deletes
/// them lazily), as one range per key.
fn find_compacted_entries(conn: &Connection) -> rusqlite::Result<VecDeque<GcRange>> {
    let mut stmt = conn.prepare(
        "SELECT e.key, MIN(e.seq), b.seq FROM entries e JOIN bases b ON b.key = e.key \
         WHERE e.seq <= b.seq GROUP BY e.key",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, i64>(2)?,
        ))
    })?;
    let mut out = VecDeque::new();
    for row in rows {
        let (key, lo, hi) = row?;
        if let (Ok(lo), Ok(hi)) = (u64::try_from(lo), u64::try_from(hi)) {
            if lo <= hi {
                out.push_back(GcRange { key, lo, hi });
            }
        }
    }
    Ok(out)
}

fn validate_append_deltas(entries: &[Stored]) -> Result<(), ReplicaError> {
    for stored in entries {
        if let Payload::Turn { delta, .. } = &stored.entry.payload {
            delta
                .validate()
                .map_err(|e| ReplicaError::Invalid(e.to_string()))?;
        }
    }
    Ok(())
}

fn read_base_from_conn(conn: &Connection, key: &str) -> Result<Option<Base>, String> {
    let base = read_base_unverified(conn, key)?;
    if let Some(b) = &base {
        b.verify()
            .map_err(|e| format!("corrupt base on disk: {e}"))?;
    }
    Ok(base)
}

/// Read a stored base without checking its digest (callers verify).
fn read_base_unverified(conn: &Connection, key: &str) -> Result<Option<Base>, String> {
    let row = conn
        .prepare_cached(
            "SELECT seq, epoch, hash, turns, due, digest, image FROM bases WHERE key = ?1",
        )
        .map_err(|e| format!("sqlite read base prepare: {e}"))?
        .query_row(params![key], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Vec<u8>>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, Option<i64>>(4)?,
                row.get::<_, Vec<u8>>(5)?,
                row.get::<_, Vec<u8>>(6)?,
            ))
        })
        .optional()
        .map_err(|e| format!("sqlite read base query: {e}"))?;

    let Some((seq_i64, epoch_i64, hash_blob, turns_i64, due, digest_blob, image)) = row else {
        return Ok(None);
    };
    let seq = u64::try_from(seq_i64).map_err(|_| "corrupt negative base seq on disk".to_owned())?;
    let epoch =
        u64::try_from(epoch_i64).map_err(|_| "corrupt negative base epoch on disk".to_owned())?;
    let turns =
        u64::try_from(turns_i64).map_err(|_| "corrupt negative base turns on disk".to_owned())?;
    let hash_arr: [u8; 32] = hash_blob
        .try_into()
        .map_err(|_| "corrupt base hash length on disk".to_owned())?;
    let digest_arr: [u8; 32] = digest_blob
        .try_into()
        .map_err(|_| "corrupt base digest length on disk".to_owned())?;
    let base = Base {
        pos: LogPos {
            seq,
            epoch,
            hash: Hash(hash_arr),
        },
        turns,
        due,
        image,
        digest: Hash(digest_arr),
    };
    Ok(Some(base))
}

fn load_key_meta(conn: &Connection, key: &str) -> Result<KeyCache, String> {
    let promised: Epoch = conn
        .prepare_cached("SELECT epoch FROM promises WHERE key = ?1")
        .map_err(|e| format!("sqlite load promise prepare: {e}"))?
        .query_row(params![key], |row| row.get::<_, i64>(0))
        .optional()
        .map_err(|e| format!("sqlite load promise: {e}"))?
        .map_or(0, |e| e as u64);

    let base_row: Option<(i64, i64, Vec<u8>)> = conn
        .prepare_cached("SELECT seq, epoch, hash FROM bases WHERE key = ?1")
        .map_err(|e| format!("sqlite load base prepare: {e}"))?
        .query_row(params![key], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()
        .map_err(|e| format!("sqlite load base: {e}"))?;

    let base = match base_row {
        None => None,
        Some((seq_i64, epoch_i64, hash_blob)) => {
            let seq = u64::try_from(seq_i64)
                .map_err(|_| "corrupt negative base seq on disk".to_owned())?;
            let epoch = u64::try_from(epoch_i64)
                .map_err(|_| "corrupt negative base epoch on disk".to_owned())?;
            if seq == 0 || epoch == 0 {
                return Err("corrupt zero base seq or epoch on disk".to_owned());
            }
            let hash: [u8; 32] = hash_blob
                .try_into()
                .map_err(|_| "corrupt base hash length on disk".to_owned())?;
            Some(LogPos {
                seq,
                epoch,
                hash: Hash(hash),
            })
        }
    };
    let base_seq = base.map_or(0, |b| b.seq);

    let mut stmt = conn
        .prepare_cached(
            "SELECT seq, epoch, hash, length(body) FROM entries \
             WHERE key = ?1 AND seq > ?2 ORDER BY seq ASC",
        )
        .map_err(|e| format!("sqlite load entries prepare: {e}"))?;
    let base_seq_i64 =
        i64::try_from(base_seq).map_err(|_| "base seq exceeds i64 on disk".to_owned())?;
    let mut rows = stmt
        .query(params![key, base_seq_i64])
        .map_err(|e| format!("sqlite load entries query: {e}"))?;
    let mut tail = Vec::new();
    let mut entry_bytes = Vec::new();
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("sqlite load entries step: {e}"))?
    {
        let seq_i64: i64 = row
            .get(0)
            .map_err(|e| format!("sqlite load entries seq: {e}"))?;
        let seq = u64::try_from(seq_i64).map_err(|_| "corrupt negative seq on disk".to_owned())?;
        let expected = base_seq + tail.len() as u64 + 1;
        if seq != expected {
            return Err(format!(
                "corrupt gap in entries for key {key}: expected {expected}, found {seq}"
            ));
        }
        let epoch_i64: i64 = row
            .get(1)
            .map_err(|e| format!("sqlite load entries epoch: {e}"))?;
        let hash_blob: Vec<u8> = row
            .get(2)
            .map_err(|e| format!("sqlite load entries hash: {e}"))?;
        let hash: [u8; 32] = hash_blob
            .try_into()
            .map_err(|_| "corrupt hash length on disk".to_owned())?;
        let body_len_i64: i64 = row
            .get(3)
            .map_err(|e| format!("sqlite load entries length: {e}"))?;
        // An encoded `EpochStart` entry is exactly 21 bytes, so subtracting 21
        // yields 0 for `EpochStart` and closely approximates delta content bytes
        // for `Turn` without reading overflow pages.
        let approx_delta = usize::try_from(body_len_i64)
            .unwrap_or(0)
            .saturating_sub(21);
        tail.push(LogPos {
            seq,
            epoch: epoch_i64 as u64,
            hash: Hash(hash),
        });
        entry_bytes.push(approx_delta);
    }
    Ok(KeyCache {
        meta: KeyMeta {
            promised,
            base,
            tail,
        },
        entry_bytes,
        compacting: false,
        committed: base_seq,
    })
}

fn apply_promise(tx: &mut LazyTx<'_>, key: &str, promised: Epoch) -> rusqlite::Result<()> {
    tx.ensure_begun()?;
    let mut stmt = tx.conn().prepare_cached(
        "INSERT INTO promises (key, epoch) VALUES (?1, ?2) \
         ON CONFLICT(key) DO UPDATE SET epoch = excluded.epoch",
    )?;
    stmt.execute(params![key, promised as i64])?;
    Ok(())
}

fn upsert_base(conn: &Connection, key: &str, base: &Base) -> rusqlite::Result<()> {
    let seq_i64 = i64::try_from(base.pos.seq)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    let turns_i64 = i64::try_from(base.turns)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    let mut stmt = conn.prepare_cached(
        "INSERT INTO bases (key, seq, epoch, hash, turns, due, digest, image) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
         ON CONFLICT(key) DO UPDATE SET \
             seq = excluded.seq, \
             epoch = excluded.epoch, \
             hash = excluded.hash, \
             turns = excluded.turns, \
             due = excluded.due, \
             digest = excluded.digest, \
             image = excluded.image",
    )?;
    stmt.execute(params![
        key,
        seq_i64,
        base.pos.epoch as i64,
        base.pos.hash.0.as_slice(),
        turns_i64,
        base.due,
        base.digest.0.as_slice(),
        base.image.as_slice(),
    ])?;
    Ok(())
}

fn apply_append_plan(
    tx: &mut LazyTx<'_>,
    key: &str,
    plan: &regional_log::AppendPlan,
) -> rusqlite::Result<()> {
    tx.ensure_begun()?;
    if let Some(promised) = plan.promised {
        let mut stmt = tx.conn().prepare_cached(
            "INSERT INTO promises (key, epoch) VALUES (?1, ?2) \
             ON CONFLICT(key) DO UPDATE SET epoch = excluded.epoch",
        )?;
        stmt.execute(params![key, promised as i64])?;
    }
    if let Some(from) = plan.truncate_from {
        let from_i64 = i64::try_from(from)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        let mut stmt = tx
            .conn()
            .prepare_cached("DELETE FROM entries WHERE key = ?1 AND seq >= ?2")?;
        stmt.execute(params![key, from_i64])?;
    }
    if !plan.append.is_empty() {
        let mut stmt = tx.conn().prepare_cached(
            "INSERT INTO entries (key, seq, epoch, hash, body) VALUES (?1, ?2, ?3, ?4, ?5)",
        )?;
        for stored in &plan.append {
            let seq_i64 = i64::try_from(stored.entry.seq)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            let body = stored.entry.encode();
            stmt.execute(params![
                key,
                seq_i64,
                stored.entry.epoch as i64,
                stored.hash.0.as_slice(),
                body.as_slice(),
            ])?;
        }
    }

    let appended_due: Option<Option<i64>> =
        plan.append
            .iter()
            .rev()
            .find_map(|s| match &s.entry.payload {
                Payload::Turn { due, .. } => Some(*due),
                Payload::EpochStart => None,
            });
    if let Some(new_due) = appended_due {
        update_due_index(tx.conn(), key, new_due)?;
    } else if plan.truncate_from.is_some() {
        let recomputed = compute_due_from_db(tx.conn(), key)?;
        update_due_index(tx.conn(), key, recomputed)?;
    }
    Ok(())
}

/// Replace the base with a validated fold. The entries it covers stay on disk
/// until [`gc_step`] deletes them in small chunks; every query ignores entries
/// at or below the key's base seq.
fn apply_compaction(tx: &mut LazyTx<'_>, key: &str, base: &Base) -> Result<(), SavepointError> {
    tx.ensure_begun()
        .map_err(|e| SavepointError::Fatal(format!("begin: {e}")))?;
    let conn = tx.conn();
    with_savepoint(conn, "compact", || upsert_base(conn, key, base))
}

fn apply_install_plan(
    tx: &mut LazyTx<'_>,
    key: &str,
    base: &Base,
    plan: &InstallPlan,
) -> rusqlite::Result<()> {
    tx.ensure_begun()?;
    if let Some(promised) = plan.promised {
        let mut stmt = tx.conn().prepare_cached(
            "INSERT INTO promises (key, epoch) VALUES (?1, ?2) \
             ON CONFLICT(key) DO UPDATE SET epoch = excluded.epoch",
        )?;
        stmt.execute(params![key, promised as i64])?;
    }
    match plan.action {
        InstallAction::Noop => {}
        // Entries at or below the new base become invisible at once and are
        // deleted later by GC, like a compaction's, so an install never
        // deletes a whole prefix inside a group commit.
        InstallAction::AdvanceBase => {
            upsert_base(tx.conn(), key, base)?;
            let recomputed = compute_due_from_db(tx.conn(), key)?;
            update_due_index(tx.conn(), key, recomputed)?;
        }
        InstallAction::ReplaceAll => {
            upsert_base(tx.conn(), key, base)?;
            // Entries above the new base belong to a replaced history.
            let seq_i64 = i64::try_from(base.pos.seq)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            tx.conn()
                .prepare_cached("DELETE FROM entries WHERE key = ?1 AND seq > ?2")?
                .execute(params![key, seq_i64])?;
            update_due_index(tx.conn(), key, base.due)?;
        }
    }
    Ok(())
}

fn update_due_index(conn: &Connection, key: &str, due: Option<i64>) -> rusqlite::Result<()> {
    match due {
        Some(ts) => {
            let mut stmt = conn.prepare_cached(
                "INSERT INTO due_index (key, due) VALUES (?1, ?2) \
                 ON CONFLICT(key) DO UPDATE SET due = excluded.due",
            )?;
            stmt.execute(params![key, ts])?;
        }
        None => {
            let mut stmt = conn.prepare_cached("DELETE FROM due_index WHERE key = ?1")?;
            stmt.execute(params![key])?;
        }
    }
    Ok(())
}

fn compute_due_from_db(conn: &Connection, key: &str) -> rusqlite::Result<Option<i64>> {
    let mut stmt = conn.prepare_cached(
        "SELECT body FROM entries \
             WHERE key = ?1 AND seq > COALESCE((SELECT seq FROM bases WHERE key = ?1), 0) \
             ORDER BY seq DESC",
    )?;
    let mut rows = stmt.query(params![key])?;
    while let Some(row) = rows.next()? {
        let body: Vec<u8> = row.get(0)?;
        let entry = Entry::decode(&body).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Blob, Box::new(e))
        })?;
        if let Payload::Turn { due, .. } = entry.payload {
            return Ok(due);
        }
    }
    let base_due: Option<Option<i64>> = conn
        .prepare_cached("SELECT due FROM bases WHERE key = ?1")?
        .query_row(params![key], |row| row.get(0))
        .optional()?;
    Ok(base_due.flatten())
}

#[cfg(test)]
pub(crate) mod test_gates {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    /// A closed gate holds background threads at a pause point until opened.
    #[derive(Debug, Default)]
    struct GateState {
        open: bool,
        permits: usize,
    }

    #[derive(Debug, Default)]
    pub(crate) struct Gate {
        state: Mutex<GateState>,
        cv: Condvar,
        waiting: AtomicUsize,
    }

    impl Gate {
        pub(crate) fn pass(&self) {
            let mut st = self.state.lock().unwrap();
            if !st.open && st.permits == 0 {
                self.waiting.fetch_add(1, Ordering::SeqCst);
                while !st.open && st.permits == 0 {
                    st = self.cv.wait(st).unwrap();
                }
                self.waiting.fetch_sub(1, Ordering::SeqCst);
            }
            if !st.open {
                st.permits -= 1;
            }
        }

        pub(crate) fn open(&self) {
            self.state.lock().unwrap().open = true;
            self.cv.notify_all();
        }

        /// Let exactly one held (or the next) thread through.
        pub(crate) fn release_one(&self) {
            self.state.lock().unwrap().permits += 1;
            self.cv.notify_all();
        }

        /// Wait until a background thread is held at the gate.
        pub(crate) fn wait_for_waiter(&self) {
            let deadline = Instant::now() + Duration::from_secs(30);
            while self.waiting.load(Ordering::SeqCst) == 0 {
                assert!(Instant::now() < deadline, "no thread reached the gate");
                std::thread::sleep(Duration::from_millis(1));
            }
        }

        pub(crate) fn is_waiting(&self) -> bool {
            self.waiting.load(Ordering::SeqCst) > 0
        }
    }

    #[derive(Clone, Debug, Default)]
    pub(crate) struct Gates {
        pub(crate) fold: Option<Arc<Gate>>,
        pub(crate) checkpoint: Option<Arc<Gate>>,
        /// Run the background checkpointer even on SQLite without the
        /// WAL-reset fix, to test its scheduling.
        pub(crate) force_background_checkpoints: bool,
    }
}

#[cfg(test)]
mod tests {
    use super::test_gates::{Gate, Gates};
    use super::*;
    use regional_log::{chain, PageDelta};

    fn entries(n: u64, tag: u8) -> Vec<Entry> {
        (1..=n)
            .map(|seq| Entry {
                seq,
                epoch: 1,
                payload: if seq == 1 {
                    Payload::EpochStart
                } else {
                    Payload::Turn {
                        due: Some(seq as i64),
                        delta: PageDelta {
                            page_size: 4096,
                            db_pages: 4,
                            pages: vec![((seq % 4 + 1) as u32, vec![tag ^ seq as u8; 4096])],
                        },
                    }
                },
            })
            .collect()
    }

    fn stored(es: &[Entry]) -> Vec<Stored> {
        let mut prev = Hash::GENESIS;
        es.iter()
            .map(|e| {
                let hash = chain(&prev, e);
                prev = hash;
                Stored {
                    entry: e.clone(),
                    hash,
                }
            })
            .collect()
    }

    fn req(prev: Option<&Stored>, es: &[Entry], commit: Seq) -> AppendRequest {
        AppendRequest {
            leader_epoch: 1,
            prev_seq: prev.map_or(0, |s| s.entry.seq),
            prev_hash: prev.map_or(Hash::GENESIS, |s| s.hash),
            entries: es.to_vec(),
            commit,
        }
    }

    #[test]
    fn a_held_fold_does_not_block_appends_to_other_keys() {
        let dir = tempfile::tempdir().unwrap();
        let gate = Arc::new(Gate::default());
        let cfg = SqliteConfig {
            compact_entries: 4,
            compact_bytes: 0,
            gates: Gates {
                fold: Some(Arc::clone(&gate)),
                ..Gates::default()
            },
            ..SqliteConfig::default()
        };
        let r = SqliteReplica::open_with(dir.path().join("r.sqlite"), cfg).unwrap();
        let a = entries(5, 1);
        let sa = stored(&a);
        assert_eq!(
            r.append("a", &req(None, &a, 5)).unwrap(),
            AppendReply::Ok { matched: 5 }
        );
        // The fold for `a` is held mid-flight; the writer keeps committing.
        gate.wait_for_waiter();
        let b = entries(40, 2);
        let sb = stored(&b);
        for i in 0..b.len() {
            let prev = i.checked_sub(1).map(|p| &sb[p]);
            assert_eq!(
                r.append("b", &req(prev, &b[i..=i], 0)).unwrap(),
                AppendReply::Ok {
                    matched: i as u64 + 1
                }
            );
        }
        assert!(gate.is_waiting());
        assert_eq!(r.stats().folds, 0);
        assert!(r.base("a").unwrap().is_none());
        assert_eq!(r.read("a", 1, 10).unwrap(), sa);

        gate.open();
        r.wait_for_compactions();
        assert_eq!(r.base("a").unwrap().unwrap().pos, sa[4].pos());
        assert_eq!(r.read("b", 1, 100).unwrap(), sb);
    }

    #[test]
    fn a_held_background_checkpoint_does_not_block_commits_below_the_hard_cap() {
        let dir = tempfile::tempdir().unwrap();
        let gate = Arc::new(Gate::default());
        let cfg = SqliteConfig {
            compact_entries: 0,
            compact_bytes: 0,
            checkpoint_frames: 64,
            gates: Gates {
                checkpoint: Some(Arc::clone(&gate)),
                force_background_checkpoints: true,
                ..Gates::default()
            },
            ..SqliteConfig::default()
        };
        let r = Arc::new(SqliteReplica::open_with(dir.path().join("r.sqlite"), cfg).unwrap());
        let es = Arc::new(entries(2000, 3));
        let ss = Arc::new(stored(&es));
        let append_one = |r: &SqliteReplica, i: usize| {
            let prev = i.checked_sub(1).map(|p| &ss[p]);
            assert_eq!(
                r.append("k", &req(prev, &es[i..=i], 0)).unwrap(),
                AppendReply::Ok {
                    matched: i as u64 + 1
                }
            );
        };
        // Fill the WAL past the threshold so the writer requests a checkpoint.
        let mut next = 0;
        while !gate.is_waiting() {
            assert!(next < 500, "checkpoint never requested");
            append_one(&r, next);
            next += 1;
        }
        // While the background checkpoint is held, commits continue and the
        // writer does not checkpoint inline below the hard cap.
        for _ in 0..50 {
            append_one(&r, next);
            next += 1;
        }
        assert!(gate.is_waiting());
        let st = r.stats();
        assert_eq!((st.checkpoints, st.bg_checkpoints), (0, 0), "{st:?}");

        // At the hard cap (16x the threshold) the writer waits for the held
        // checkpoint instead of letting the WAL grow further.
        let progress = Arc::new(AtomicU64::new(next as u64));
        let writer = {
            let (r, es, ss, progress) = (
                Arc::clone(&r),
                Arc::clone(&es),
                Arc::clone(&ss),
                Arc::clone(&progress),
            );
            thread::spawn(move || {
                for i in next..es.len() {
                    let prev = i.checked_sub(1).map(|p| &ss[p]);
                    r.append("k", &req(prev, &es[i..=i], 0)).unwrap();
                    progress.store(i as u64 + 1, Ordering::SeqCst);
                }
            })
        };
        let mut last = 0;
        loop {
            thread::sleep(Duration::from_millis(300));
            let now = progress.load(Ordering::SeqCst);
            assert!(now < es.len() as u64, "writer never hit the hard cap");
            if now == last {
                break;
            }
            last = now;
        }
        assert!(gate.is_waiting());
        assert_eq!(r.stats().checkpoints, 0);

        gate.open();
        writer.join().unwrap();
        let st = r.stats();
        assert!(st.bg_checkpoints > 0 && st.checkpoints > 0, "{st:?}");
        assert_eq!(r.read("k", 1, 10_000).unwrap(), *ss);
    }

    #[test]
    fn restore_full_sync_puts_the_connection_back_to_full() {
        let dir = tempfile::tempdir().unwrap();
        let conn = open_write_conn(&dir.path().join("r.sqlite"), 1000).unwrap();
        conn.pragma_update(None, "synchronous", "NORMAL").unwrap();
        restore_full_sync(&conn);
        let level: i64 = conn
            .pragma_query_value(None, "synchronous", |row| row.get(0))
            .unwrap();
        assert_eq!(level, 2);
    }

    #[test]
    fn stale_or_mismatched_compaction_results_are_discarded() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = SqliteConfig {
            compact_entries: 0,
            compact_bytes: 0,
            ..SqliteConfig::default()
        };
        let r = SqliteReplica::open_with(dir.path().join("r.sqlite"), cfg).unwrap();
        let es = entries(6, 4);
        let ss = stored(&es);
        r.append("k", &req(None, &es, 6)).unwrap();
        let send = |from: Option<LogPos>, target: LogPos, base: Option<Base>| {
            r.enqueue_blocking(WriteCmd::Compacted {
                id: 0,
                key: "k".into(),
                from,
                target,
                base,
            })
            .unwrap();
            r.wait_for_compactions();
        };

        let base4 = fold_base(None, &ss[..4]).unwrap();
        send(None, ss[3].pos(), Some(base4.clone()));
        assert_eq!(r.base("k").unwrap().unwrap(), base4);

        // Folded from a base that is no longer current.
        send(None, ss[2].pos(), Some(fold_base(None, &ss[..3]).unwrap()));
        // Not ahead of the current base.
        send(Some(ss[3].pos()), ss[3].pos(), Some(base4.clone()));
        // A prefix whose chain hash disagrees with the stored entry.
        let mut forged = ss[4].clone();
        forged.hash = Hash([9; 32]);
        send(
            Some(ss[3].pos()),
            forged.pos(),
            Some(fold_base(Some(&base4), &[forged]).unwrap()),
        );
        // A fold that does not end at the authorized position.
        send(
            Some(ss[3].pos()),
            ss[5].pos(),
            Some(fold_base(Some(&base4), &ss[4..5]).unwrap()),
        );
        // A failed fold.
        send(Some(ss[3].pos()), ss[4].pos(), None);

        let st = r.stats();
        assert_eq!((st.compactions, st.compactions_discarded), (1, 4), "{st:?}");
        assert_eq!(r.base("k").unwrap().unwrap(), base4);
        assert_eq!(r.read("k", 5, 10).unwrap(), ss[4..].to_vec());
        assert_eq!(
            r.read("k", 4, 10),
            Err(ReplicaError::Invalid("compacted".into()))
        );
    }

    #[test]
    fn a_threshold_crossing_during_a_fold_is_compacted_when_it_lands() {
        let dir = tempfile::tempdir().unwrap();
        let gate = Arc::new(Gate::default());
        let cfg = SqliteConfig {
            compact_entries: 4,
            compact_bytes: 0,
            gates: Gates {
                fold: Some(Arc::clone(&gate)),
                ..Gates::default()
            },
            ..SqliteConfig::default()
        };
        let r = SqliteReplica::open_with(dir.path().join("r.sqlite"), cfg).unwrap();
        let es = entries(10, 5);
        let ss = stored(&es);
        r.append("k", &req(None, &es[..5], 5)).unwrap();
        gate.wait_for_waiter();
        // Commits 6..=10 while the fold through 5 is held: no second job yet.
        r.append("k", &req(Some(&ss[4]), &es[5..], 10)).unwrap();
        gate.open();
        // The first wait covers the held job; its result schedules the next
        // fold, which the second wait covers.
        r.wait_for_compactions();
        r.wait_for_compactions();
        assert_eq!(r.base("k").unwrap().unwrap().pos, ss[9].pos());
        assert_eq!(r.stats().compactions, 2);
    }

    #[test]
    fn install_leaves_covered_entries_to_gc_and_drops_replaced_ones() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("r.sqlite");
        let cfg = SqliteConfig {
            compact_entries: 0,
            compact_bytes: 0,
            gc_chunk: 0,
            ..SqliteConfig::default()
        };
        let r = SqliteReplica::open_with(&db, cfg).unwrap();
        let es = entries(6, 6);
        let ss = stored(&es);
        r.append("k", &req(None, &es, 0)).unwrap();
        let rows = |max: i64| -> i64 {
            Connection::open(&db)
                .unwrap()
                .query_row(
                    "SELECT count(*) FROM entries WHERE key = 'k' AND seq <= ?1",
                    [max],
                    |row| row.get(0),
                )
                .unwrap()
        };

        // AdvanceBase: no synchronous delete; covered entries are invisible.
        let base4 = fold_base(None, &ss[..4]).unwrap();
        let install = |base: Base| InstallRequest {
            leader_epoch: 1,
            base,
        };
        r.install("k", &install(base4.clone())).unwrap();
        assert_eq!(rows(4), 4);
        assert_eq!(r.read("k", 5, 10).unwrap(), ss[4..].to_vec());
        assert_eq!(
            r.read("k", 4, 10),
            Err(ReplicaError::Invalid("compacted".into()))
        );

        // ReplaceAll with a divergent base at seq 5: entries above it go now,
        // the rest stays invisible.
        let other = stored(&entries(5, 99));
        let replaced = fold_base(None, &other).unwrap();
        r.install("k", &install(replaced.clone())).unwrap();
        assert_eq!(rows(i64::MAX), 5);
        assert_eq!(r.read("k", 6, 10).unwrap(), Vec::new());
        assert_eq!(
            r.hints(&["k".to_string()]).unwrap()[0]
                .as_ref()
                .map(|h| h.last),
            Some(replaced.pos)
        );
        assert_eq!(
            r.seal("k", 1).unwrap(),
            SealReply::Sealed {
                promised: 1,
                last: Some(replaced.pos),
                base: Some(replaced.pos),
            }
        );
    }

    #[test]
    fn wait_for_compactions_is_not_starved_by_later_jobs() {
        let dir = tempfile::tempdir().unwrap();
        let gate = Arc::new(Gate::default());
        let cfg = SqliteConfig {
            compact_entries: 4,
            compact_bytes: 0,
            gates: Gates {
                fold: Some(Arc::clone(&gate)),
                ..Gates::default()
            },
            ..SqliteConfig::default()
        };
        let r = Arc::new(SqliteReplica::open_with(dir.path().join("r.sqlite"), cfg).unwrap());
        let a = entries(5, 1);
        r.append("a", &req(None, &a, 5)).unwrap();
        gate.wait_for_waiter();
        // A waiter for job 1 only.
        let (done_tx, done_rx) = mpsc::channel();
        let waiter = {
            let r = Arc::clone(&r);
            thread::spawn(move || {
                r.wait_for_compactions();
                done_tx.send(()).unwrap();
            })
        };
        // Give the waiter time to register before job 2 exists.
        thread::sleep(Duration::from_millis(50));
        let b = entries(5, 2);
        r.append("b", &req(None, &b, 5)).unwrap();
        // Job 1 finishes; job 2 stays held, so jobs remain outstanding.
        gate.release_one();
        done_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("waiter released once its jobs resolved");
        waiter.join().unwrap();
        assert!(r.base("a").unwrap().is_some());
        assert!(r.base("b").unwrap().is_none());
        gate.open();
        r.wait_for_compactions();
        assert!(r.base("b").unwrap().is_some());
    }

    #[test]
    fn savepoint_failures_that_end_the_transaction_are_fatal() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE t (x); BEGIN;").unwrap();
        // A failure inside the savepoint is rolled back; the transaction lives.
        let r: Result<(), _> = with_savepoint(&conn, "s", || {
            conn.execute_batch("INSERT INTO t VALUES (1)")?;
            conn.execute_batch("SELECT * FROM missing_table")
        });
        assert!(matches!(r, Err(SavepointError::RolledBack)));
        assert!(!conn.is_autocommit());
        let n: i64 = conn
            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(n, 0);

        // SQLite ending the outer transaction (as on SQLITE_FULL) is fatal,
        // whether or not the closure reports an error.
        let r: Result<(), _> = with_savepoint(&conn, "s", || {
            conn.execute_batch("ROLLBACK")?;
            Err(rusqlite::Error::InvalidQuery)
        });
        assert!(matches!(r, Err(SavepointError::Fatal(_))));
        conn.execute_batch("BEGIN").unwrap();
        let r = with_savepoint(&conn, "s", || conn.execute_batch("ROLLBACK"));
        assert!(matches!(r, Err(SavepointError::Fatal(_))));
        // Outside a transaction nothing runs.
        let r = with_savepoint(&conn, "s", || Ok(()));
        assert!(matches!(r, Err(SavepointError::Fatal(_))));
    }

    #[test]
    fn wal_reset_fix_versions() {
        assert!(!sqlite_has_wal_reset_fix(3_046_000));
        assert!(!sqlite_has_wal_reset_fix(3_051_002));
        assert!(sqlite_has_wal_reset_fix(3_051_003));
        assert!(sqlite_has_wal_reset_fix(3_052_000));
        assert!(sqlite_has_wal_reset_fix(3_050_007));
        assert!(!sqlite_has_wal_reset_fix(3_050_006));
        assert!(sqlite_has_wal_reset_fix(3_044_006));
        assert!(!sqlite_has_wal_reset_fix(3_045_000));
    }

    /// The bundled SQLite has the WAL-reset fix, so the default config runs
    /// background checkpoints. Guards against a dependency change silently
    /// falling back to writer-only checkpoints.
    #[test]
    fn bundled_sqlite_enables_background_checkpoints() {
        assert!(
            rusqlite::version_number() >= 3_051_003,
            "bundled SQLite {} lacks the WAL-reset fix",
            rusqlite::version()
        );
        let dir = tempfile::tempdir().unwrap();
        let r = SqliteReplica::open(dir.path().join("r.sqlite")).unwrap();
        assert!(r.background_checkpoints());
    }
}
