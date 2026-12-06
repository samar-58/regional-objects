//! Durable SQLite-backed [`Replica`] with single-writer group commit, atomic
//! log compaction into durable bases, and separate read connections.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use regional_log::{
    fold_base, plan_append, plan_install, plan_seal, stored_delta_bytes, AppendReply,
    AppendRequest, Base, Entry, Epoch, Hash, InstallAction, InstallPlan, InstallReply,
    InstallRequest, KeyHint, KeyMeta, LogPos, Payload, Replica, ReplicaError, SealReply, Seq,
    Stored, DEFAULT_COMPACT_BYTES, DEFAULT_COMPACT_ENTRIES,
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use tokio::sync::oneshot;

const DEFAULT_MAX_BATCH: usize = 256;
const DEFAULT_BATCH_WINDOW: Duration = Duration::from_millis(1);
const DEFAULT_IDLE_LINGER: Duration = Duration::from_micros(250);
const DEFAULT_MAX_READ_CONNS: usize = 16;
const DEFAULT_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const WRITER_QUEUE_CAP: usize = 4096;
/// How often the background checkpointer runs a PASSIVE checkpoint.
const CHECKPOINT_INTERVAL: Duration = Duration::from_millis(100);
/// WAL file size the writer truncates back to when it restarts the WAL.
const JOURNAL_SIZE_LIMIT: i64 = 16 * 1024 * 1024;
/// If the WAL file still grows past this (the checkpointer cannot keep up, or
/// a reader pins old frames), the writer checkpoints itself after a commit.
const WAL_HARD_CAP: u64 = 64 * 1024 * 1024;
/// Batches between the writer's WAL size checks.
const WAL_CHECK_BATCHES: u64 = 64;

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
    /// SQLite busy timeout applied to writer and reader connections.
    pub busy_timeout: Duration,
    /// Compactable tail entry count that triggers folding into a durable base.
    /// `0` disables the entry-count trigger.
    pub compact_entries: u64,
    /// Compactable tail delta bytes that trigger folding into a durable base.
    /// `0` disables the byte-size trigger.
    pub compact_bytes: usize,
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
}

impl WriteCmd {
    fn fail_unavailable(self, msg: String) {
        match self {
            WriteCmd::Seal { reply, .. } => reply.send(Err(ReplicaError::Unavailable(msg))),
            WriteCmd::Append { reply, .. } => reply.send(Err(ReplicaError::Unavailable(msg))),
            WriteCmd::Install { reply, .. } => reply.send(Err(ReplicaError::Unavailable(msg))),
        }
    }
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
    busy_timeout_ms: u64,
    max_idle: usize,
    idle: Mutex<Vec<Connection>>,
}

impl ReadPool {
    fn new(path: PathBuf, busy_timeout: Duration, max_idle: usize) -> Self {
        Self {
            path,
            busy_timeout_ms: busy_timeout.as_millis().min(u128::from(u32::MAX)) as u64,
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
/// (one fsync per batch). Compaction runs inside the same transaction as the
/// append that crossed the threshold. Read requests (`read`, `base`, `due`,
/// `hints`) use a separate pool of query-only connections and never block the
/// writer.
pub struct SqliteReplica {
    tx: Option<mpsc::SyncSender<WriteCmd>>,
    writer: Option<JoinHandle<()>>,
    readers: ReadPool,
    checkpointer: Option<Checkpointer>,
}

/// Background WAL checkpoints, so a checkpoint never runs inside the
/// writer's group commit. The writer connection disables automatic
/// checkpoints. This thread runs PASSIVE checkpoints on its own connection,
/// which copy committed frames into the database without blocking the
/// writer. SQLite restarts the WAL from the beginning on the next write once
/// every frame is copied, and `journal_size_limit` shrinks the file then.
struct Checkpointer {
    stop: Arc<(Mutex<bool>, std::sync::Condvar)>,
    handle: Option<JoinHandle<()>>,
    runs: Arc<AtomicU64>,
}

impl Checkpointer {
    fn start(path: PathBuf, busy_ms: u64, runs: Arc<AtomicU64>) -> std::io::Result<Self> {
        let stop = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let signal = Arc::clone(&stop);
        let counter = Arc::clone(&runs);
        let handle = thread::Builder::new()
            .name("replica-checkpoint".into())
            .spawn(move || {
                let Ok(conn) = Connection::open_with_flags(
                    &path,
                    OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
                ) else {
                    return;
                };
                let _ = conn.pragma_update(None, "busy_timeout", busy_ms);
                let (lock, cvar) = &*signal;
                let mut stopped = lock.lock().unwrap_or_else(|e| e.into_inner());
                while !*stopped {
                    let (guard, _) = cvar
                        .wait_timeout(stopped, CHECKPOINT_INTERVAL)
                        .unwrap_or_else(|e| e.into_inner());
                    stopped = guard;
                    if *stopped {
                        break;
                    }
                    if passive_checkpoint(&conn).is_ok() {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                }
            })?;
        Ok(Self {
            stop,
            handle: Some(handle),
            runs,
        })
    }
}

impl Drop for Checkpointer {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.stop;
        *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
        cvar.notify_all();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// `PRAGMA wal_checkpoint(PASSIVE)`: never waits for the writer or readers.
fn passive_checkpoint(conn: &Connection) -> rusqlite::Result<()> {
    conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))
}

impl SqliteReplica {
    /// Open or create a durable replica at `path` with default settings.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, rusqlite::Error> {
        Self::open_with(path, SqliteConfig::default())
    }

    /// Open or create a durable replica at `path` with custom [`SqliteConfig`].
    pub fn open_with(path: impl AsRef<Path>, cfg: SqliteConfig) -> Result<Self, rusqlite::Error> {
        let path = path.as_ref().to_path_buf();
        let busy_ms = cfg.busy_timeout.as_millis().min(u128::from(u32::MAX)) as u64;
        let conn = open_write_conn(&path, busy_ms)?;
        init_schema(&conn)?;

        let (tx, rx) = mpsc::sync_channel(WRITER_QUEUE_CAP);
        let wal_path = PathBuf::from(format!("{}-wal", path.display()));
        let checkpointer = Checkpointer::start(path.clone(), busy_ms, Arc::new(AtomicU64::new(0)))
            .map_err(|e| {
                rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(format!(
                    "spawn checkpoint thread: {e}"
                ))))
            })?;
        let readers = ReadPool::new(path, cfg.busy_timeout, cfg.max_read_conns);
        let writer = thread::Builder::new()
            .name("replica-writer".into())
            .spawn(move || writer_loop(conn, rx, cfg, wal_path))
            .map_err(|e| {
                rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(format!(
                    "spawn writer thread: {e}"
                ))))
            })?;

        Ok(Self {
            tx: Some(tx),
            writer: Some(writer),
            readers,
            checkpointer: Some(checkpointer),
        })
    }

    /// Background checkpoints completed so far.
    pub fn checkpoints(&self) -> u64 {
        self.checkpointer
            .as_ref()
            .map_or(0, |c| c.runs.load(Ordering::Relaxed))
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
        self.tx.take();
        if let Some(handle) = self.writer.take() {
            let _ = handle.join();
        }
        self.checkpointer.take();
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
                     WHERE key = ?1 ORDER BY seq DESC LIMIT 1",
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

fn open_write_conn(path: &Path, busy_ms: u64) -> Result<Connection, rusqlite::Error> {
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
    // Checkpoints run on the background checkpointer, not inside commits.
    conn.pragma_update(None, "wal_autocheckpoint", 0)?;
    conn.pragma_update(None, "journal_size_limit", JOURNAL_SIZE_LIMIT)?;
    Ok(conn)
}

fn open_read_conn(path: &Path, busy_ms: u64) -> Result<Connection, rusqlite::Error> {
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
const FORMAT_VERSION: i64 = 3;

fn init_schema(conn: &Connection) -> Result<(), rusqlite::Error> {
    let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let has_tables: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' \
         AND name IN ('entries', 'bases', 'promises'))",
        [],
        |r| r.get(0),
    )?;
    if has_tables && version != FORMAT_VERSION {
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
}

struct WriterState {
    conn: Connection,
    metas: HashMap<String, KeyCache>,
}

fn writer_loop(conn: Connection, rx: mpsc::Receiver<WriteCmd>, cfg: SqliteConfig, wal: PathBuf) {
    let mut state = WriterState {
        conn,
        metas: HashMap::new(),
    };
    let mut batch = Vec::with_capacity(cfg.max_batch.max(1));
    let mut batches = 0u64;
    while collect_batch(&rx, &cfg, &mut batch) {
        process_batch(&mut state, &cfg, &mut batch);
        batches += 1;
        // Last resort only: if the WAL keeps growing, checkpoint here.
        if batches.is_multiple_of(WAL_CHECK_BATCHES)
            && std::fs::metadata(&wal).is_ok_and(|m| m.len() > WAL_HARD_CAP)
        {
            let _ = passive_checkpoint(&state.conn);
        }
    }
}

fn collect_batch(
    rx: &mpsc::Receiver<WriteCmd>,
    cfg: &SqliteConfig,
    batch: &mut Vec<WriteCmd>,
) -> bool {
    batch.clear();
    let first = match rx.recv() {
        Ok(cmd) => cmd,
        Err(_) => return false,
    };
    batch.push(first);
    let max_batch = cfg.max_batch.max(1);
    if batch.len() >= max_batch {
        return true;
    }

    while batch.len() < max_batch {
        match rx.try_recv() {
            Ok(cmd) => batch.push(cmd),
            Err(mpsc::TryRecvError::Empty) => break,
            Err(mpsc::TryRecvError::Disconnected) => return true,
        }
    }
    if batch.len() >= max_batch || cfg.batch_window.is_zero() {
        return true;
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
                        Err(mpsc::TryRecvError::Disconnected) => return true,
                    }
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => break,
            Err(mpsc::RecvTimeoutError::Disconnected) => return true,
        }
    }
    true
}

fn process_batch(state: &mut WriterState, cfg: &SqliteConfig, batch: &mut Vec<WriteCmd>) {
    let mut touched_keys: HashSet<String> = HashSet::new();
    let mut replies: Vec<PendingReply> = Vec::with_capacity(batch.len());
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
                    }
                    for stored in &plan.append {
                        cache.meta.tail.push(stored.pos());
                        cache.entry_bytes.push(stored_delta_bytes(stored));
                    }
                }

                // Atomic local compaction inside the same transaction if the
                // compactable prefix crossed either threshold.
                let compact_target = {
                    let cache = state.metas.get(&key).unwrap();
                    let base_seq = cache.meta.base_seq();
                    if plan.compactable > base_seq {
                        let count =
                            ((plan.compactable - base_seq) as usize).min(cache.meta.tail.len());
                        let delta_bytes: usize = cache.entry_bytes[..count].iter().sum();
                        let hit_entries =
                            cfg.compact_entries > 0 && (count as u64) >= cfg.compact_entries;
                        let hit_bytes = cfg.compact_bytes > 0 && delta_bytes >= cfg.compact_bytes;
                        if (hit_entries || hit_bytes) && count > 0 {
                            Some((base_seq + count as u64, count))
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                };
                if let Some((up_to_seq, count)) = compact_target {
                    touched_keys.insert(key.clone());
                    match compact_key_in_tx(&mut tx, &key, up_to_seq) {
                        Ok(new_base_pos) => {
                            let cache = state.metas.get_mut(&key).unwrap();
                            cache.meta.base = Some(new_base_pos);
                            cache.meta.tail.drain(..count);
                            cache.entry_bytes.drain(..count);
                        }
                        Err(e) => {
                            let msg = format!("sqlite compact write: {e}");
                            reply.send(Err(ReplicaError::Unavailable(msg.clone())));
                            abort_err = Some(msg);
                            break;
                        }
                    }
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
                    match plan.action {
                        InstallAction::Noop => {}
                        InstallAction::AdvanceBase => {
                            let drop_count = (req.base.pos.seq - cache.meta.base_seq()) as usize;
                            cache.meta.tail.drain(..drop_count);
                            cache.entry_bytes.drain(..drop_count);
                            cache.meta.base = Some(req.base.pos);
                        }
                        InstallAction::ReplaceAll => {
                            cache.meta.tail.clear();
                            cache.entry_bytes.clear();
                            cache.meta.base = Some(req.base.pos);
                        }
                    }
                }
                replies.push(PendingReply::Install {
                    tx: reply,
                    res: Ok(plan.reply),
                });
            }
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
        for remaining in iter {
            remaining.fail_unavailable(msg.clone());
        }
        return;
    }

    if let Err(e) = tx.commit() {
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
    base.verify()
        .map_err(|e| format!("corrupt base on disk: {e}"))?;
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
            "SELECT seq, epoch, hash, length(body) FROM entries WHERE key = ?1 ORDER BY seq ASC",
        )
        .map_err(|e| format!("sqlite load entries prepare: {e}"))?;
    let mut rows = stmt
        .query(params![key])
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

fn compact_key_in_tx(tx: &mut LazyTx<'_>, key: &str, up_to_seq: Seq) -> Result<LogPos, String> {
    tx.ensure_begun().map_err(|e| format!("begin tx: {e}"))?;
    let current_base = read_base_from_conn(tx.conn(), key)?;
    let up_to_i64 = i64::try_from(up_to_seq).map_err(|_| "compact seq exceeds i64".to_owned())?;

    let mut entries = Vec::new();
    {
        let mut stmt = tx
            .conn()
            .prepare_cached(
                "SELECT hash, body FROM entries \
                 WHERE key = ?1 AND seq <= ?2 ORDER BY seq ASC",
            )
            .map_err(|e| format!("prepare compact entries: {e}"))?;
        let mut rows = stmt
            .query(params![key, up_to_i64])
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

    let new_base =
        fold_base(current_base.as_ref(), &entries).map_err(|e| format!("fold base: {e}"))?;
    upsert_base(tx.conn(), key, &new_base).map_err(|e| format!("upsert base: {e}"))?;
    tx.conn()
        .prepare_cached("DELETE FROM entries WHERE key = ?1 AND seq <= ?2")
        .map_err(|e| format!("prepare delete compacted: {e}"))?
        .execute(params![key, up_to_i64])
        .map_err(|e| format!("delete compacted entries: {e}"))?;
    Ok(new_base.pos)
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
        InstallAction::AdvanceBase => {
            upsert_base(tx.conn(), key, base)?;
            let seq_i64 = i64::try_from(base.pos.seq)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            let mut stmt = tx
                .conn()
                .prepare_cached("DELETE FROM entries WHERE key = ?1 AND seq <= ?2")?;
            stmt.execute(params![key, seq_i64])?;
            let recomputed = compute_due_from_db(tx.conn(), key)?;
            update_due_index(tx.conn(), key, recomputed)?;
        }
        InstallAction::ReplaceAll => {
            upsert_base(tx.conn(), key, base)?;
            let mut stmt = tx
                .conn()
                .prepare_cached("DELETE FROM entries WHERE key = ?1")?;
            stmt.execute(params![key])?;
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
    let mut stmt =
        conn.prepare_cached("SELECT body FROM entries WHERE key = ?1 ORDER BY seq DESC")?;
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
