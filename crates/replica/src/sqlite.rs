//! Durable SQLite-backed [`Replica`] with single-writer group commit and
//! separate read connections.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use regional_log::{
    plan_append, plan_seal, AppendReply, AppendRequest, Entry, Epoch, Hash, KeyHint, KeyMeta,
    LogPos, Payload, Replica, ReplicaError, SealReply, Seq, Stored,
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use tokio::sync::oneshot;

const DEFAULT_MAX_BATCH: usize = 256;
const DEFAULT_BATCH_WINDOW: Duration = Duration::from_millis(1);
const DEFAULT_IDLE_LINGER: Duration = Duration::from_micros(250);
const DEFAULT_MAX_READ_CONNS: usize = 16;
const DEFAULT_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const WRITER_QUEUE_CAP: usize = 4096;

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
}

impl Default for SqliteConfig {
    fn default() -> Self {
        Self {
            max_batch: DEFAULT_MAX_BATCH,
            batch_window: DEFAULT_BATCH_WINDOW,
            idle_linger: DEFAULT_IDLE_LINGER,
            max_read_conns: DEFAULT_MAX_READ_CONNS,
            busy_timeout: DEFAULT_BUSY_TIMEOUT,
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
}

impl WriteCmd {
    fn fail_unavailable(self, msg: String) {
        match self {
            WriteCmd::Seal { reply, .. } => reply.send(Err(ReplicaError::Unavailable(msg))),
            WriteCmd::Append { reply, .. } => reply.send(Err(ReplicaError::Unavailable(msg))),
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
}

impl PendingReply {
    fn send(self) {
        match self {
            PendingReply::Seal { tx, res } => tx.send(res),
            PendingReply::Append { tx, res } => tx.send(res),
        }
    }

    fn send_unavailable(self, msg: String) {
        match self {
            PendingReply::Seal { tx, .. } => tx.send(Err(ReplicaError::Unavailable(msg))),
            PendingReply::Append { tx, .. } => tx.send(Err(ReplicaError::Unavailable(msg))),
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
/// All mutating requests (`seal`, `append`) flow through a dedicated writer
/// thread that group-commits batches in a single transaction (one fsync per
/// batch). Read requests (`read`, `due`, `hints`) use a separate pool of
/// query-only connections and never block the writer.
pub struct SqliteReplica {
    tx: Option<mpsc::SyncSender<WriteCmd>>,
    writer: Option<JoinHandle<()>>,
    readers: ReadPool,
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
        let readers = ReadPool::new(path, cfg.busy_timeout, cfg.max_read_conns);
        let writer = thread::Builder::new()
            .name("replica-writer".into())
            .spawn(move || writer_loop(conn, rx, cfg))
            .map_err(|e| {
                rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(format!(
                    "spawn writer thread: {e}"
                ))))
            })?;

        Ok(Self {
            tx: Some(tx),
            writer: Some(writer),
            readers,
        })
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

    fn read(&self, key: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
        if from == 0 {
            return Err(ReplicaError::Invalid("read starts at seq 1".into()));
        }
        if max == 0 {
            return Ok(Vec::new());
        }
        let Ok(from_i64) = i64::try_from(from) else {
            return Ok(Vec::new());
        };
        let limit_i64 = i64::try_from(max).unwrap_or(i64::MAX);

        let guard = self.readers.checkout()?;
        let mut stmt = guard
            .conn()
            .prepare_cached(
                "SELECT seq, hash, body FROM entries \
                 WHERE key = ?1 AND seq >= ?2 \
                 ORDER BY seq ASC LIMIT ?3",
            )
            .map_err(|e| ReplicaError::Unavailable(format!("sqlite read prepare: {e}")))?;

        let mut rows = stmt
            .query(params![key, from_i64, limit_i64])
            .map_err(|e| ReplicaError::Unavailable(format!("sqlite read query: {e}")))?;

        let mut out = Vec::new();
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
            let entry = Entry::decode(&body)
                .map_err(|e| ReplicaError::Unavailable(format!("corrupt entry on disk: {e}")))?;
            out.push(Stored {
                entry,
                hash: Hash(hash_arr),
            });
            expected_seq += 1;
        }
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
            let mut stmt = tx
                .prepare_cached(
                    "SELECT e.seq, e.epoch, e.hash, \
                            (SELECT d.due FROM due_index d WHERE d.key = e.key) \
                     FROM entries e \
                     WHERE e.key = ?1 \
                     ORDER BY e.seq DESC LIMIT 1",
                )
                .map_err(|e| ReplicaError::Unavailable(format!("sqlite hints prepare: {e}")))?;

            for key in keys {
                let row = stmt
                    .query_row(params![key], |row| {
                        let seq_i64: i64 = row.get(0)?;
                        let epoch_i64: i64 = row.get(1)?;
                        let hash_blob: Vec<u8> = row.get(2)?;
                        let due: Option<i64> = row.get(3)?;
                        Ok((seq_i64, epoch_i64, hash_blob, due))
                    })
                    .optional()
                    .map_err(|e| ReplicaError::Unavailable(format!("sqlite hints query: {e}")))?;

                let hint = match row {
                    None => None,
                    Some((seq_i64, epoch_i64, hash_blob, due)) => {
                        let Ok(seq) = u64::try_from(seq_i64) else {
                            return Err(ReplicaError::Unavailable("corrupt negative seq".into()));
                        };
                        let hash_arr: [u8; 32] = hash_blob.try_into().map_err(|_| {
                            ReplicaError::Unavailable("corrupt hash length on disk".into())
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

/// On-disk format. Version 2 stores entries in a rowid table so the
/// `(key, seq)` index holds small keys; version 1 kept page images inside a
/// `WITHOUT ROWID` B-tree, which made every insert's seek read overflow pages.
const FORMAT_VERSION: i64 = 2;

fn init_schema(conn: &Connection) -> Result<(), rusqlite::Error> {
    let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let has_entries: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'entries')",
        [],
        |r| r.get(0),
    )?;
    if has_entries && version != FORMAT_VERSION {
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

struct WriterState {
    conn: Connection,
    metas: HashMap<String, KeyMeta>,
}

fn writer_loop(conn: Connection, rx: mpsc::Receiver<WriteCmd>, cfg: SqliteConfig) {
    let mut state = WriterState {
        conn,
        metas: HashMap::new(),
    };
    let mut batch = Vec::with_capacity(cfg.max_batch.max(1));
    while collect_batch(&rx, &cfg, &mut batch) {
        process_batch(&mut state, &mut batch);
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

fn process_batch(state: &mut WriterState, batch: &mut Vec<WriteCmd>) {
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
                        Ok(meta) => {
                            state.metas.insert(key.clone(), meta);
                        }
                        Err(e) => {
                            reply.send(Err(ReplicaError::Unavailable(e.clone())));
                            abort_err = Some(e);
                            break;
                        }
                    }
                }
                let plan = match plan_seal(state.metas.get(&key).unwrap(), epoch) {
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
                    state.metas.get_mut(&key).unwrap().promised = new_promised;
                }
                replies.push(PendingReply::Seal {
                    tx: reply,
                    res: Ok(plan.reply),
                });
            }
            WriteCmd::Append { key, req, reply } => {
                if !state.metas.contains_key(&key) {
                    match load_key_meta(tx.conn(), &key) {
                        Ok(meta) => {
                            state.metas.insert(key.clone(), meta);
                        }
                        Err(e) => {
                            reply.send(Err(ReplicaError::Unavailable(e.clone())));
                            abort_err = Some(e);
                            break;
                        }
                    }
                }
                let plan = match plan_append(state.metas.get(&key).unwrap(), &req) {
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
                    let meta = state.metas.get_mut(&key).unwrap();
                    if let Some(new_promised) = plan.promised {
                        meta.promised = new_promised;
                    }
                    if let Some(from) = plan.truncate_from {
                        meta.tail.truncate((from - 1) as usize);
                    }
                    for stored in &plan.append {
                        meta.tail.push(stored.pos());
                    }
                }
                replies.push(PendingReply::Append {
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

fn load_key_meta(conn: &Connection, key: &str) -> Result<KeyMeta, String> {
    let promised: Epoch = conn
        .prepare_cached("SELECT epoch FROM promises WHERE key = ?1")
        .map_err(|e| format!("sqlite load promise prepare: {e}"))?
        .query_row(params![key], |row| row.get::<_, i64>(0))
        .optional()
        .map_err(|e| format!("sqlite load promise: {e}"))?
        .map_or(0, |e| e as u64);

    let mut stmt = conn
        .prepare_cached("SELECT seq, epoch, hash FROM entries WHERE key = ?1 ORDER BY seq ASC")
        .map_err(|e| format!("sqlite load entries prepare: {e}"))?;
    let mut rows = stmt
        .query(params![key])
        .map_err(|e| format!("sqlite load entries query: {e}"))?;
    let mut tail = Vec::new();
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("sqlite load entries step: {e}"))?
    {
        let seq_i64: i64 = row
            .get(0)
            .map_err(|e| format!("sqlite load entries seq: {e}"))?;
        let seq = u64::try_from(seq_i64).map_err(|_| "corrupt negative seq on disk".to_owned())?;
        if seq != tail.len() as u64 + 1 {
            return Err(format!(
                "corrupt gap in entries for key {key}: expected {}, found {seq}",
                tail.len() as u64 + 1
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
        tail.push(LogPos {
            seq,
            epoch: epoch_i64 as u64,
            hash: Hash(hash),
        });
    }
    Ok(KeyMeta { promised, tail })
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
    Ok(None)
}
