#![allow(dead_code)]
use std::path::Path;
use std::sync::{Arc, Mutex};

use regional_runtime::{
    alarms, Backend, BackendError, BackendResult, Config, Handler, Head, Registry, Runtime,
    SqliteAuthority,
};
use rusqlite::Transaction;
use serde_json::{json, Value};

/// Small custom object type used to exercise the generic SDK.
/// Commands: {"add":n} {"blob":bytes} {"fail":msg} {"panic":true} {"pending":bool} {"alarm":t}
pub struct Counter;

fn n(tx: &Transaction<'_>) -> i64 {
    tx.query_row("SELECT n FROM counter WHERE id = 1", [], |r| r.get(0))
        .unwrap_or(0)
}

impl Handler for Counter {
    fn apply(&self, tx: &Transaction<'_>, cmd: &Value) -> Result<Value, String> {
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, pending INTEGER NOT NULL);
             INSERT OR IGNORE INTO counter VALUES (1, 0, 0);",
        )
        .map_err(|e| e.to_string())?;
        if let Some(k) = cmd.get("add").and_then(Value::as_i64) {
            tx.execute("UPDATE counter SET n = n + ?1", [k])
                .map_err(|e| e.to_string())?;
        }
        if let Some(p) = cmd.get("pending").and_then(Value::as_bool) {
            tx.execute("UPDATE counter SET pending = ?1", [p])
                .map_err(|e| e.to_string())?;
        }
        if let Some(t) = cmd.get("alarm").and_then(Value::as_i64) {
            let delivery = cmd
                .get("on_alarm")
                .cloned()
                .unwrap_or_else(|| json!({"add": 100}));
            alarms::schedule(tx, "bump", t, &delivery)?;
        }
        if let Some(b) = cmd.get("blob").and_then(Value::as_u64) {
            tx.execute_batch("CREATE TABLE IF NOT EXISTS blobs (b BLOB)")
                .map_err(|e| e.to_string())?;
            tx.execute("INSERT INTO blobs VALUES (zeroblob(?1))", [b as i64])
                .map_err(|e| e.to_string())?;
        }
        if let Some(t) = cmd.get("poison_alarm").and_then(Value::as_i64) {
            alarms::schedule(tx, "poison", t, &json!({"panic": true}))?;
        }
        if cmd.get("panic").is_some() {
            panic!("boom");
        }
        if let Some(m) = cmd.get("fail").and_then(Value::as_str) {
            return Err(m.to_owned());
        }
        Ok(json!({"n": n(tx)}))
    }
    fn inspect(&self, tx: &Transaction<'_>) -> Result<Value, String> {
        Ok(json!({"n": n(tx)}))
    }
    fn pending(&self, tx: &Transaction<'_>) -> Result<Option<Value>, String> {
        let p: bool = tx
            .query_row("SELECT pending FROM counter", [], |r| r.get(0))
            .unwrap_or(false);
        Ok(p.then(|| json!({"why": "test"})))
    }
}

pub fn config() -> Config {
    let mut registry = Registry::builtin();
    #[cfg(not(feature = "approval"))]
    registry
        .register("approval", regional_approval::Approval)
        .unwrap();
    registry.register("counter", Counter).unwrap();
    Config {
        registry,
        limits: Default::default(),
    }
}

/// A worker on the SQLite authority at `path`. With the `replicated-log`
/// feature and `RO_TEST_BACKEND=log`, the worker commits through
/// `LogBackend` instead: epochs from that authority, turns on three
/// in-memory replicas shared by every worker of `path` in this process.
pub fn worker(path: &Path) -> Runtime {
    worker_with(path, config()).unwrap()
}

/// `Runtime::open_worker` with `cfg`, honoring `RO_TEST_BACKEND=log`.
pub fn worker_with(path: &Path, cfg: Config) -> regional_runtime::Result<Runtime> {
    #[cfg(feature = "replicated-log")]
    if std::env::var("RO_TEST_BACKEND").as_deref() == Ok("log") {
        return Ok(log_worker_with(path, cfg));
    }
    Runtime::open_worker(path, cfg)
}

#[cfg(feature = "replicated-log")]
pub fn log_cluster(path: &Path) -> Vec<Arc<regional_log::MemReplica>> {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::OnceLock;
    static CLUSTERS: OnceLock<Mutex<HashMap<PathBuf, Vec<Arc<regional_log::MemReplica>>>>> =
        OnceLock::new();
    let mut map = CLUSTERS.get_or_init(Default::default).lock().unwrap();
    map.entry(path.to_path_buf())
        .or_insert_with(|| {
            (0..3)
                .map(|_| Arc::new(regional_log::MemReplica::new()))
                .collect()
        })
        .clone()
}

#[cfg(feature = "replicated-log")]
pub fn log_worker(path: &Path) -> Runtime {
    log_worker_with(path, config())
}

#[cfg(feature = "replicated-log")]
pub fn log_worker_with(path: &Path, cfg: Config) -> Runtime {
    let replicas = log_cluster(path)
        .into_iter()
        .map(|r| r as Arc<dyn regional_log::Replica>)
        .collect();
    let epochs = Arc::new(SqliteAuthority::open(path, 2).unwrap());
    let backend = Arc::new(regional_runtime::LogBackend::new(epochs, replicas));
    Runtime::open_with_backend(backend, path.parent().unwrap(), cfg).unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Fault {
    None,
    /// Next publish fails without committing (every retry too).
    DropBeforeCommit,
    /// Next publish commits, then the reply is lost; retries see the store's
    /// answer (SQLite authority: false because the head advanced).
    LoseReply,
    /// As LoseReply, but retries with the same op id report true, like the
    /// regional store's replay confirmation.
    LoseReplyThenReplayTrue,
    ExitBeforeCommit,
    ExitAfterCommit,
}

pub struct Faulty {
    pub inner: SqliteAuthority,
    pub fault: Mutex<Fault>,
    landed_op: Mutex<Option<String>>,
}

impl Faulty {
    pub fn open(path: &Path) -> Arc<Self> {
        Arc::new(Self {
            inner: SqliteAuthority::open(path, 2).unwrap(),
            fault: Mutex::new(Fault::None),
            landed_op: Mutex::new(None),
        })
    }
    pub fn set(&self, f: Fault) {
        *self.fault.lock().unwrap() = f;
    }
}

impl Backend for Faulty {
    fn acquire(&self, key: &str) -> BackendResult<i64> {
        self.inner.acquire(key)
    }
    fn load(&self, key: &str) -> BackendResult<Option<Head>> {
        self.inner.load(key)
    }
    fn due_keys(&self, now: i64) -> BackendResult<Vec<String>> {
        self.inner.due_keys(now)
    }
    fn publish(
        &self,
        key: &str,
        epoch: i64,
        prev: i64,
        snap: &[u8],
        due: Option<i64>,
        op: &str,
    ) -> BackendResult<bool> {
        let fault = *self.fault.lock().unwrap();
        match fault {
            Fault::None => self.inner.publish(key, epoch, prev, snap, due, op),
            Fault::ExitBeforeCommit => std::process::exit(83),
            Fault::ExitAfterCommit => {
                assert!(self.inner.publish(key, epoch, prev, snap, due, op)?);
                std::process::exit(83);
            }
            Fault::DropBeforeCommit => {
                Err(BackendError::Unavailable("injected: before commit".into()))
            }
            Fault::LoseReply | Fault::LoseReplyThenReplayTrue => {
                let mut landed = self.landed_op.lock().unwrap();
                if landed.as_deref() == Some(op) {
                    if fault == Fault::LoseReplyThenReplayTrue {
                        return Ok(true);
                    }
                    return self.inner.publish(key, epoch, prev, snap, due, op);
                }
                assert!(self.inner.publish(key, epoch, prev, snap, due, op)?);
                *landed = Some(op.to_owned());
                Err(BackendError::Unavailable("injected: reply lost".into()))
            }
        }
    }
}
