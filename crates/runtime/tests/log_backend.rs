//! The v2 commit path: runtime turns on `LogBackend` over three replicas.
#![cfg(feature = "replicated-log")]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{config, log_cluster, log_worker};
use regional_log::{MemReplica, Payload, Replica};
use regional_runtime::{Error, LogBackend, Runtime, SqliteAuthority};
use serde_json::json;
use tempfile::tempdir;

const KEY: &str = "counter/acme/c";

struct Cluster {
    dir: tempfile::TempDir,
    replicas: Vec<Arc<MemReplica>>,
}

impl Cluster {
    fn new() -> Self {
        Self {
            dir: tempdir().unwrap(),
            replicas: (0..3).map(|_| Arc::new(MemReplica::new())).collect(),
        }
    }

    /// A worker with its own backend, like a separate process.
    fn worker(&self) -> Runtime {
        let replicas = self
            .replicas
            .iter()
            .map(|r| Arc::clone(r) as Arc<dyn Replica>)
            .collect();
        let epochs =
            Arc::new(SqliteAuthority::open(&self.dir.path().join("epochs.sqlite"), 2).unwrap());
        let backend = Arc::new(LogBackend::with_timeout(
            epochs,
            replicas,
            Duration::from_millis(200),
        ));
        Runtime::open_with_backend(backend, self.dir.path(), config()).unwrap()
    }
}

fn turn_entries(r: &MemReplica, key: &str) -> usize {
    r.entries(key)
        .iter()
        .filter(|s| matches!(s.entry.payload, Payload::Turn { .. }))
        .count()
}

#[test]
fn turns_commit_to_replicas_and_survive_worker_replacement() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("epochs.sqlite");
    let first = log_worker(&path);
    for i in 0..5 {
        first
            .send(KEY, &format!("e{i}"), json!({"add": 1}))
            .unwrap();
    }
    let cluster = log_cluster(&path);
    assert!(cluster.iter().filter(|r| turn_entries(r, KEY) == 5).count() >= 2);
    drop(first);

    let second = log_worker(&path);
    assert_eq!(second.inspect(KEY).unwrap().unwrap()["n"], 5);
    let replay = second.send(KEY, "e3", json!({"add": 1})).unwrap();
    assert_eq!(replay["revision"], 4, "original receipt, not a new turn");
    assert_eq!(
        second.send(KEY, "e5", json!({"add": 1})).unwrap()["revision"],
        6
    );
}

#[test]
fn turns_only_ship_changed_pages() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("epochs.sqlite");
    let rt = log_worker(&path);
    // Grow the object so the full file is many pages.
    rt.send(KEY, "big", json!({"blob": 200_000})).unwrap();
    rt.send(KEY, "small", json!({"add": 1})).unwrap();
    let entries = log_cluster(&path)[0].entries(KEY);
    let last = entries
        .iter()
        .rev()
        .find_map(|s| match &s.entry.payload {
            Payload::Turn { delta, .. } => Some(delta.clone()),
            Payload::EpochStart => None,
        })
        .unwrap();
    assert!(
        last.db_pages > 40,
        "object is large: {} pages",
        last.db_pages
    );
    assert!(
        last.pages.len() < 10,
        "small turn shipped {} of {} pages",
        last.pages.len(),
        last.db_pages
    );
}

#[test]
fn one_replica_down_keeps_serving_two_down_is_unconfirmed_then_resolves() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("epochs.sqlite");
    let cluster: Vec<Arc<MemReplica>> = (0..3).map(|_| Arc::new(MemReplica::new())).collect();
    let replicas: Vec<Arc<dyn Replica>> = cluster
        .iter()
        .map(|r| Arc::clone(r) as Arc<dyn Replica>)
        .collect();
    let epochs = Arc::new(SqliteAuthority::open(&path, 2).unwrap());
    let backend = Arc::new(LogBackend::with_timeout(
        epochs,
        replicas,
        Duration::from_millis(200),
    ));
    let rt = Runtime::open_with_backend(backend, dir.path(), config()).unwrap();

    rt.send(KEY, "e1", json!({"add": 1})).unwrap();
    cluster[2].set_down(true);
    rt.send(KEY, "e2", json!({"add": 1})).unwrap();

    cluster[1].set_down(true);
    let e = rt.send(KEY, "e3", json!({"add": 1})).unwrap_err();
    assert!(e.retryable(), "{e}");
    assert!(
        matches!(e, Error::Unconfirmed { .. }),
        "outcome is unknown: {e}"
    );

    cluster[1].set_down(false);
    cluster[2].set_down(false);
    let r = rt.send(KEY, "e3", json!({"add": 1})).unwrap();
    assert_eq!(r["reply"]["n"], 3, "e3 applied exactly once");
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["n"], 3);
}

#[test]
fn alarms_wake_from_replica_hints_after_restart() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("epochs.sqlite");
    {
        let rt = log_worker(&path);
        rt.send(KEY, "e1", json!({"alarm": 50})).unwrap();
    }
    let rt = log_worker(&path);
    assert_eq!(rt.tick(49).unwrap(), 0);
    assert_eq!(rt.tick(50).unwrap(), 1);
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["n"], 100);
    assert_eq!(rt.tick(50).unwrap(), 0);
}

#[test]
fn lagging_replica_cannot_hide_a_due_alarm() {
    let c = Cluster::new();
    let rt = c.worker();
    rt.send(KEY, "pending", json!({"pending": true})).unwrap();
    c.replicas[2].set_down(true);
    rt.send(KEY, "idle", json!({"pending": false, "alarm": 50}))
        .unwrap();
    c.replicas[2].set_down(false);
    drop(rt);
    // Replica 2 still says "pending, no alarm". A cold worker must resolve
    // the key to the committed hint and fire the alarm.
    let cold = c.worker();
    assert_eq!(cold.tick(50).unwrap(), 1);
    assert_eq!(cold.inspect(KEY).unwrap().unwrap()["n"], 100);
}

#[test]
fn superseded_owner_still_fires_the_new_owners_alarm() {
    let c = Cluster::new();
    let w1 = c.worker();
    let w2 = c.worker();
    w1.send(KEY, "e1", json!({"add": 1})).unwrap();
    w2.send(KEY, "e2", json!({"alarm": 50})).unwrap();
    // w1 still believes it owns KEY with no alarm.
    assert_eq!(w1.tick(50).unwrap(), 1);
    assert_eq!(w2.inspect(KEY).unwrap().unwrap()["n"], 101);
}

#[test]
fn absent_reads_take_no_ownership() {
    let c = Cluster::new();
    let rt = c.worker();
    assert_eq!(rt.inspect("counter/acme/none").unwrap(), None);
    assert!(c
        .replicas
        .iter()
        .all(|r| r.promised("counter/acme/none") == 0));
}

#[test]
fn hung_replica_does_not_stall_ticks() {
    use regional_log::{AppendReply, AppendRequest, Epoch, SealReply, Seq, Stored};
    struct Hang;
    impl Replica for Hang {
        fn seal(&self, _: &str, _: Epoch) -> Result<SealReply, regional_log::ReplicaError> {
            std::thread::sleep(Duration::from_secs(30));
            Err(regional_log::ReplicaError::Unavailable("hung".into()))
        }
        fn append(
            &self,
            _: &str,
            _: &AppendRequest,
        ) -> Result<AppendReply, regional_log::ReplicaError> {
            std::thread::sleep(Duration::from_secs(30));
            Err(regional_log::ReplicaError::Unavailable("hung".into()))
        }
        fn read(
            &self,
            _: &str,
            _: Seq,
            _: usize,
        ) -> Result<Vec<Stored>, regional_log::ReplicaError> {
            std::thread::sleep(Duration::from_secs(30));
            Err(regional_log::ReplicaError::Unavailable("hung".into()))
        }
        fn due(&self, _: i64, _: usize) -> Result<Vec<(String, i64)>, regional_log::ReplicaError> {
            std::thread::sleep(Duration::from_secs(30));
            Err(regional_log::ReplicaError::Unavailable("hung".into()))
        }
    }
    let dir = tempdir().unwrap();
    let replicas: Vec<Arc<dyn Replica>> = vec![
        Arc::new(MemReplica::new()),
        Arc::new(MemReplica::new()),
        Arc::new(Hang),
    ];
    let epochs = Arc::new(SqliteAuthority::open(&dir.path().join("e.sqlite"), 2).unwrap());
    let backend = Arc::new(LogBackend::with_timeout(
        epochs,
        replicas,
        Duration::from_millis(300),
    ));
    let rt = Runtime::open_with_backend(backend, dir.path(), config()).unwrap();
    rt.send(KEY, "e1", json!({"alarm": 5})).unwrap();
    let start = std::time::Instant::now();
    assert_eq!(rt.tick(5).unwrap(), 1);
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );
}
