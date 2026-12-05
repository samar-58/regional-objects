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
        matches!(e, Error::Unconfirmed { .. } | Error::Backend { .. }),
        "{e}"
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
