//! Published reads on the snapshot path must track the authority and the caller's registry.

mod common;

use common::{config, Counter};
use regional_runtime::{Config, Handler, Runtime};
use rusqlite::Transaction;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;

const KEY: &str = "counter/acme/c";

struct View<F>(F);

impl<F: Fn(&mut Value) + Send + Sync + 'static> Handler for View<F> {
    fn apply(&self, tx: &Transaction<'_>, cmd: &Value) -> Result<Value, String> {
        Counter.apply(tx, cmd)
    }

    fn inspect(&self, tx: &Transaction<'_>) -> Result<Value, String> {
        let mut state = Counter.inspect(tx)?;
        (self.0)(&mut state);
        Ok(state)
    }
}

fn with_view(view: impl Fn(&mut Value) + Send + Sync + 'static) -> Config {
    let mut cfg = config();
    cfg.registry.register("counter", View(view)).unwrap();
    cfg
}

#[test]
fn repeated_inspections_stay_scoped_to_the_handler_and_revision() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("authority.sqlite");
    let calls = Arc::new(AtomicUsize::new(0));
    let open = |label: &'static str| {
        let calls = calls.clone();
        let cfg = with_view(move |state| {
            calls.fetch_add(1, Relaxed);
            state["label"] = json!(label);
        });
        Runtime::open_with(&path, cfg).unwrap()
    };
    let a = open("a");
    let b = open("b");
    a.send(KEY, "first", json!({"add": 1})).unwrap();
    let mut view = a.inspect(KEY).unwrap().unwrap();
    view["n"] = json!(99);
    assert_eq!(a.inspect(KEY).unwrap(), Some(json!({"label":"a","n":1})));
    assert_eq!(calls.load(Relaxed), 1);
    assert_eq!(b.inspect(KEY).unwrap(), Some(json!({"label":"b","n":1})));
    assert_eq!(a.inspect(KEY).unwrap(), Some(json!({"label":"a","n":1})));

    let writer = Runtime::open_worker(&path, config()).unwrap();
    writer.send(KEY, "second", json!({"add": 2})).unwrap();
    assert_eq!(a.inspect(KEY).unwrap(), Some(json!({"label":"a","n":3})));
}

#[test]
fn local_publish_invalidates_inspection_and_large_views_are_skipped() {
    let dir = tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let cfg = with_view(move |state| {
        count.fetch_add(1, Relaxed);
        if state["n"] == 2 {
            state["large"] = Value::String("x".repeat(16 * 1024));
        }
    });
    let rt = Runtime::open_worker(&dir.path().join("authority.sqlite"), cfg).unwrap();
    rt.send(KEY, "first", json!({"add": 1})).unwrap();
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["n"], 1);
    rt.send(KEY, "second", json!({"add": 1})).unwrap();
    for _ in 0..2 {
        assert_eq!(rt.inspect(KEY).unwrap().unwrap()["n"], 2);
    }
    assert_eq!(calls.load(Relaxed), 3);
}

#[test]
fn late_inspection_cannot_pin_a_slot_or_populate_a_newer_revision() {
    let dir = tempdir().unwrap();
    let (started, ready) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    let timeout = Duration::from_secs(5);
    let mut cfg = with_view(move |state| {
        if state["n"] == 1 {
            started.send(()).unwrap();
            wait.lock().unwrap().recv_timeout(timeout).unwrap();
        }
    });
    cfg.limits.max_cached_objects = 1;
    let rt = Runtime::open_worker(&dir.path().join("authority.sqlite"), cfg).unwrap();
    rt.send(KEY, "first", json!({"add": 1})).unwrap();
    std::thread::scope(|scope| {
        let old = scope.spawn(|| rt.inspect(KEY).unwrap().unwrap());
        ready.recv_timeout(timeout).unwrap();
        rt.send("counter/acme/other", "e", json!({"add": 1}))
            .unwrap();
        rt.send(KEY, "second", json!({"add": 2})).unwrap();
        assert_eq!(rt.inspect(KEY).unwrap().unwrap()["n"], 3);
        resume.send(()).unwrap();
        assert_eq!(old.join().unwrap()["n"], 1);
    });
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["n"], 3);
}

#[test]
fn receipt_lookup_tracks_event_id_retention_and_reuse_across_workers() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("authority.sqlite");
    let mut cfg = config();
    cfg.limits.receipt_retention = 1;
    let writer = Runtime::open_worker(&path, cfg).unwrap();
    let reader = Runtime::open_worker(&path, config()).unwrap();
    let receipt = |id| reader.receipt(KEY, id).unwrap();
    let first = writer.send(KEY, "one", json!({"add": 1})).unwrap();
    let mut copy = receipt("one").unwrap();
    copy["reply"]["n"] = json!(99);
    assert_eq!(receipt("one"), Some(first.clone()));
    assert_eq!(receipt("two"), None);
    assert_eq!(receipt("one"), Some(first));

    let second = writer.send(KEY, "two", json!({"add": 2})).unwrap();
    assert_eq!(receipt("one"), None);
    assert_eq!(receipt("two"), Some(second));
    assert_eq!(receipt("one"), None);

    let reused = writer.send(KEY, "one", json!({"add": 4})).unwrap();
    assert_eq!(reused["revision"], 3);
    assert_eq!(receipt("one"), Some(reused));
    assert_eq!(receipt("two"), None);
}
