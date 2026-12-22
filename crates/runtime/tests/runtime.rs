mod common;

use std::collections::HashSet;
use std::sync::Arc;

use common::{config, worker, worker_with, Counter, Fault, Faulty};
use regional_runtime::{Config, Error, Limits, Registry, Runtime, SqliteAuthority};
use serde_json::{json, Value};
use tempfile::tempdir;

const AP: &str = "approval/acme/deploy-1";

fn request(expires_at: i64) -> Value {
    json!({"type": "Request", "request_id": "r1", "expires_at": expires_at, "payload": {"env": "prod"}})
}

#[test]
fn approval_request_approve_inspect_and_receipt() {
    let dir = tempdir().unwrap();
    let rt = worker(&dir.path().join("authority.sqlite"));
    let r = rt.send(AP, "e1", request(100)).unwrap();
    assert_eq!(r["status"], "applied");
    assert_eq!(r["revision"], 1);
    assert_eq!(r["reply"]["status"], "pending");
    assert_eq!(r["format"], 1);
    let a = rt
        .send(
            AP,
            "e2",
            json!({"type": "Approve", "request_id": "r1", "by": "ops"}),
        )
        .unwrap();
    assert_eq!(a["reply"]["status"], "approved");
    assert_eq!(rt.inspect(AP).unwrap().unwrap()["status"], "approved");
    assert_eq!(rt.receipt(AP, "e1").unwrap().unwrap(), r);
    assert_eq!(rt.receipt(AP, "nope").unwrap(), None);
    // Approval cancelled the expiry alarm.
    assert_eq!(rt.tick(1_000).unwrap(), 0);
    assert_eq!(
        rt.wake_state(AP).unwrap().unwrap()["next_alarm"],
        Value::Null
    );
}

#[test]
fn duplicate_event_is_idempotent_and_changed_payload_conflicts() {
    let dir = tempdir().unwrap();
    let rt = worker(&dir.path().join("a.sqlite"));
    let (fresh1, r1) = rt.send_fresh(AP, "e1", request(100)).unwrap();
    let (fresh2, r2) = rt.send_fresh(AP, "e1", request(100)).unwrap();
    assert!(fresh1 && !fresh2);
    assert_eq!(r1, r2);
    let err = rt.send(AP, "e1", request(101)).unwrap_err();
    assert!(matches!(err, Error::EventConflict { .. }));
    assert_eq!(err.status(), 409);
    assert_eq!(rt.events(AP, 0, 100).unwrap().unwrap().len(), 1);
}

#[test]
fn expiry_alarm_survives_worker_restart_and_fires_once() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    {
        let rt = worker(&path);
        rt.send(AP, "e1", request(100)).unwrap();
        assert_eq!(rt.wake_state(AP).unwrap().unwrap()["next_alarm"], 100);
    } // worker and its local copies are gone
    let rt = worker(&path);
    assert_eq!(rt.tick(99).unwrap(), 0);
    assert_eq!(rt.tick(100).unwrap(), 1);
    assert_eq!(rt.tick(100).unwrap(), 0);
    assert_eq!(rt.inspect(AP).unwrap().unwrap()["status"], "expired");
    let fired = rt
        .receipt(AP, "rt:alarm:approval-expire-1")
        .unwrap()
        .unwrap();
    assert_eq!(fired["status"], "applied");
    let late = rt
        .send(AP, "e2", json!({"type": "Approve", "request_id": "r1"}))
        .unwrap_err();
    assert!(matches!(&late, Error::Rejected { message, .. } if message.contains("expired")));
    assert_eq!(late.status(), 422);
}

#[test]
fn alarm_that_exceeds_the_reply_limit_remains_due_after_restart() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("authority.sqlite");
    worker(&path).send(AP, "e1", request(100)).unwrap();

    let mut cfg = config();
    cfg.limits.max_reply_bytes = 8;
    let limited = worker_with(&path, cfg).unwrap();
    let report = limited.tick_report(100).unwrap();
    assert_eq!(report.failures.len(), 1);
    assert_eq!(limited.inspect(AP).unwrap().unwrap()["status"], "pending");
    assert_eq!(limited.wake_state(AP).unwrap().unwrap()["next_alarm"], 100);
    assert!(limited
        .receipt(AP, "rt:alarm:approval-expire-1")
        .unwrap()
        .is_none());
    drop(limited);

    let rt = worker(&path);
    assert_eq!(rt.tick(100).unwrap(), 1);
    assert_eq!(rt.inspect(AP).unwrap().unwrap()["status"], "expired");
    assert_eq!(rt.tick(100).unwrap(), 0);
}

#[test]
fn oversized_alarm_state_retries_but_a_handler_rejection_is_terminal() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    let mut cfg = config();
    cfg.limits.max_state_bytes = 64 * 1024;
    let rt = worker_with(&path, cfg).unwrap();
    let oversized = "counter/acme/large";
    let rejected = "counter/acme/rejected";
    rt.send(
        oversized,
        "e1",
        json!({"alarm": 1, "on_alarm": {"add": 1, "blob": 200_000}}),
    )
    .unwrap();
    rt.send(
        rejected,
        "e1",
        json!({"alarm": 1, "on_alarm": {"fail": "stale"}}),
    )
    .unwrap();
    let report = rt.tick_report(1).unwrap();
    assert_eq!(report.failures.len(), 1);
    assert_eq!(rt.inspect(oversized).unwrap().unwrap()["n"], 0);
    assert_eq!(rt.wake_state(oversized).unwrap().unwrap()["next_alarm"], 1);
    assert!(rt.receipt(oversized, "rt:alarm:bump").unwrap().is_none());
    assert_eq!(
        rt.wake_state(rejected).unwrap().unwrap()["next_alarm"],
        Value::Null
    );
    assert_eq!(
        rt.receipt(rejected, "rt:alarm:bump").unwrap().unwrap()["status"],
        "rejected"
    );
    drop(rt);
    let recovered = worker(&path);
    assert_eq!(recovered.tick(1).unwrap(), 1);
    assert_eq!(recovered.inspect(oversized).unwrap().unwrap()["n"], 1);
    assert_eq!(recovered.tick(1).unwrap(), 0);
}

#[test]
fn external_expire_is_refused_before_due() {
    let dir = tempdir().unwrap();
    let rt = worker(&dir.path().join("a.sqlite"));
    rt.send(AP, "e1", request(100)).unwrap();
    let err = rt
        .send(
            AP,
            "e2",
            json!({"type": "Expire", "request_id": "r1", "generation": 1}),
        )
        .unwrap_err();
    assert!(matches!(err, Error::InvalidCommand(_)));
    assert_eq!(
        rt.receipt(AP, "e2").unwrap(),
        None,
        "refusal records nothing"
    );
    assert_eq!(rt.inspect(AP).unwrap().unwrap()["status"], "pending");
    assert!(rt
        .send(
            AP,
            "rt:alarm:approval-expire-1",
            json!({"type": "Approve", "request_id": "r1"})
        )
        .is_err());
}

#[test]
fn rejection_is_durable_and_replayed() {
    let dir = tempdir().unwrap();
    let rt = worker(&dir.path().join("a.sqlite"));
    let e1 = rt
        .send(AP, "e1", json!({"type": "Approve", "request_id": "r1"}))
        .unwrap_err();
    let Error::Rejected { receipt, .. } = &e1 else {
        panic!("{e1}")
    };
    assert_eq!(receipt["status"], "rejected");
    assert_eq!(rt.receipt(AP, "e1").unwrap().unwrap(), *receipt);
    let again = rt
        .send(AP, "e1", json!({"type": "Approve", "request_id": "r1"}))
        .unwrap_err();
    assert_eq!(again.to_json()["receipt"], *receipt);
    // Unknown fields are rejected, not silently ignored.
    let bad = rt
        .send(
            AP,
            "e2",
            json!({"type": "Approve", "request_id": "r1", "extra": 1}),
        )
        .unwrap_err();
    assert!(matches!(bad, Error::Rejected { .. }));
    assert_eq!(rt.inspect(AP).unwrap().unwrap()["status"], "empty");
}

#[test]
fn inspect_of_missing_object_creates_nothing() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    let rt = worker(&path);
    assert_eq!(rt.inspect(AP).unwrap(), None);
    assert_eq!(rt.receipt(AP, "e1").unwrap(), None);
    assert_eq!(rt.events(AP, 0, 10).unwrap(), None);
    assert_eq!(rt.wake_state(AP).unwrap(), None);
    let conn = rusqlite::Connection::open(&path).unwrap();
    let heads: i64 = conn
        .query_row("SELECT count(*) FROM heads", [], |r| r.get(0))
        .unwrap();
    assert_eq!(heads, 0, "no ownership row created");
}

#[test]
fn validation_errors_have_stable_codes() {
    let dir = tempdir().unwrap();
    let rt = worker(&dir.path().join("a.sqlite"));
    let cases: Vec<(Error, u16, &str)> = vec![
        (
            rt.send("approval/acme", "e", json!({})).unwrap_err(),
            400,
            "invalid_key",
        ),
        (
            rt.send("nosuch/acme/x", "e", json!({})).unwrap_err(),
            404,
            "unknown_type",
        ),
        (
            rt.send(AP, "has space", json!({})).unwrap_err(),
            400,
            "invalid_event_id",
        ),
        (
            rt.send(AP, "rt:alarm:x", json!({})).unwrap_err(),
            400,
            "invalid_event_id",
        ),
        (
            rt.send(AP, "e", json!([1])).unwrap_err(),
            400,
            "invalid_command",
        ),
        (
            rt.send(
                AP,
                "e",
                json!({"type": "Request", "payload": "x".repeat(70_000)}),
            )
            .unwrap_err(),
            413,
            "too_large",
        ),
    ];
    for (e, status, code) in cases {
        assert_eq!((e.status(), e.code()), (status, code), "{e}");
        assert_eq!(e.to_json()["error"], code);
    }
}

#[test]
fn events_are_paged_in_revision_order_without_inputs() {
    let dir = tempdir().unwrap();
    let rt = worker(&dir.path().join("a.sqlite"));
    let key = "counter/acme/c";
    for i in 0..5 {
        rt.send(key, &format!("e{i}"), json!({"add": 1})).unwrap();
    }
    let _ = rt.send(key, "bad", json!({"fail": "nope"}));
    let page = rt.events(key, 2, 2).unwrap().unwrap();
    assert_eq!(
        page.iter()
            .map(|e| e["revision"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [3, 4]
    );
    assert_eq!(
        page[0],
        json!({"revision": 3, "event_id": "e2", "status": "applied", "reply": {"n": 3}})
    );
    let tail = rt.events(key, 4, 1000).unwrap().unwrap();
    assert_eq!(tail.len(), 2);
    assert_eq!(
        tail[1],
        json!({"revision": 6, "event_id": "bad", "status": "rejected", "error": "nope"})
    );
}

#[test]
fn handler_panic_commits_nothing_and_isolates() {
    let dir = tempdir().unwrap();
    let rt = worker(&dir.path().join("a.sqlite"));
    rt.send("counter/acme/a", "e1", json!({"add": 1})).unwrap();
    let e = rt
        .send("counter/acme/a", "e2", json!({"add": 5, "panic": true}))
        .unwrap_err();
    assert!(matches!(e, Error::Handler(_)));
    assert_eq!(rt.receipt("counter/acme/a", "e2").unwrap(), None);
    assert_eq!(rt.inspect("counter/acme/a").unwrap().unwrap()["n"], 1);
    assert_eq!(
        rt.send("counter/acme/a", "e3", json!({"add": 1})).unwrap()["revision"],
        2
    );
}

#[test]
fn unpublished_turn_is_discarded_and_retry_applies_once() {
    let dir = tempdir().unwrap();
    let backend = Faulty::open(&dir.path().join("a.sqlite"));
    let rt = Runtime::open_with_backend(backend.clone(), dir.path(), config()).unwrap();
    let key = "counter/acme/c";
    rt.send(key, "e1", json!({"add": 1})).unwrap();
    backend.set(Fault::DropBeforeCommit);
    let e = rt.send(key, "e2", json!({"add": 10})).unwrap_err();
    assert!(
        matches!(e, Error::Unconfirmed { .. }) && e.retryable(),
        "{e}"
    );
    assert_eq!(
        rt.inspect(key).unwrap().unwrap()["n"],
        1,
        "staged turn invisible"
    );
    backend.set(Fault::None);
    let (fresh, r) = rt.send_fresh(key, "e2", json!({"add": 10})).unwrap();
    assert!(fresh);
    assert_eq!(r["reply"]["n"], 11);
    assert_eq!(r["revision"], 2);
}

#[test]
fn lost_reply_after_publication_is_never_reported_fresh() {
    for fault in [Fault::LoseReply, Fault::LoseReplyThenReplayTrue] {
        let dir = tempdir().unwrap();
        let backend = Faulty::open(&dir.path().join("a.sqlite"));
        let rt = Runtime::open_with_backend(backend.clone(), dir.path(), config()).unwrap();
        let key = "counter/acme/c";
        backend.set(fault);
        let (fresh, r) = rt.send_fresh(key, "claim-1", json!({"add": 1})).unwrap();
        assert!(!fresh, "{fault:?}: confirmed only after uncertainty");
        assert_eq!(r["reply"]["n"], 1);
        backend.set(Fault::None);
        let (fresh, again) = rt.send_fresh(key, "claim-1", json!({"add": 1})).unwrap();
        assert!(!fresh);
        assert_eq!(again, r);
        assert_eq!(
            rt.inspect(key).unwrap().unwrap()["n"],
            1,
            "applied exactly once"
        );
    }
}

#[test]
fn stale_owner_is_fenced_and_recovers_without_losing_acks() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    let a = worker(&path);
    let b = worker(&path);
    let key = "counter/acme/c";
    a.send(key, "a1", json!({"add": 1})).unwrap();
    b.send(key, "b1", json!({"add": 1})).unwrap(); // takes over
    a.send(key, "a2", json!({"add": 1})).unwrap(); // fenced, re-acquires, replays on new head
    assert_eq!(
        a.send(key, "b1", json!({"add": 1})).unwrap()["revision"],
        2,
        "B's receipt visible to A"
    );
    let revs: Vec<i64> = b
        .events(key, 0, 100)
        .unwrap()
        .unwrap()
        .iter()
        .map(|e| e["revision"].as_i64().unwrap())
        .collect();
    assert_eq!(revs, [1, 2, 3]);
    assert_eq!(b.inspect(key).unwrap().unwrap()["n"], 3);
}

#[test]
fn concurrent_workers_lose_no_acknowledged_event() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    let workers: Vec<Arc<Runtime>> = (0..3).map(|_| Arc::new(worker(&path))).collect();
    let key = "counter/acme/hot";
    let handles: Vec<_> = (0..24)
        .map(|i| {
            let rt = workers[i % 3].clone();
            std::thread::spawn(move || {
                let id = format!("e{i}");
                // Retry retryable failures with the same event id, as a client would.
                for _ in 0..50 {
                    match rt.send(key, &id, json!({"add": 1})) {
                        Ok(r) => return (id, r["revision"].as_i64().unwrap()),
                        Err(e) if e.retryable() => continue,
                        Err(e) => panic!("{e}"),
                    }
                }
                panic!("no progress for {id}");
            })
        })
        .collect();
    let acked: Vec<(String, i64)> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let events = workers[0].events(key, 0, 100).unwrap().unwrap();
    assert_eq!(events.len(), 24);
    let revs: Vec<i64> = events
        .iter()
        .map(|e| e["revision"].as_i64().unwrap())
        .collect();
    assert_eq!(revs, (1..=24).collect::<Vec<_>>());
    for (id, rev) in acked {
        assert!(
            events
                .iter()
                .any(|e| e["event_id"] == id.as_str() && e["revision"] == rev),
            "{id}@{rev}"
        );
    }
    assert_eq!(workers[1].inspect(key).unwrap().unwrap()["n"], 24);
}

#[test]
fn concurrent_duplicates_commit_once_with_one_fresh() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    let workers: Vec<Arc<Runtime>> = (0..2).map(|_| Arc::new(worker(&path))).collect();
    let handles: Vec<_> = (0..12)
        .map(|i| {
            let rt = workers[i % 2].clone();
            std::thread::spawn(move || loop {
                match rt.send_fresh("counter/acme/d", "same", json!({"add": 7})) {
                    Ok(x) => return x,
                    Err(e) if e.retryable() => continue,
                    Err(e) => panic!("{e}"),
                }
            })
        })
        .collect();
    let results: Vec<(bool, Value)> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|(f, _)| *f).count(), 1);
    assert!(results.iter().all(|(_, r)| *r == results[0].1));
    assert_eq!(
        workers[0].inspect("counter/acme/d").unwrap().unwrap()["n"],
        7
    );
}

#[test]
fn wake_index_finds_pending_objects_without_alarms() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    let rt = worker(&path);
    rt.send("counter/acme/b", "e1", json!({"pending": true}))
        .unwrap();
    rt.send(
        "counter/acme/a",
        "e1",
        json!({"pending": true, "alarm": 50}),
    )
    .unwrap();
    rt.send("counter/acme/c", "e1", json!({"add": 1})).unwrap();
    drop(rt);
    let rt = worker(&path); // discovered by scan alone after restart
    assert_eq!(
        rt.ready("counter").unwrap(),
        ["counter/acme/a", "counter/acme/b"]
    );
    assert_eq!(
        rt.wake_state("counter/acme/b").unwrap().unwrap()["pending"],
        json!({"why": "test"})
    );
    // A pending object's alarm still fires on time.
    assert_eq!(rt.tick(49).unwrap(), 0);
    assert_eq!(rt.tick(50).unwrap(), 1);
    assert_eq!(rt.inspect("counter/acme/a").unwrap().unwrap()["n"], 100);
    rt.send("counter/acme/b", "e2", json!({"pending": false}))
        .unwrap();
    assert_eq!(rt.ready("counter").unwrap(), ["counter/acme/a"]);
}

#[test]
fn admission_bounds_are_enforced() {
    let dir = tempdir().unwrap();
    let mut cfg = config();
    cfg.limits = Limits {
        max_inflight: 0,
        ..Limits::default()
    };
    let rt = worker_with(&dir.path().join("a.sqlite"), cfg).unwrap();
    let e = rt.send("counter/acme/c", "e", json!({})).unwrap_err();
    assert_eq!((e.status(), e.retryable()), (429, true));
    let mut cfg = config();
    cfg.limits = Limits {
        max_waiters_per_key: 0,
        ..Limits::default()
    };
    let rt = worker_with(&dir.path().join("a.sqlite"), cfg).unwrap();
    assert!(matches!(
        rt.send("counter/acme/c", "e", json!({})).unwrap_err(),
        Error::Overloaded(_)
    ));
    let mut cfg = config();
    cfg.limits = Limits {
        max_state_bytes: 64 * 1024,
        ..Limits::default()
    };
    let rt = worker_with(&dir.path().join("b.sqlite"), cfg).unwrap();
    rt.send("counter/acme/c", "e1", json!({"add": 1})).unwrap();
    let e = rt
        .send("counter/acme/c", "e2", json!({"add": 1, "blob": 200_000}))
        .unwrap_err();
    assert!(
        matches!(&e, Error::Rejected { message, .. } if message.contains("exceeds")),
        "{e}"
    );
    assert_eq!(
        rt.inspect("counter/acme/c").unwrap().unwrap()["n"],
        1,
        "oversized turn rolled back"
    );
}

#[test]
fn builtin_registry_loads_only_enabled_handlers() {
    let dir = tempdir().unwrap();
    let rt = Runtime::open(&dir.path().join("server.sqlite")).unwrap();
    let registry = rt.registry();
    assert_eq!(registry.get("agent").is_some(), cfg!(feature = "agent"));
    assert_eq!(
        registry.get("approval").is_some(),
        cfg!(feature = "approval")
    );
}

#[test]
fn shared_open_is_reusable_per_request() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("server.sqlite");
    for i in 0..3 {
        let rt = Runtime::open_with(&path, config()).unwrap();
        rt.send(
            AP,
            &format!("e{i}"),
            json!({"type": "Approve", "request_id": "x"}),
        )
        .unwrap_err();
    }
    let rt = Runtime::open_with(&path, config()).unwrap();
    assert_eq!(rt.events(AP, 0, 10).unwrap().unwrap().len(), 3);
}

#[test]
fn custom_registry_without_builtins() {
    let dir = tempdir().unwrap();
    let mut registry = Registry::empty();
    registry.register("counter", Counter).unwrap();
    assert!(registry.register("bad/type", Counter).is_err());
    let rt = worker_with(
        &dir.path().join("a.sqlite"),
        Config {
            registry,
            limits: Limits::default(),
        },
    )
    .unwrap();
    assert!(matches!(
        rt.send(AP, "e", request(1)).unwrap_err(),
        Error::UnknownType(_)
    ));
    assert_eq!(
        rt.send("counter/t/x", "e", json!({"add": 2})).unwrap()["reply"]["n"],
        2
    );
    let names: HashSet<&str> = rt.registry().types().collect();
    assert_eq!(names, HashSet::from(["counter"]));
}

#[test]
fn tick_rotates_past_a_permanently_failing_key() {
    let dir = tempdir().unwrap();
    let mut cfg = config();
    cfg.limits = Limits {
        max_tick_keys: 1,
        ..Limits::default()
    };
    let rt = worker_with(&dir.path().join("a.sqlite"), cfg).unwrap();
    rt.send("counter/acme/a", "e1", json!({"poison_alarm": 1}))
        .unwrap(); // due first, always panics
    rt.send("counter/acme/b", "e1", json!({"alarm": 2}))
        .unwrap();
    let first = rt.tick_report(10).unwrap();
    assert_eq!((first.fired, first.failures.len()), (0, 1));
    assert_eq!(first.failures[0].0, "counter/acme/a");
    let second = rt.tick_report(10).unwrap();
    assert_eq!(second.fired, 1, "healthy key reached on next batch");
    assert_eq!(rt.inspect("counter/acme/b").unwrap().unwrap()["n"], 100);
    // The poisoned alarm stays due and is retried, never silently dropped.
    let third = rt.tick_report(10).unwrap();
    assert_eq!(third.failures[0].0, "counter/acme/a");
    assert_eq!(
        rt.wake_state("counter/acme/a").unwrap().unwrap()["next_alarm"],
        1
    );
}

#[test]
fn scoped_ticks_have_independent_budgets_and_rotation() {
    let dir = tempdir().unwrap();
    let mut cfg = config();
    cfg.registry.register("counter2", Counter).unwrap();
    cfg.limits.max_tick_keys = 1;
    let rt = worker_with(&dir.path().join("a.sqlite"), cfg).unwrap();
    for kind in ["counter", "counter2"] {
        rt.send(&format!("{kind}/t/a"), "fail", json!({"poison_alarm":1}))
            .unwrap();
        rt.send(
            &format!("{kind}/t/b"),
            "succeed",
            json!({"alarm":2,"pending":true}),
        )
        .unwrap();
    }
    for kind in ["counter", "counter2"] {
        let batch = rt.tick_type(kind, 2).unwrap();
        assert_eq!(batch.visited, 1);
        assert_eq!(batch.failures[0].0, format!("{kind}/t/a"));
    }
    // Alternating two scoped workers must still let each reach its healthy key.
    for kind in ["counter", "counter2"] {
        let batch = rt.tick_type(kind, 2).unwrap();
        assert_eq!((batch.visited, batch.fired), (1, 1));
        assert_eq!(
            rt.inspect(&format!("{kind}/t/b")).unwrap().unwrap()["n"],
            100
        );
    }
}

#[test]
fn wake_state_reports_one_consistent_head() {
    let dir = tempdir().unwrap();
    let rt = worker(&dir.path().join("a.sqlite"));
    rt.send("counter/acme/p", "e1", json!({"pending": true, "alarm": 7}))
        .unwrap();
    let w = rt.wake_state("counter/acme/p").unwrap().unwrap();
    assert_eq!(
        w,
        json!({"revision": 1, "pending": {"why": "test"}, "next_alarm": 7})
    );
}

fn local_copies(authority: &std::path::Path) -> usize {
    let root = std::path::PathBuf::from(format!("{}.objects", authority.display()));
    let Ok(dirs) = std::fs::read_dir(root) else {
        return 0;
    };
    dirs.flatten()
        .filter_map(|d| std::fs::read_dir(d.path()).ok())
        .flatten()
        .flatten()
        .filter(|f| f.file_name().to_string_lossy().ends_with(".sqlite"))
        .count()
}

#[test]
fn object_cache_eviction_is_bounded_and_keeps_state() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    let mut cfg = config();
    cfg.limits = Limits {
        max_cached_objects: 4,
        ..Limits::default()
    };
    let rt = worker_with(&path, cfg).unwrap();
    for round in 1..=3 {
        for i in 0..40 {
            let r = rt
                .send(
                    &format!("counter/t/k{i}"),
                    &format!("e{round}"),
                    json!({"add": 1}),
                )
                .unwrap();
            assert_eq!(r["reply"]["n"], round);
            assert!(
                local_copies(&path) <= 4,
                "local copies bounded by cache size"
            );
        }
    }
}

/// The count limit alone would let these hold about 12 MiB.
#[test]
fn warm_copies_stay_within_the_byte_budget() {
    const BUDGET: usize = 2 * 1024 * 1024;
    let dir = tempdir().unwrap();
    let mut cfg = config();
    cfg.limits.max_cached_bytes = BUDGET;
    let rt = worker_with(&dir.path().join("a.sqlite"), cfg).unwrap();
    let key = |i| format!("counter/t/k{i}");
    for i in 0..40 {
        rt.send(&key(i), "e1", json!({"add": 1, "blob": 300_000}))
            .unwrap();
        assert!(rt.cached_bytes() <= BUDGET, "{} bytes", rt.cached_bytes());
    }
    assert!(rt.cached_bytes() > 300_000, "recent copies stay warm");
    // Dropped copies reload with their state, by read and by turn.
    for i in 0..40 {
        assert_eq!(rt.inspect(&key(i)).unwrap().unwrap()["n"], 1);
        let r = rt.send(&key(i), "e2", json!({"add": 1})).unwrap();
        assert_eq!((&r["revision"], &r["reply"]["n"]), (&json!(2), &json!(2)));
        assert!(rt.cached_bytes() <= BUDGET, "{} bytes", rt.cached_bytes());
    }
}

#[test]
fn concurrent_turns_survive_a_tiny_byte_budget() {
    let dir = tempdir().unwrap();
    let mut cfg = config();
    cfg.limits.max_cached_bytes = 64 * 1024;
    let rt = Arc::new(worker_with(&dir.path().join("a.sqlite"), cfg).unwrap());
    let threads: Vec<_> = (0..8)
        .map(|t| {
            let rt = rt.clone();
            std::thread::spawn(move || {
                for i in 0..40 {
                    let key = format!("counter/t/k{}", (i + t) % 6);
                    rt.send(&key, &format!("t{t}-{i}"), json!({"add": 1}))
                        .unwrap();
                    rt.inspect(&key).unwrap();
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let total: i64 = (0..6)
        .map(|i| {
            let view = rt.inspect(&format!("counter/t/k{i}")).unwrap().unwrap();
            view["n"].as_i64().unwrap()
        })
        .sum();
    assert_eq!(total, 8 * 40);
    assert!(rt.cached_bytes() <= 64 * 1024);
}

#[test]
fn concurrent_turns_under_eviction_pressure() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    let mut cfg = config();
    cfg.limits = Limits {
        max_cached_objects: 16,
        ..Limits::default()
    };
    let rt = Arc::new(worker_with(&path, cfg).unwrap());
    let threads: Vec<_> = (0..8)
        .map(|t| {
            let rt = rt.clone();
            std::thread::spawn(move || {
                for i in 0..60 {
                    // Overlapping keys across threads plus a hot shared key.
                    let key = if i % 3 == 0 {
                        "counter/t/hot".to_owned()
                    } else {
                        format!("counter/t/k{}", (i + t) % 24)
                    };
                    loop {
                        match rt.send(&key, &format!("t{t}-{i}"), json!({"add": 1})) {
                            Ok(_) => break,
                            Err(Error::Overloaded(_)) => std::thread::yield_now(),
                            Err(e) => panic!("{key}: {e}"),
                        }
                    }
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let total: i64 = std::iter::once("counter/t/hot".to_owned())
        .chain((0..24).map(|i| format!("counter/t/k{i}")))
        .map(|k| {
            rt.inspect(&k)
                .unwrap()
                .map_or(0, |v| v["n"].as_i64().unwrap())
        })
        .sum();
    assert_eq!(total, 8 * 60, "every applied turn is in a published head");
    assert!(local_copies(&path) <= 16);
}

fn worker_dirs(authority: &std::path::Path) -> usize {
    let root = std::path::PathBuf::from(format!("{}.objects", authority.display()));
    let Ok(dirs) = std::fs::read_dir(root) else {
        return 0;
    };
    dirs.flatten().filter(|d| d.path().is_dir()).count()
}

#[test]
fn shared_worker_is_released_and_reopen_reads_new_authority() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("server.sqlite");
    let rt = Runtime::open_with(&path, config()).unwrap();
    rt.send("counter/t/x", "e1", json!({"add": 5})).unwrap();
    assert_eq!(worker_dirs(&path), 1);
    drop(rt);
    assert_eq!(worker_dirs(&path), 0, "last handle releases worker dir");

    // Replace the authority file while no handle is open.
    for s in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{s}", path.display()));
    }
    let rt = Runtime::open_with(&path, config()).unwrap();
    assert_eq!(rt.inspect("counter/t/x").unwrap(), None);
    rt.send("counter/t/x", "e1", json!({"add": 2})).unwrap();

    // Replace it again while a handle is still alive: a new open must not
    // reuse the worker bound to the unlinked file.
    for s in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{s}", path.display()));
    }
    let fresh = Runtime::open_with(&path, config()).unwrap();
    assert_eq!(fresh.inspect("counter/t/x").unwrap(), None);
    let again = Runtime::open_with(&path, config()).unwrap();
    again.send("counter/t/x", "e9", json!({"add": 1})).unwrap();
    assert_eq!(
        fresh.inspect("counter/t/x").unwrap().unwrap()["n"],
        1,
        "handles share the new worker"
    );
    drop(rt);
}

#[test]
fn commit_metrics_cover_commands_rejections_and_alarms_across_handlers() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("authority.sqlite");
    let rt = Runtime::open_with(&path, config()).unwrap();
    let peer = Runtime::open_with(&path, config()).unwrap();
    let count = |name| {
        peer.commit_metrics()
            .stages
            .into_iter()
            .find(|stage| stage.stage == name)
            .unwrap()
            .count
    };

    rt.send(AP, "request", request(100)).unwrap();
    let first = peer.commit_metrics();
    for stage in first.stages {
        assert_eq!(stage.count, 1, "{}", stage.stage);
        for (bound, count) in regional_runtime::COMMIT_STAGE_BOUNDS_NS
            .into_iter()
            .zip(stage.cumulative_buckets)
        {
            assert_eq!(count, u64::from(stage.nanoseconds_total <= bound));
        }
    }
    assert!(first.snapshot_read_bytes_total > 0);
    assert_eq!(
        first.snapshot_read_bytes_total,
        first.publish_attempt_bytes_total
    );
    assert_eq!(first.restored_bytes_total, 0);

    rt.send(AP, "request", request(100)).unwrap();
    rt.inspect(AP).unwrap();
    assert_eq!(count("local_stage"), 2);
    assert_eq!(count("apply"), 1);
    assert_eq!(count("sqlite_commit"), 1);
    assert_eq!(
        peer.commit_metrics().snapshot_read_bytes_total,
        first.snapshot_read_bytes_total
    );

    assert!(matches!(
        rt.send("counter/acme/test", "reject", json!({"fail": "rejected"})),
        Err(Error::Rejected { .. })
    ));
    assert_eq!(rt.tick(100).unwrap(), 1);
    assert_eq!(count("apply"), 3);
    assert_eq!(count("pending"), 3);
    assert_eq!(count("sqlite_commit"), 3);
    assert_eq!(count("snapshot_read"), 3);
    assert_eq!(count("publish_attempt"), 3);
    assert!(peer.commit_metrics().snapshot_read_bytes_total > first.snapshot_read_bytes_total);

    // v1-specific: the peers above use the SQLite authority directly.
    let cold = Runtime::open_worker(&path, config()).unwrap();
    cold.send(AP, "request", request(100)).unwrap();
    let cold_metrics = cold.commit_metrics();
    assert!(cold_metrics.restored_bytes_total > 0);
    assert_eq!(cold_metrics.snapshot_read_bytes_total, 0);
    assert_eq!(cold_metrics.publish_attempt_bytes_total, 0);
}

#[test]
fn abandoned_worker_directories_are_swept_but_live_ones_kept() {
    let dir = tempdir().unwrap();
    let local = dir.path().join("cache");
    let backend = Arc::new(SqliteAuthority::open(&dir.path().join("a.sqlite"), 1).unwrap());
    let live = Runtime::open_with_backend(backend.clone(), &local, config()).unwrap();
    live.send("counter/acme/live", "e1", json!({"add": 1}))
        .unwrap();
    // A directory left behind by a process killed before cleanup: its
    // owner lock file exists but nobody holds the lock.
    let stale = local.join("w999-0-0");
    std::fs::create_dir_all(&stale).unwrap();
    std::fs::write(stale.join(".owner"), b"").unwrap();
    std::fs::write(stale.join("copy.sqlite"), vec![0u8; 4096]).unwrap();
    let live_dirs = |local: &std::path::Path| {
        std::fs::read_dir(local)
            .unwrap()
            .flatten()
            .filter(|e| e.path().join(".owner").exists())
            .count()
    };
    assert_eq!(live_dirs(&local), 2);
    let second = Runtime::open_with_backend(backend, &local, config()).unwrap();
    assert!(!stale.exists(), "abandoned directory removed");
    assert_eq!(
        live_dirs(&local),
        2,
        "both live workers keep their directories"
    );
    assert_eq!(live.inspect("counter/acme/live").unwrap().unwrap()["n"], 1);
    drop(second);
}
