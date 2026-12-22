//! Warm turns validate the cached revision instead of transferring the head.

mod common;

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

use common::config;
use regional_runtime::{
    Backend, BackendError, BackendResult, Error, Head, HeadCheck, Runtime, SqliteAuthority,
};
use serde_json::json;
use tempfile::tempdir;

/// SQLite authority that counts full loads and revision checks and can fail
/// publication before commit, or lose the reply of one committed publish.
struct Counting {
    inner: SqliteAuthority,
    loads: AtomicUsize,
    checks: AtomicUsize,
    fail_check: AtomicBool,
    drop_publish: AtomicBool,
    lose_reply: AtomicBool,
}

impl Counting {
    fn open(path: &Path) -> Arc<Self> {
        Arc::new(Self {
            inner: SqliteAuthority::open(path, 2).unwrap(),
            loads: AtomicUsize::new(0),
            checks: AtomicUsize::new(0),
            fail_check: AtomicBool::new(false),
            drop_publish: AtomicBool::new(false),
            lose_reply: AtomicBool::new(false),
        })
    }
    /// `(full loads, revision checks)` since the last call.
    fn take(&self) -> (usize, usize) {
        (self.loads.swap(0, Relaxed), self.checks.swap(0, Relaxed))
    }
}

impl Backend for Counting {
    fn acquire(&self, key: &str) -> BackendResult<i64> {
        self.inner.acquire(key)
    }
    fn load(&self, key: &str) -> BackendResult<Option<Head>> {
        self.loads.fetch_add(1, Relaxed);
        self.inner.load(key)
    }
    fn load_changed(&self, key: &str, cached: i64) -> BackendResult<HeadCheck> {
        self.checks.fetch_add(1, Relaxed);
        if self.fail_check.load(Relaxed) {
            return Err(BackendError::Unavailable("injected: revision check".into()));
        }
        self.inner.load_changed(key, cached)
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
        if self.drop_publish.load(Relaxed) {
            return Err(BackendError::Unavailable("injected: before commit".into()));
        }
        let ok = self.inner.publish(key, epoch, prev, snap, due, op)?;
        if self.lose_reply.swap(false, Relaxed) {
            return Err(BackendError::Unavailable("injected: reply lost".into()));
        }
        Ok(ok)
    }
    fn due_keys(&self, now: i64) -> BackendResult<Vec<String>> {
        self.inner.due_keys(now)
    }
}

const KEY: &str = "counter/acme/c";

fn setup() -> (tempfile::TempDir, Arc<Counting>, Runtime) {
    let dir = tempdir().unwrap();
    std::fs::create_dir(dir.path().join("authority")).unwrap();
    let backend = Counting::open(&dir.path().join("authority/a.sqlite"));
    let local = dir.path().join("local");
    let rt = Runtime::open_with_backend(backend.clone(), &local, config()).unwrap();
    (dir, backend, rt)
}

#[test]
fn warm_turns_check_the_revision_without_loading_the_head() {
    let (_dir, backend, rt) = setup();
    let r = rt.send(KEY, "e1", json!({"add": 1})).unwrap();
    assert_eq!(r["revision"], 1);
    assert_eq!(backend.take(), (1, 0), "cold turn loads the head");
    for (i, event) in ["e2", "e3"].iter().enumerate() {
        let (fresh, r) = rt.send_fresh(KEY, event, json!({"add": 1})).unwrap();
        assert!(fresh);
        assert_eq!(r["revision"], i + 2);
        assert_eq!(r["reply"]["n"], i + 2);
    }
    assert_eq!(backend.take(), (0, 2), "warm turns only check");
    // Replay and the missing-key path are unchanged on the warm path.
    let (fresh, r) = rt.send_fresh(KEY, "e2", json!({"add": 1})).unwrap();
    assert!(!fresh);
    assert_eq!(r["revision"], 2);
    assert_eq!(backend.take(), (0, 1));
    // Cached inspection checks its revision. A missing key needs a full lookup.
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["n"], 3);
    assert_eq!(rt.inspect("counter/acme/none").unwrap(), None);
    assert_eq!(backend.take(), (1, 1));
}

#[test]
fn cached_results_still_require_a_successful_revision_check() {
    let (_dir, backend, rt) = setup();
    let receipt = rt.send(KEY, "e1", json!({"add": 1})).unwrap();
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["n"], 1);
    assert_eq!(rt.receipt(KEY, "e1").unwrap(), Some(receipt));
    backend.take();
    backend.fail_check.store(true, Relaxed);
    assert!(matches!(rt.inspect(KEY), Err(Error::Backend { .. })));
    assert!(matches!(rt.receipt(KEY, "e1"), Err(Error::Backend { .. })));
    assert_eq!(backend.take(), (0, 2));
}

#[test]
fn stale_copy_after_takeover_is_replaced_by_the_new_head() {
    let (dir, backend, a) = setup();
    // Same authority as `a`, which wraps the v1 SQLite backend.
    let b = Runtime::open_worker(&dir.path().join("authority/a.sqlite"), config()).unwrap();
    a.send(KEY, "a1", json!({"add": 1})).unwrap();
    b.send(KEY, "b1", json!({"add": 10})).unwrap(); // takes over, advances to 2
    backend.take();
    let r = a.send(KEY, "a2", json!({"add": 1})).unwrap();
    assert_eq!(
        (r["revision"].as_i64(), r["reply"]["n"].as_i64()),
        (Some(3), Some(12))
    );
    // The check returns B's head; publishing on the old epoch is then fenced,
    // so the staged copy is discarded and the retry reloads in full.
    assert_eq!(backend.take(), (1, 1));
    // Owner again: warm.
    a.send(KEY, "a3", json!({"add": 1})).unwrap();
    assert_eq!(backend.take(), (0, 1));
    let (fresh, r) = a.send_fresh(KEY, "b1", json!({"add": 10})).unwrap();
    assert!(!fresh, "B's receipt is visible to the former owner");
    assert_eq!(r["revision"], 2);
    assert_eq!(b.inspect(KEY).unwrap().unwrap()["n"], 13);
}

#[test]
fn missing_local_copy_forces_a_full_load() {
    let (dir, backend, rt) = setup();
    // Exceed ReadCopy::MEMORY_LIMIT (2 MiB) so the local copy is file-backed.
    rt.send(KEY, "e1", json!({"blob": 2_200_000})).unwrap();
    backend.take();
    let mut removed = 0;
    for w in std::fs::read_dir(dir.path().join("local"))
        .unwrap()
        .flatten()
    {
        for f in std::fs::read_dir(w.path()).unwrap().flatten() {
            if f.file_name().to_string_lossy().ends_with(".sqlite") {
                std::fs::remove_file(f.path()).unwrap();
                removed += 1;
            }
        }
    }
    assert!(removed > 0);
    let r = rt.send(KEY, "e2", json!({"add": 1})).unwrap();
    assert_eq!(
        (r["revision"].as_i64(), r["reply"]["n"].as_i64()),
        (Some(2), Some(1))
    );
    assert_eq!(backend.take(), (1, 0));
}

/// Moving a large copy to disk happens after publication, so a full or
/// unwritable disk must not turn an acknowledged change into an error.
#[test]
fn a_failed_local_spill_does_not_fail_a_published_turn() {
    let (dir, backend, rt) = setup();
    rt.send(KEY, "e1", json!({"add": 1})).unwrap();
    let local = dir.path().join("local");
    let worker = std::fs::read_dir(&local)
        .unwrap()
        .flatten()
        .next()
        .unwrap()
        .path();
    let away = local.join("away");
    std::fs::rename(&worker, &away).unwrap();
    backend.take();
    let (fresh, r) = rt
        .send_fresh(KEY, "e2", json!({"add": 1, "blob": 2_200_000}))
        .unwrap();
    assert!(fresh, "observed on the first attempt");
    assert_eq!(r["reply"]["n"], 2);
    assert!(rt.cached_bytes() > 2_200_000, "the copy stays in memory");
    rt.send(KEY, "e3", json!({"add": 1})).unwrap();
    assert_eq!(backend.take(), (0, 2), "and stays warm");
    // The next turn moves it once the disk works again.
    std::fs::rename(&away, &worker).unwrap();
    let r = rt.send(KEY, "e4", json!({"add": 1})).unwrap();
    assert_eq!(r["reply"]["n"], 4);
    assert_eq!(rt.cached_bytes(), 0);
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["n"], 4);
}

#[test]
fn unconfirmed_local_turn_is_never_trusted() {
    let (_dir, backend, rt) = setup();
    rt.send(KEY, "e1", json!({"add": 1})).unwrap();
    backend.drop_publish.store(true, Relaxed);
    let e = rt.send(KEY, "e2", json!({"add": 10})).unwrap_err();
    assert!(matches!(e, Error::Unconfirmed { .. }), "{e}");
    let metrics = rt.commit_metrics();
    let count = |name| {
        metrics
            .stages
            .iter()
            .find(|stage| stage.stage == name)
            .unwrap()
            .count
    };
    assert_eq!(count("sqlite_commit"), 2);
    assert_eq!(count("publish"), 2);
    assert_eq!(count("publish_attempt"), 5);
    assert!(metrics.publish_attempt_bytes_total > metrics.snapshot_read_bytes_total);
    backend.drop_publish.store(false, Relaxed);
    backend.take();
    let (fresh, r) = rt.send_fresh(KEY, "e3", json!({"add": 100})).unwrap();
    assert!(fresh);
    assert_eq!(r["reply"]["n"], 101, "staged e2 discarded");
    assert_eq!(r["revision"], 2);
    assert_eq!(backend.take(), (1, 0), "restored from the authority");
}

#[test]
fn copy_confirmed_after_a_lost_reply_stays_warm() {
    let (_dir, backend, rt) = setup();
    rt.send(KEY, "e1", json!({"add": 1})).unwrap();
    backend.lose_reply.store(true, Relaxed);
    let (fresh, r) = rt.send_fresh(KEY, "e2", json!({"add": 1})).unwrap();
    assert!(!fresh, "confirmed only after uncertainty");
    assert_eq!(r["revision"], 2);
    backend.take();
    let (fresh, r) = rt.send_fresh(KEY, "e3", json!({"add": 1})).unwrap();
    assert!(fresh);
    assert_eq!(
        (r["revision"].as_i64(), r["reply"]["n"].as_i64()),
        (Some(3), Some(3))
    );
    assert_eq!(backend.take(), (0, 1));
}

#[test]
fn default_load_changed_compares_the_full_head() {
    let head = Some((2, b"s".to_vec(), None));
    assert_eq!(HeadCheck::compare(None, 0), HeadCheck::Unchanged);
    assert_eq!(HeadCheck::compare(head.clone(), 2), HeadCheck::Unchanged);
    assert_eq!(
        HeadCheck::compare(head.clone(), 1),
        HeadCheck::Changed(head)
    );
    assert_eq!(HeadCheck::compare(None, 1), HeadCheck::Changed(None));
}

#[cfg(feature = "regional-store")]
#[test]
fn regional_warm_turns_skip_snapshot_gets() {
    use object_store::memory::InMemory;
    use regional_runtime::RegionalStoreBackend;
    use regional_store::RegionalStore;

    let dir = tempdir().unwrap();
    let store = RegionalStore::new(Arc::new(InMemory::new()), "beta").unwrap();
    let backend = Arc::new(RegionalStoreBackend::new(store.clone(), 2, 16).unwrap());
    let a = Runtime::open_with_backend(backend.clone(), dir.path(), config()).unwrap();
    let b = Runtime::open_with_backend(backend, dir.path(), config()).unwrap();
    a.send(KEY, "e1", json!({"add": 1})).unwrap();
    let reads = store.snapshot_reads();
    for (i, event) in ["e2", "e3", "e4"].iter().enumerate() {
        let (fresh, r) = a.send_fresh(KEY, event, json!({"add": 1})).unwrap();
        assert!(fresh);
        assert_eq!(r["revision"], i + 2);
    }
    assert!(!a.send_fresh(KEY, "e2", json!({"add": 1})).unwrap().0);
    assert_eq!(
        store.snapshot_reads(),
        reads,
        "warm turns read shard metadata only"
    );
    // Takeover: B restores once; A's stale copy is replaced with B's head.
    b.send(KEY, "b1", json!({"add": 10})).unwrap();
    assert_eq!(store.snapshot_reads(), reads + 1);
    let r = a.send(KEY, "a5", json!({"add": 1})).unwrap();
    assert_eq!(
        (r["revision"].as_i64(), r["reply"]["n"].as_i64()),
        (Some(6), Some(15))
    );
    // Changed check (B's head), then the full reload after A is fenced.
    assert_eq!(store.snapshot_reads(), reads + 3);
    a.send(KEY, "a6", json!({"add": 1})).unwrap();
    assert_eq!(store.snapshot_reads(), reads + 3, "owner again: warm");
    assert_eq!(b.inspect(KEY).unwrap().unwrap()["n"], 16);
}

#[test]
fn operator_evidence_reads_one_committed_head() {
    let (_dir, backend, runtime) = setup();
    runtime
        .send(KEY, "schedule", json!({"alarm": 50, "add": 2}))
        .unwrap();
    backend.take();
    let head = runtime.inspect_evidence(KEY).unwrap().unwrap();
    assert_eq!(backend.take(), (0, 1));
    assert_eq!(head.revision, 1);
    assert_eq!(head.state["n"], 2);
    assert_eq!(head.receipt.unwrap()["event_id"], "schedule");
    assert_eq!(head.next_alarm, Some(50));
    assert!(!head.pending_dispatch);
}

#[cfg(all(feature = "regional-store", feature = "agent"))]
#[test]
fn unchanged_agent_reads_skip_downloads_and_observe_remote_cancellation() {
    use object_store::memory::InMemory;
    use regional_runtime::RegionalStoreBackend;
    use regional_store::RegionalStore;
    use std::time::{Duration, Instant};

    let dir = tempdir().unwrap();
    let store = RegionalStore::new(Arc::new(InMemory::new()), "agent-read-test").unwrap();
    let backend = Arc::new(RegionalStoreBackend::new(store.clone(), 2, 16).unwrap());
    let writer = Runtime::open_with_backend(backend.clone(), dir.path(), config()).unwrap();
    let reader = Runtime::open_with_backend(backend, dir.path(), config()).unwrap();
    let key = "agent/acme/review";
    writer
        .send(
            key,
            "start1",
            json!({"op":"start","run_id":"r","prompt":"review"}),
        )
        .unwrap();
    writer
        .send(key, "claim1", json!({"op":"claim","call_id":"r:1"}))
        .unwrap();
    let before = store.snapshot_reads();
    assert_eq!(
        reader.inspect(key).unwrap().unwrap()["calls"][0]["status"],
        "started"
    );
    for _ in 0..20 {
        assert_eq!(
            reader.inspect(key).unwrap().unwrap()["calls"][0]["status"],
            "started"
        );
    }
    let receipt = reader.receipt(key, "claim1").unwrap().unwrap();
    assert_eq!(reader.events(key, 0, 10).unwrap().unwrap().len(), 2);
    assert_eq!(reader.wake_state(key).unwrap().unwrap()["revision"], 2);
    assert_eq!(
        reader
            .inspect_evidence(key)
            .unwrap()
            .unwrap()
            .receipt
            .unwrap(),
        receipt
    );
    assert_eq!(
        store.snapshot_reads() - before,
        1,
        "only cold inspection fetches the snapshot"
    );
    writer
        .send(key, "cancel1", json!({"op":"cancel","run_id":"r"}))
        .unwrap();
    let cancelled_at = Instant::now();
    assert_eq!(
        reader.inspect(key).unwrap().unwrap()["runs"][0]["status"],
        "cancelled"
    );
    assert!(cancelled_at.elapsed() < Duration::from_secs(1));
    let head = reader.inspect_evidence(key).unwrap().unwrap();
    assert_eq!(head.revision, 3);
    assert_eq!(head.receipt.unwrap()["event_id"], "cancel1");
    assert_eq!(
        store.snapshot_reads() - before,
        2,
        "changed revision fetched once"
    );
}

#[cfg(feature = "agent")]
#[test]
fn agent_run_inspection_reads_the_published_head_once_even_when_absent() {
    let (_dir, backend, rt) = setup();
    let key = "agent/acme/job";
    assert_eq!(rt.inspect_agent_run(key, "r").unwrap(), None);
    assert_eq!(backend.take(), (1, 0));

    rt.send(
        key,
        "start",
        json!({"op":"start","run_id":"r","prompt":"test"}),
    )
    .unwrap();
    backend.take();
    assert_eq!(rt.inspect_agent_run(key, "missing").unwrap(), None);
    assert_eq!(backend.take(), (0, 1));
    assert_eq!(
        rt.inspect_agent_run(key, "r").unwrap().unwrap()["run_id"],
        "r"
    );
    assert_eq!(backend.take(), (0, 1));
}

/// Driver topology: the worker that claimed a model call polls the published
/// head (as the driver's `stop` callback does every 100 ms while a provider
/// request is in flight) and a different worker cancels the run.
#[cfg(all(feature = "regional-store", feature = "agent"))]
#[test]
fn claim_owner_model_poll_checks_revision_and_sees_cross_owner_cancel() {
    use object_store::memory::InMemory;
    use regional_runtime::RegionalStoreBackend;
    use regional_store::RegionalStore;

    struct Counted {
        inner: RegionalStoreBackend,
        loads: AtomicUsize,
        checks: AtomicUsize,
    }
    impl Counted {
        fn take(&self) -> (usize, usize) {
            (self.loads.swap(0, Relaxed), self.checks.swap(0, Relaxed))
        }
    }
    impl Backend for Counted {
        fn acquire(&self, key: &str) -> BackendResult<i64> {
            self.inner.acquire(key)
        }
        fn load(&self, key: &str) -> BackendResult<Option<Head>> {
            self.loads.fetch_add(1, Relaxed);
            self.inner.load(key)
        }
        fn load_changed(&self, key: &str, cached: i64) -> BackendResult<HeadCheck> {
            self.checks.fetch_add(1, Relaxed);
            self.inner.load_changed(key, cached)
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
            self.inner.publish(key, epoch, prev, snap, due, op)
        }
        fn due_keys(&self, now: i64) -> BackendResult<Vec<String>> {
            self.inner.due_keys(now)
        }
    }

    // Same lookup as the driver's stop callback: (run status, call status).
    fn poll(rt: &Runtime, key: &str) -> (String, String) {
        let state = rt.inspect(key).unwrap().unwrap();
        assert_eq!(state["version"], 1);
        let status = |list: &str, field: &str, id: &str| {
            state[list]
                .as_array()
                .unwrap()
                .iter()
                .find(|v| v[field] == id)
                .unwrap()["status"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        (
            status("runs", "run_id", "r"),
            status("calls", "call_id", "r:1"),
        )
    }

    const POLLS: usize = 50; // 5 s of in-flight provider time at 100 ms
    let dir = tempdir().unwrap();
    let store = RegionalStore::new(Arc::new(InMemory::new()), "driver-poll").unwrap();
    let backend = Arc::new(Counted {
        inner: RegionalStoreBackend::new(store.clone(), 2, 16).unwrap(),
        loads: AtomicUsize::new(0),
        checks: AtomicUsize::new(0),
    });
    let driver = Runtime::open_with_backend(backend.clone(), dir.path(), config()).unwrap();
    let api = Runtime::open_with_backend(backend.clone(), dir.path(), config()).unwrap();
    let key = "agent/acme/poll";
    api.send(key, "s1", json!({"op":"start","run_id":"r","prompt":"x"}))
        .unwrap();
    // The driver claims: it becomes owner with a confirmed local copy.
    let (fresh, claim) = driver
        .send_fresh(key, "c1", json!({"op":"claim","call_id":"r:1"}))
        .unwrap();
    assert!(fresh && claim["reply"]["claimed"] == true);
    backend.take();
    let reads = store.snapshot_reads();

    for _ in 0..POLLS {
        assert_eq!(poll(&driver, key), ("active".into(), "started".into()));
    }
    let unchanged = (backend.take(), store.snapshot_reads() - reads);
    eprintln!(
        "unchanged: {POLLS} polls -> (full loads, revision checks) = {:?}, snapshot GETs = {}",
        unchanged.0, unchanged.1
    );
    assert_eq!(
        unchanged,
        ((0, POLLS), 0),
        "unchanged polls only check the revision"
    );

    // Another worker cancels: it acquires a new epoch and publishes revision 3.
    api.send(key, "x1", json!({"op":"cancel","run_id":"r"}))
        .unwrap();
    backend.take();
    let reads = store.snapshot_reads();
    let (run, call) = poll(&driver, key);
    assert_eq!(run, "cancelled", "the next poll observes the cancel");
    assert_eq!(call, "unknown", "the started call becomes unknown");
    let changed = (backend.take(), store.snapshot_reads() - reads);
    for _ in 0..POLLS {
        assert_eq!(poll(&driver, key).0, "cancelled");
    }
    let after = (backend.take(), store.snapshot_reads() - reads);
    eprintln!("cancel poll -> {:?}, snapshot GETs = {}; then {POLLS} polls -> {:?}, snapshot GETs total = {}", changed.0, changed.1, after.0, after.1);
    assert_eq!(
        changed,
        ((0, 1), 1),
        "changed head fetched once via the check"
    );
    assert_eq!(after, ((0, POLLS), 1), "new head is warm again");
}

#[test]
fn inspection_keeps_a_private_revision_while_a_turn_publishes() {
    use regional_runtime::Handler;
    use rusqlite::Transaction;
    use serde_json::Value;
    use std::sync::mpsc;
    use std::sync::Mutex;
    use std::time::Duration;

    struct PausedInspector {
        started: mpsc::Sender<bool>,
        resume: Mutex<mpsc::Receiver<()>>,
    }

    impl Handler for PausedInspector {
        fn apply(&self, tx: &Transaction<'_>, cmd: &Value) -> Result<Value, String> {
            common::Counter.apply(tx, cmd)
        }

        fn inspect(&self, tx: &Transaction<'_>) -> Result<Value, String> {
            self.started
                .send(tx.path().unwrap_or_default().is_empty())
                .unwrap();
            self.resume
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            // A temporary write must be possible, but never reach a later turn.
            common::Counter.apply(tx, &json!({"add": 100}))
        }
    }

    for blob in [0, 3 * 1024 * 1024] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("authority.sqlite");
        let mut cfg = config();
        let (started, ready) = mpsc::channel();
        let (resume, wait) = mpsc::channel();
        cfg.registry
            .register(
                "counter",
                PausedInspector {
                    started,
                    resume: Mutex::new(wait),
                },
            )
            .unwrap();
        let rt = Runtime::open_worker(&path, cfg).unwrap();
        rt.send(KEY, "first", json!({"add": 1, "blob": blob}))
            .unwrap();
        std::thread::scope(|scope| {
            let inspection = scope.spawn(|| rt.inspect_evidence(KEY).unwrap().unwrap());
            let in_memory = ready.recv_timeout(Duration::from_secs(5)).unwrap();
            rt.send(KEY, "second", json!({"add": 1})).unwrap();
            resume.send(()).unwrap();
            let head = inspection.join().unwrap();
            assert_eq!(in_memory, blob == 0);
            assert_eq!(head.revision, 1);
            assert_eq!(head.receipt.unwrap()["event_id"], "first");
            assert_eq!(head.state["n"], 101);
        });
        assert_eq!(
            rt.send(KEY, "third", json!({"add": 1})).unwrap()["reply"]["n"],
            3
        );
        let reader = Runtime::open_worker(&path, config()).unwrap();
        assert_eq!(reader.inspect(KEY).unwrap().unwrap()["n"], 3);
        assert_eq!(
            reader.receipt(KEY, "third").unwrap().unwrap()["revision"],
            3
        );
    }
}

/// Run with cargo test --release -p regional-runtime --features agent --test warm_head bench_snapshot_reads -- --ignored --nocapture
#[test]
#[ignore = "local SQLite latency benchmark"]
fn bench_snapshot_reads() {
    use std::time::Instant;

    fn measure(label: &str, mut read: impl FnMut() -> serde_json::Value) {
        let expected = read();
        let mut samples = Vec::with_capacity(1000);
        for _ in 0..1000 {
            let start = Instant::now();
            let value = read();
            samples.push(start.elapsed().as_nanos());
            assert_eq!(value, expected);
        }
        samples.sort_unstable();
        eprintln!(
            "{label}: p50 {:.2} us, p95 {:.2} us",
            samples[499] as f64 / 1000.0,
            samples[949] as f64 / 1000.0,
        );
    }

    let dir = tempdir().unwrap();
    let path = dir.path().join("authority.sqlite");
    let writer = Runtime::open_worker(&path, config()).unwrap();
    let reader = Runtime::open_worker(&path, config()).unwrap();
    for size in [0, 1024 * 1024] {
        writer
            .send(KEY, &format!("e{size}"), json!({"add": 1, "blob": size}))
            .unwrap();
        measure(&format!("inspect (blob={size})"), || {
            reader.inspect(KEY).unwrap().unwrap()
        });
        measure(&format!("receipt (blob={size})"), || {
            reader.receipt(KEY, "e0").unwrap().unwrap()
        });
    }
    #[cfg(feature = "agent")]
    {
        let key = "agent/acme/poll";
        writer
            .send(
                key,
                "s1",
                json!({"op":"start","run_id":"r","prompt":"review"}),
            )
            .unwrap();
        writer
            .send(key, "c1", json!({"op":"claim","call_id":"r:1"}))
            .unwrap();
        measure("agent poll", || reader.inspect(key).unwrap().unwrap());
        writer
            .send(key, "x1", json!({"op":"cancel","run_id":"r"}))
            .unwrap();
        assert_eq!(
            reader.inspect(key).unwrap().unwrap()["runs"][0]["status"],
            "cancelled"
        );
    }
}
