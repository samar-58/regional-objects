//! The hot owner path: open objects, page capture and pipelined commits.
#![cfg(feature = "replicated-log")]

mod common;

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::config;
use regional_log::{
    AppendReply, AppendRequest, Epoch, MemReplica, Replica, ReplicaError, SealReply, Seq, Stored,
};
use regional_runtime::{Config, Error, LogBackend, Runtime, SqliteAuthority};
use serde_json::json;
use tempfile::{tempdir, TempDir};

const KEY: &str = "counter/acme/hot";

const NORMAL: u8 = 0;
/// Apply appends, then lose the reply.
const LOSE_REPLY: u8 = 1;

/// A replica with a fixed append delay and an injectable lost reply.
struct Wire {
    inner: MemReplica,
    delay: Duration,
    mode: AtomicU8,
}

impl Wire {
    fn new(delay: Duration) -> Arc<Self> {
        Self::with(MemReplica::new(), delay)
    }

    fn with(inner: MemReplica, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner,
            delay,
            mode: AtomicU8::new(NORMAL),
        })
    }
}

impl Replica for Wire {
    fn seal(&self, k: &str, e: Epoch) -> Result<SealReply, ReplicaError> {
        self.inner.seal(k, e)
    }
    fn append(&self, k: &str, r: &AppendRequest) -> Result<AppendReply, ReplicaError> {
        std::thread::sleep(self.delay);
        let reply = self.inner.append(k, r);
        if self.mode.load(Ordering::SeqCst) == LOSE_REPLY {
            return Err(ReplicaError::Unavailable("reply lost".into()));
        }
        reply
    }
    fn read(&self, k: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
        self.inner.read(k, from, max)
    }
    fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
        self.inner.due(now, limit)
    }
    fn hints(&self, keys: &[String]) -> Result<Vec<Option<regional_log::KeyHint>>, ReplicaError> {
        self.inner.hints(keys)
    }
    fn base(&self, k: &str) -> Result<Option<regional_log::Base>, ReplicaError> {
        self.inner.base(k)
    }
    fn install(
        &self,
        k: &str,
        r: &regional_log::InstallRequest,
    ) -> Result<regional_log::InstallReply, ReplicaError> {
        self.inner.install(k, r)
    }
}

struct Cluster {
    dir: TempDir,
    wires: Vec<Arc<Wire>>,
}

impl Cluster {
    fn new(delay: Duration) -> Self {
        Self {
            dir: tempdir().unwrap(),
            wires: (0..3).map(|_| Wire::new(delay)).collect(),
        }
    }

    /// Replicas that fold their committed prefix every `entries` entries.
    fn compacting(entries: u64) -> Self {
        Self {
            dir: tempdir().unwrap(),
            wires: (0..3)
                .map(|_| {
                    Wire::with(
                        MemReplica::with_compaction(entries, usize::MAX),
                        Duration::ZERO,
                    )
                })
                .collect(),
        }
    }

    /// A worker with its own backend, as a separate process would have.
    fn worker_with(&self, cfg: Config) -> Runtime {
        let replicas = self
            .wires
            .iter()
            .map(|w| Arc::clone(w) as Arc<dyn Replica>)
            .collect();
        let epochs =
            Arc::new(SqliteAuthority::open(&self.dir.path().join("epochs.sqlite"), 2).unwrap());
        let backend = Arc::new(LogBackend::with_timeout(
            epochs,
            replicas,
            Duration::from_millis(300),
        ));
        Runtime::open_with_backend(backend, self.dir.path(), cfg).unwrap()
    }

    fn worker(&self) -> Runtime {
        self.worker_with(config())
    }

    fn set_mode(&self, mode: u8) {
        for w in &self.wires {
            w.mode.store(mode, Ordering::SeqCst);
        }
    }
}

fn publishes(rt: &Runtime) -> u64 {
    rt.commit_metrics()
        .stages
        .iter()
        .find(|s| s.stage == "publish")
        .unwrap()
        .count
}

#[test]
fn concurrent_turns_on_one_object_commit_in_groups() {
    let c = Cluster::new(Duration::from_millis(5));
    let rt = Arc::new(c.worker());
    rt.send(KEY, "warm", json!({"add": 0})).unwrap();
    let before = publishes(&rt);
    let handles: Vec<_> = (0..24)
        .map(|i| {
            let rt = Arc::clone(&rt);
            std::thread::spawn(move || {
                rt.send(KEY, &format!("e{i}"), json!({"add": 1})).unwrap()["revision"]
                    .as_i64()
                    .unwrap()
            })
        })
        .collect();
    let mut revisions: Vec<i64> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    revisions.sort();
    assert_eq!(revisions, (2..=25).collect::<Vec<_>>());
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["n"], 24);
    let groups = publishes(&rt) - before;
    assert!(groups < 24, "24 turns published in {groups} groups");

    // A fresh owner recovers every acknowledged turn.
    drop(rt);
    let cold = c.worker();
    assert_eq!(cold.inspect(KEY).unwrap().unwrap()["n"], 24);
    let (fresh, _) = cold.send_fresh(KEY, "e7", json!({"add": 1})).unwrap();
    assert!(!fresh, "replay returns the original receipt");
    assert_eq!(
        cold.send(KEY, "after", json!({"add": 1})).unwrap()["reply"]["n"],
        25
    );
}

#[test]
fn unknown_outcome_is_unconfirmed_and_settles_by_event_id() {
    let c = Cluster::new(Duration::ZERO);
    let rt = c.worker();
    rt.send(KEY, "e1", json!({"add": 1})).unwrap();
    c.set_mode(LOSE_REPLY);
    let e = rt.send(KEY, "e2", json!({"add": 1})).unwrap_err();
    assert!(matches!(e, Error::Unconfirmed { .. }), "{e}");
    c.set_mode(NORMAL);
    // Every replica stored the turn, so recovery adopts it. The retry finds
    // the receipt instead of applying the turn again.
    let (fresh, r) = rt.send_fresh(KEY, "e2", json!({"add": 1})).unwrap();
    assert!(!fresh);
    assert_eq!(r["reply"]["n"], 2);
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["n"], 2);
}

#[test]
fn superseded_owner_retries_its_queued_turns() {
    let c = Cluster::new(Duration::from_millis(2));
    let a = Arc::new(c.worker());
    let b = Arc::new(c.worker());
    let handles: Vec<_> = (0..16)
        .map(|i| {
            let rt = Arc::clone(if i % 2 == 0 { &a } else { &b });
            std::thread::spawn(move || {
                for _ in 0..50 {
                    match rt.send(KEY, &format!("e{i}"), json!({"add": 1})) {
                        Ok(r) => return r["revision"].as_i64().unwrap(),
                        Err(e) if e.retryable() => continue,
                        Err(e) => panic!("{e}"),
                    }
                }
                panic!("no progress for e{i}")
            })
        })
        .collect();
    let mut revisions: Vec<i64> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    revisions.sort();
    revisions.dedup();
    assert_eq!(
        revisions.len(),
        16,
        "every event acknowledged at its own revision"
    );
    assert_eq!(a.inspect(KEY).unwrap().unwrap()["n"], 16);
    assert_eq!(b.inspect(KEY).unwrap().unwrap()["n"], 16);
}

#[test]
fn evicted_objects_reload_from_the_log() {
    let c = Cluster::new(Duration::ZERO);
    let mut cfg = config();
    cfg.limits.max_cached_objects = 2;
    let rt = c.worker_with(cfg);
    for round in 0..3 {
        for k in 0..6 {
            rt.send(
                &format!("counter/acme/k{k}"),
                &format!("r{round}"),
                json!({"add": 1}),
            )
            .unwrap();
        }
    }
    for k in 0..6 {
        assert_eq!(
            rt.inspect(&format!("counter/acme/k{k}")).unwrap().unwrap()["n"],
            3
        );
    }
    let open = std::fs::read_dir(c.dir.path())
        .unwrap()
        .flatten()
        .flat_map(|w| {
            std::fs::read_dir(w.path().join("hot"))
                .into_iter()
                .flatten()
        })
        .flatten()
        .filter(|f| f.file_name().to_string_lossy().ends_with(".sqlite"))
        .count();
    assert!(open <= 3, "{open} local copies open");
}

#[test]
fn a_turn_ships_only_the_pages_it_wrote() {
    let c = Cluster::new(Duration::ZERO);
    let rt = c.worker();
    rt.send(KEY, "big", json!({"blob": 300_000})).unwrap();
    let before = rt.commit_metrics().snapshot_read_bytes_total;
    rt.send(KEY, "small", json!({"add": 1})).unwrap();
    let shipped = rt.commit_metrics().snapshot_read_bytes_total - before;
    assert!(shipped <= 8 * 4096, "small turn shipped {shipped} bytes");
}

#[test]
fn objects_recover_from_a_compacted_base() {
    let c = Cluster::compacting(8);
    let rt = c.worker();
    rt.send(KEY, "big", json!({"blob": 50_000})).unwrap();
    for i in 0..120 {
        rt.send(KEY, &format!("e{i}"), json!({"add": 1, "alarm": 1000 + i}))
            .unwrap();
    }
    for w in &c.wires {
        let (base, tail) = w.inner.snapshot(KEY);
        let base = base.expect("replica compacted");
        assert!(base.pos.seq > 100, "base at {}", base.pos.seq);
        assert!(tail.len() <= 16, "tail of {}", tail.len());
    }
    drop(rt);
    // A cold owner rebuilds the object from a base plus the tail.
    let cold = c.worker();
    assert_eq!(cold.inspect(KEY).unwrap().unwrap()["n"], 120);
    let (fresh, _) = cold
        .send_fresh(KEY, "e5", json!({"add": 1, "alarm": 1005}))
        .unwrap();
    assert!(!fresh, "receipts survive compaction");
    assert_eq!(
        cold.send(KEY, "after", json!({"add": 1})).unwrap()["reply"]["n"],
        121
    );
    assert_eq!(cold.wake_state(KEY).unwrap().unwrap()["next_alarm"], 1119);
}

#[test]
fn an_adopted_receipt_is_committed_before_it_is_returned() {
    let c = Cluster::new(Duration::ZERO);
    let a = c.worker();
    a.send(KEY, "e1", json!({"add": 1})).unwrap();
    // e2 reaches replica 0 only: its outcome is unknown.
    c.wires[1].inner.set_down(true);
    c.wires[2].inner.set_down(true);
    let e = a.send(KEY, "e2", json!({"add": 1})).unwrap_err();
    assert!(matches!(e, Error::Unconfirmed { .. }), "{e}");
    drop(a);
    // A new owner seals {0, 1}, adopts e2 lazily, and the client retries it.
    c.wires[1].inner.set_down(false);
    let b = c.worker();
    let (fresh, r) = b.send_fresh(KEY, "e2", json!({"add": 1})).unwrap();
    assert!(!fresh);
    assert_eq!(r["reply"]["n"], 2);
    drop(b);
    // Having returned e2, the system must keep it, even without replica 0.
    c.wires[0].inner.set_down(true);
    c.wires[2].inner.set_down(false);
    let d = c.worker();
    assert_eq!(
        d.inspect(KEY).unwrap().unwrap()["n"],
        2,
        "returned receipt survived"
    );
    assert!(d.receipt(KEY, "e2").unwrap().is_some());
}
