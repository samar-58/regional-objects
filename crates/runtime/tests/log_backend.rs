//! The v2 commit path: runtime turns on `LogBackend` over three replicas.
#![cfg(feature = "replicated-log")]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{config, log_cluster, log_worker};
use regional_log::{MemReplica, Replica};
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
        .map(|s| s.entry.payload.turn_count() as usize)
        .sum()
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
    // The send returns at a quorum; wait for the straggler before reading
    // replica 0.
    let cluster = log_cluster(&path);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while cluster
        .iter()
        .any(|r| r.entries(KEY) != cluster[0].entries(KEY))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "replicas did not converge"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
    let entries = cluster[0].entries(KEY);
    let last = entries
        .iter()
        .rev()
        .find_map(|s| s.entry.payload.delta().cloned())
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

/// Pending objects sort before every idle alarm. More of them than one scan
/// page must neither hide a due alarm nor drop out of the ready list.
#[test]
fn a_large_backlog_cannot_hide_a_due_alarm() {
    const BACKLOG: usize = 4200;
    let dir = tempdir().unwrap();
    let rt = log_worker(&dir.path().join("epochs.sqlite"));
    for i in 0..BACKLOG {
        rt.send(&format!("counter/acme/p{i}"), "e", json!({"pending": true}))
            .unwrap();
    }
    rt.send(KEY, "e", json!({"alarm": 10})).unwrap();
    assert_eq!(rt.ready("counter").unwrap().len(), BACKLOG);
    assert_eq!(rt.tick(9).unwrap(), 0);
    assert_eq!(rt.tick(10).unwrap(), 1);
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["n"], 100);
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

mod backend_level {
    //! `LogBackend` driven directly, as the hot runtime drives it.

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use regional_log::{
        AppendReply, AppendRequest, Base, Epoch, InstallReply, InstallRequest, KeyHint, MemReplica,
        PageDelta, Replica, ReplicaError, SealReply, Seq, Stored,
    };
    use regional_runtime::{
        Backend, DeltaBackend, HeadCheck, LogBackend, SqliteAuthority, TurnDelta,
    };
    use tempfile::{tempdir, TempDir};

    const K: &str = "counter/acme/cold";

    /// A `MemReplica` that counts seals and hint probes.
    struct Counted {
        inner: MemReplica,
        seals: AtomicUsize,
        hints: AtomicUsize,
        /// Apply appends but lose the reply.
        lose_replies: std::sync::atomic::AtomicBool,
    }

    impl Replica for Counted {
        fn seal(&self, k: &str, e: Epoch) -> Result<SealReply, ReplicaError> {
            self.seals.fetch_add(1, Ordering::SeqCst);
            self.inner.seal(k, e)
        }
        fn append(&self, k: &str, r: &AppendRequest) -> Result<AppendReply, ReplicaError> {
            let reply = self.inner.append(k, r);
            if self.lose_replies.load(Ordering::SeqCst) {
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
        fn install(&self, k: &str, r: &InstallRequest) -> Result<InstallReply, ReplicaError> {
            self.inner.install(k, r)
        }
        fn base(&self, k: &str) -> Result<Option<Base>, ReplicaError> {
            self.inner.base(k)
        }
        fn hints(&self, keys: &[String]) -> Result<Vec<Option<KeyHint>>, ReplicaError> {
            self.hints.fetch_add(1, Ordering::SeqCst);
            self.inner.hints(keys)
        }
    }

    struct Setup {
        dir: TempDir,
        replicas: Vec<Arc<Counted>>,
    }

    impl Setup {
        fn new() -> Self {
            Self {
                dir: tempdir().unwrap(),
                replicas: (0..3)
                    .map(|_| {
                        Arc::new(Counted {
                            inner: MemReplica::new(),
                            seals: AtomicUsize::new(0),
                            hints: AtomicUsize::new(0),
                            lose_replies: Default::default(),
                        })
                    })
                    .collect(),
            }
        }

        /// A backend of its own, like a separate process, on shared replicas
        /// and a shared epoch authority.
        fn backend(&self) -> LogBackend {
            let replicas = self
                .replicas
                .iter()
                .map(|r| Arc::clone(r) as Arc<dyn Replica>)
                .collect();
            let epochs =
                Arc::new(SqliteAuthority::open(&self.dir.path().join("epochs.sqlite"), 2).unwrap());
            LogBackend::with_timeout(epochs, replicas, Duration::from_millis(500))
        }

        fn seals(&self) -> usize {
            self.replicas
                .iter()
                .map(|r| r.seals.load(Ordering::SeqCst))
                .sum()
        }

        fn hints(&self) -> usize {
            self.replicas
                .iter()
                .map(|r| r.hints.load(Ordering::SeqCst))
                .sum()
        }

        fn entries(&self) -> Vec<usize> {
            self.replicas
                .iter()
                .map(|r| r.inner.entries(K).len())
                .collect()
        }

        fn promised(&self) -> Vec<Epoch> {
            self.replicas.iter().map(|r| r.inner.promised(K)).collect()
        }

        /// Wait until every replica holds the same log, and in-flight calls
        /// to the straggler have finished, before sampling counters.
        fn settle(&self) {
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            loop {
                let logs: Vec<_> = self.replicas.iter().map(|r| r.inner.entries(K)).collect();
                if logs.windows(2).all(|w| w[0] == w[1]) {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "replicas did not settle"
                );
                std::thread::sleep(Duration::from_millis(2));
            }
            std::thread::sleep(Duration::from_millis(30));
        }

        fn set_down(&self, i: usize, down: bool) {
            self.replicas[i].inner.set_down(down);
        }
    }

    /// A turn that rewrites page `pgno` of a `pages`-page image with `tag`.
    fn turn(pgno: u32, pages: u32, page_size: u32, tag: u8) -> TurnDelta {
        TurnDelta {
            delta: PageDelta {
                page_size,
                db_pages: pages,
                pages: vec![(pgno, vec![tag; page_size as usize])],
            },
            due: Some(i64::from(tag)),
        }
    }

    fn image(turns: &[TurnDelta]) -> Vec<u8> {
        let mut img = Vec::new();
        for t in turns {
            regional_log::apply_delta(&mut img, &t.delta).unwrap();
        }
        img
    }

    /// Publish `turns` one group at a time under a fresh acquisition.
    fn publish_all(b: &LogBackend, turns: &[TurnDelta]) -> i64 {
        let epoch = b.acquire(K).unwrap();
        let start = match b.turn_load(K).unwrap() {
            Some((rev, _, _)) => rev,
            None => 0,
        };
        for (rev, t) in (start..).zip(turns) {
            assert!(b
                .publish_turns(K, epoch, rev, std::slice::from_ref(t))
                .unwrap());
        }
        epoch
    }

    fn check_reloads_without_takeover(page_size: u32, count: u8) {
        let s = Setup::new();
        let b = s.backend();
        let turns: Vec<TurnDelta> = (1..=count)
            .map(|t| turn(u32::from(t % 4) + 1, 4, page_size, t))
            .collect();
        let epoch = publish_all(&b, &turns);
        let expected = (i64::from(count), image(&turns), Some(i64::from(count)));
        s.settle();
        let (seals, entries, promised) = (s.seals(), s.entries(), s.promised());

        // The runtime evicted the object and loads it again for a turn.
        assert_eq!(b.acquire(K).unwrap(), epoch, "still the owner");
        assert_eq!(b.turn_load(K).unwrap(), Some(expected.clone()));
        // And again: the image was handed over, so it is rebuilt once more.
        assert_eq!(b.turn_load(K).unwrap(), Some(expected.clone()));
        assert_eq!(s.seals(), seals, "turn loads seal nothing");
        // A read is linearizable: one barrier, but no takeover either.
        assert_eq!(b.load(K).unwrap(), Some(expected.clone()));
        s.settle();
        assert_eq!(s.seals() - seals, 3, "one read barrier");
        assert_eq!(
            b.load_changed(K, 0).unwrap(),
            HeadCheck::Changed(Some(expected.clone()))
        );
        assert_eq!(
            b.load_changed(K, i64::from(count)).unwrap(),
            HeadCheck::Unchanged
        );
        assert_eq!(s.entries(), entries, "no EpochStart was appended");
        assert_eq!(s.promised(), promised, "no epoch was taken");
        // Publication continues on the same leader.
        let next = turn(1, 4, page_size, 200);
        assert!(b
            .publish_turns(K, epoch, i64::from(count), std::slice::from_ref(&next))
            .unwrap());
        let mut all = turns.clone();
        all.push(next);
        assert_eq!(
            b.turn_load(K).unwrap(),
            Some((i64::from(count) + 1, image(&all), Some(200)))
        );
    }

    #[test]
    fn reloading_a_small_owned_key_rebuilds_it_from_leader_memory() {
        check_reloads_without_takeover(512, 6);
    }

    #[test]
    fn reloading_a_large_owned_key_rebuilds_it_from_one_replica() {
        // 64 KiB pages: the history exceeds the leader's byte floor, so the
        // tail is trimmed and the image comes from a replica.
        check_reloads_without_takeover(65536, 12);
    }

    #[test]
    fn a_superseded_owner_cannot_publish_or_read_its_stale_image() {
        for page_size in [512u32, 65536] {
            let s = Setup::new();
            let a = s.backend();
            let mine: Vec<TurnDelta> = (1..=6).map(|t| turn(1, 2, page_size, t)).collect();
            let epoch_a = publish_all(&a, &mine);

            // Another process takes over and publishes.
            let b = s.backend();
            let epoch_b = b.acquire(K).unwrap();
            assert!(epoch_b > epoch_a);
            let (rev, img, _) = b.turn_load(K).unwrap().unwrap();
            assert_eq!(rev, 6);
            assert_eq!(img, image(&mine));
            let theirs = turn(2, 2, page_size, 77);
            assert!(b
                .publish_turns(K, epoch_b, 6, std::slice::from_ref(&theirs))
                .unwrap());
            let mut all = mine.clone();
            all.push(theirs);

            // The old owner may stage on its own state (turn loads are not
            // linearizable), but publication is fenced.
            let (stale_rev, _, _) = a.turn_load(K).unwrap().unwrap();
            assert_eq!(stale_rev, 6);
            assert!(!a
                .publish_turns(K, epoch_a, 6, &[turn(1, 2, page_size, 99)])
                .unwrap());
            // A read is linearizable and sees the new owner's turn.
            let fresh = s.backend();
            assert_eq!(fresh.load(K).unwrap(), Some((7, image(&all), Some(77))));
            let (seals_before, promised) = (s.seals(), s.promised());
            // A has dropped its fenced leader: its read recovers.
            assert_eq!(a.load(K).unwrap(), Some((7, image(&all), Some(77))));
            assert!(s.seals() > seals_before);
            assert!(s.promised().iter().zip(&promised).all(|(n, o)| n >= o));
        }
    }

    #[test]
    fn a_read_of_an_unowned_key_probes_once() {
        let s = Setup::new();
        let a = s.backend();
        let turns: Vec<TurnDelta> = (1..=3).map(|t| turn(1, 1, 512, t)).collect();
        publish_all(&a, &turns);
        let b = s.backend();
        let before = s.hints();
        assert_eq!(b.load(K).unwrap(), Some((3, image(&turns), Some(3))));
        let probes = s.hints() - before;
        assert!(
            (2..=3).contains(&probes),
            "one committed-empty probe (2 or 3 replies), got {probes} hint calls"
        );
        // An absent key still answers from the probe alone.
        let before = (s.hints(), s.seals());
        assert_eq!(b.load("counter/acme/absent").unwrap(), None);
        assert!(s.hints() > before.0);
        assert_eq!(s.seals(), before.1, "no ownership for an absent key");
    }

    /// A page image whose first page carries a SQLite page-size header, so
    /// snapshot publication accepts it.
    fn snapshot(tag: u8) -> Vec<u8> {
        let mut page = vec![tag; 512];
        page[16..18].copy_from_slice(&512u16.to_be_bytes());
        page
    }

    /// Q writes turn X to replica 0 only and fails. Returns X.
    fn minority_turn(s: &Setup, t1: &TurnDelta) -> TurnDelta {
        let p = s.backend();
        publish_all(&p, std::slice::from_ref(t1));
        s.settle();
        let q = s.backend();
        let eq = q.acquire(K).unwrap();
        assert_eq!(q.turn_load(K).unwrap().unwrap().0, 1);
        let x = turn(1, 1, 512, 0xAA);
        s.set_down(1, true);
        s.set_down(2, true);
        assert!(q.publish_turns(K, eq, 1, std::slice::from_ref(&x)).is_err());
        s.set_down(1, false);
        s.set_down(2, false);
        x
    }

    /// Review finding: two histories with the same turn count. A lazy owner
    /// that adopted a minority-only turn X settles it before handing it
    /// out, so no later owner can replace X with another turn at the same
    /// revision while a caller holds it.
    #[test]
    fn an_adopted_turn_is_committed_before_it_is_handed_out() {
        let s = Setup::new();
        let t1 = turn(1, 1, 512, 1);
        let x = minority_turn(&s, &t1);
        // A seals {0, 1} lazily and adopts X.
        s.set_down(2, true);
        let a = s.backend();
        a.acquire(K).unwrap();
        let held = a.turn_load(K).unwrap().unwrap();
        assert_eq!(held, (2, image(&[t1.clone(), x.clone()]), Some(0xAA)));
        s.set_down(2, false);
        // Any later owner, even one that never reaches replica 0, sees X.
        s.set_down(0, true);
        let b = s.backend();
        assert_eq!(b.load(K).unwrap(), Some(held.clone()));
        let eb = b.acquire(K).unwrap();
        b.turn_load(K).unwrap();
        let y = turn(1, 1, 512, 0xBB);
        assert!(b.publish_turns(K, eb, 2, std::slice::from_ref(&y)).unwrap());
        s.set_down(0, false);
        // A's caller holds revision 2, which is the committed state there,
        // and learns that the head moved on.
        assert_eq!(
            a.load_changed(K, 2).unwrap(),
            HeadCheck::Changed(Some((3, image(&[t1, x, y]), Some(0xBB))))
        );
    }

    /// If another owner replaces the adopted turn before the lazy owner hands
    /// it out, settling is fenced and the caller gets the replacement: X is
    /// never exposed, so a second caller of the same backend cannot vouch
    /// for it either.
    #[test]
    fn an_adopted_turn_replaced_before_hand_out_is_never_exposed() {
        let s = Setup::new();
        let t1 = turn(1, 1, 512, 1);
        let x = minority_turn(&s, &t1);
        s.set_down(2, true);
        let a = s.backend();
        let ea = a.acquire(K).unwrap();
        s.set_down(2, false);
        // B seals {1, 2}, never sees X, and commits Y at revision 2.
        s.set_down(0, true);
        let b = s.backend();
        let eb = b.acquire(K).unwrap();
        assert_eq!(b.turn_load(K).unwrap().unwrap().0, 1);
        let y = turn(1, 1, 512, 0xBB);
        assert!(b.publish_turns(K, eb, 1, std::slice::from_ref(&y)).unwrap());
        s.set_down(0, false);
        let committed = (2, image(&[t1.clone(), y.clone()]), Some(0xBB));
        assert_ne!(committed.1, image(&[t1.clone(), x]));
        // A's turn load settles, is fenced, recovers, and hands out Y.
        assert_eq!(a.turn_load(K).unwrap(), Some(committed.clone()));
        assert_eq!(a.load_changed(K, 2).unwrap(), HeadCheck::Unchanged);
        // Publication at revision 2 now builds on Y, which the caller holds.
        let z = turn(1, 1, 512, 0xCC);
        let epoch = a.acquire(K).unwrap();
        assert!(epoch > ea);
        assert!(a
            .publish_turns(K, epoch, 2, std::slice::from_ref(&z))
            .unwrap());
        assert_eq!(
            s.backend().load(K).unwrap(),
            Some((3, image(&[t1, y, z]), Some(0xCC)))
        );
        // Snapshot publication at a stale revision is refused as well.
        assert!(!a.publish(K, epoch, 2, &snapshot(0xDD), None, "op").unwrap());
    }

    /// A head check that reports a change hands out the new head, so it is
    /// settled too, even when the caller uses it directly.
    #[test]
    fn a_changed_head_from_a_lazy_takeover_is_committed() {
        let s = Setup::new();
        let t1 = turn(1, 1, 512, 1);
        let p = s.backend();
        let ep = publish_all(&p, std::slice::from_ref(&t1));
        s.settle();
        // P's append of X reaches replica 0 only; P's leader is poisoned.
        let x = turn(1, 1, 512, 0xAA);
        s.set_down(1, true);
        s.set_down(2, true);
        assert!(p.publish_turns(K, ep, 1, std::slice::from_ref(&x)).is_err());
        s.set_down(1, false);
        // P recovers lazily from {0, 1}, adopting X; its caller holds 1.
        let head = match p.turn_head(K, 1).unwrap() {
            HeadCheck::Changed(head) => head,
            HeadCheck::Unchanged => panic!("X was adopted at revision 2"),
        };
        let held = (2, image(&[t1, x]), Some(0xAA));
        assert_eq!(head, Some(held.clone()));
        s.set_down(2, false);
        // X is committed: an owner that cannot reach replica 0 still has it.
        s.set_down(0, true);
        assert_eq!(s.backend().load(K).unwrap(), Some(held));
        s.set_down(0, false);
    }

    /// Review finding: a hung image source must not use up the whole
    /// deadline before a healthy replica is tried.
    #[test]
    fn a_hung_replica_does_not_block_rebuilding_the_image() {
        use std::sync::atomic::AtomicBool;

        struct Stall {
            inner: MemReplica,
            stall: AtomicBool,
        }
        impl Replica for Stall {
            fn seal(&self, k: &str, e: Epoch) -> Result<SealReply, ReplicaError> {
                self.inner.seal(k, e)
            }
            fn append(&self, k: &str, r: &AppendRequest) -> Result<AppendReply, ReplicaError> {
                self.inner.append(k, r)
            }
            fn read(&self, k: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
                if self.stall.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_secs(3));
                }
                self.inner.read(k, from, max)
            }
            fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
                self.inner.due(now, limit)
            }
            fn base(&self, k: &str) -> Result<Option<Base>, ReplicaError> {
                if self.stall.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_secs(3));
                }
                self.inner.base(k)
            }
        }

        let dir = tempdir().unwrap();
        let stalls: Vec<Arc<Stall>> = (0..3)
            .map(|_| {
                Arc::new(Stall {
                    inner: MemReplica::new(),
                    stall: AtomicBool::new(false),
                })
            })
            .collect();
        let replicas = stalls
            .iter()
            .map(|r| Arc::clone(r) as Arc<dyn Replica>)
            .collect();
        let epochs = Arc::new(SqliteAuthority::open(&dir.path().join("e.sqlite"), 2).unwrap());
        let b = LogBackend::with_timeout(epochs, replicas, Duration::from_millis(900));
        // 64 KiB pages: the leader trims its tail, so the image needs a replica.
        let turns: Vec<TurnDelta> = (1..=8).map(|t| turn(1, 1, 65536, t)).collect();
        publish_all(&b, &turns);
        std::thread::sleep(Duration::from_millis(50));
        stalls[0].stall.store(true, Ordering::SeqCst);
        let start = std::time::Instant::now();
        let epochs_before = b.acquire(K).unwrap();
        assert_eq!(b.turn_load(K).unwrap(), Some((8, image(&turns), Some(8))));
        assert!(
            start.elapsed() < Duration::from_millis(900),
            "{:?}",
            start.elapsed()
        );
        assert_eq!(
            b.acquire(K).unwrap(),
            epochs_before,
            "rebuilt without a takeover"
        );
        stalls[0].stall.store(false, Ordering::SeqCst);
    }

    /// Review finding: uniformly slow replicas must still serve the image
    /// before the deadline; starting the next source must not discard the
    /// earlier request.
    #[test]
    fn uniformly_slow_replicas_still_serve_the_image() {
        use std::sync::atomic::AtomicBool;

        struct Slow {
            inner: MemReplica,
            slow: AtomicBool,
        }
        impl Slow {
            fn wait(&self) {
                if self.slow.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(250));
                }
            }
        }
        impl Replica for Slow {
            fn seal(&self, k: &str, e: Epoch) -> Result<SealReply, ReplicaError> {
                self.inner.seal(k, e)
            }
            fn append(&self, k: &str, r: &AppendRequest) -> Result<AppendReply, ReplicaError> {
                self.inner.append(k, r)
            }
            fn read(&self, k: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
                self.wait();
                self.inner.read(k, from, max)
            }
            fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
                self.inner.due(now, limit)
            }
            fn base(&self, k: &str) -> Result<Option<Base>, ReplicaError> {
                self.wait();
                self.inner.base(k)
            }
        }

        let dir = tempdir().unwrap();
        let slow: Vec<Arc<Slow>> = (0..3)
            .map(|_| {
                Arc::new(Slow {
                    inner: MemReplica::new(),
                    slow: AtomicBool::new(false),
                })
            })
            .collect();
        let replicas = slow
            .iter()
            .map(|r| Arc::clone(r) as Arc<dyn Replica>)
            .collect();
        let epochs = Arc::new(SqliteAuthority::open(&dir.path().join("e.sqlite"), 2).unwrap());
        let b = LogBackend::with_timeout(epochs, replicas, Duration::from_millis(900));
        let turns: Vec<TurnDelta> = (1..=8).map(|t| turn(1, 1, 65536, t)).collect();
        let epoch = publish_all(&b, &turns);
        std::thread::sleep(Duration::from_millis(50));
        // Every source now needs about 500 ms (base, then tail): more than
        // its 300 ms share, less than the 900 ms deadline.
        for r in &slow {
            r.slow.store(true, Ordering::SeqCst);
        }
        assert_eq!(b.turn_load(K).unwrap(), Some((8, image(&turns), Some(8))));
        assert_eq!(b.acquire(K).unwrap(), epoch, "rebuilt without a takeover");
        for r in &slow {
            r.slow.store(false, Ordering::SeqCst);
        }
    }

    /// Review finding: a lazy owner must not report a conflict from an
    /// adopted turn that does not survive. The caller holds committed
    /// revision 1; the adopted X at revision 2 is lost when the owner is
    /// fenced and recovers without replica 0, so revision 1 is the head and
    /// the publication goes through.
    #[test]
    fn a_conflict_is_decided_on_committed_state() {
        let s = Setup::new();
        let t1 = turn(1, 1, 512, 1);
        let x = minority_turn(&s, &t1);
        s.set_down(2, true);
        let a = s.backend();
        let ea = a.acquire(K).unwrap();
        s.set_down(2, false);
        // B seals {1, 2} only, fencing A without committing anything.
        s.set_down(0, true);
        s.backend().acquire(K).unwrap();
        let z = turn(1, 1, 512, 0xCC);
        // A settles: fenced, it recovers without replica 0 under a newer
        // epoch, so X is gone and revision 1 is the head. A caller still
        // holding A's superseded epoch must re-acquire before publishing.
        assert!(!a.publish_turns(K, ea, 1, std::slice::from_ref(&z)).unwrap());
        // (Inspect replicas directly: a load through another backend would
        // take the key over and fence A again.)
        let turns_on = |i: usize| {
            s.replicas[i]
                .inner
                .entries(K)
                .iter()
                .map(|e| e.entry.payload.turn_count() as usize)
                .sum::<usize>()
        };
        assert_eq!((turns_on(1), turns_on(2)), (1, 1), "nothing published");
        let ea2 = a.acquire(K).unwrap();
        assert!(ea2 > ea);
        assert!(a
            .publish_turns(K, ea2, 1, std::slice::from_ref(&z))
            .unwrap());
        assert_eq!(
            s.backend().load(K).unwrap(),
            Some((2, image(&[t1.clone(), z]), Some(0xCC)))
        );
        s.set_down(0, false);
        // Had X survived (committed by the settle), the answer is a conflict.
        let s = Setup::new();
        let x2 = minority_turn(&s, &t1);
        assert_eq!(x2.delta, x.delta);
        s.set_down(2, true);
        let a = s.backend();
        let ea = a.acquire(K).unwrap();
        assert!(!a.publish_turns(K, ea, 1, &[turn(1, 1, 512, 0xCC)]).unwrap());
        s.set_down(2, false);
        assert_eq!(s.backend().load(K).unwrap().unwrap().0, 2, "X committed");
    }

    /// Snapshot publication is a compare-and-set on the committed revision,
    /// like `SqliteAuthority`. A publication whose replies were lost lands on
    /// a majority; its retry reports `Ok(false)` and the head shows it landed
    /// (what `Runtime::landed` checks). A second caller with identical bytes
    /// is not told it published.
    #[test]
    fn snapshot_publication_is_a_compare_and_set_on_the_committed_revision() {
        let s = Setup::new();
        let a = s.backend();
        let epoch = a.acquire(K).unwrap();
        assert!(a.publish(K, epoch, 0, &snapshot(1), None, "op1").unwrap());
        assert!(!a.publish(K, epoch, 0, &snapshot(1), None, "op1").unwrap());
        for r in &s.replicas {
            r.lose_replies.store(true, Ordering::SeqCst);
        }
        assert!(a
            .publish(K, epoch, 1, &snapshot(2), Some(7), "op2")
            .is_err());
        for r in &s.replicas {
            r.lose_replies.store(false, Ordering::SeqCst);
        }
        // A retry whose recovery fails stays uncertain.
        for i in 0..3 {
            s.set_down(i, true);
        }
        assert!(a
            .publish(K, epoch, 1, &snapshot(2), Some(7), "op2")
            .is_err());
        for i in 0..3 {
            s.set_down(i, false);
        }
        assert!(!a
            .publish(K, epoch, 1, &snapshot(2), Some(7), "op2")
            .unwrap());
        assert_eq!(
            a.load(K).unwrap(),
            Some((2, snapshot(2), Some(7))),
            "landed"
        );
        assert!(!a
            .publish(K, epoch, 1, &snapshot(2), Some(7), "op2")
            .unwrap());
        // A revision that is not the head is stale (the overflow guard is
        // covered in log_backend.rs, where the revision can be forced).
        assert!(!a
            .publish(K, epoch, i64::MAX, &snapshot(3), None, "op3")
            .unwrap());
        // The head moves on through another owner; A sees a stale revision.
        let b = s.backend();
        let eb = b.acquire(K).unwrap();
        assert_eq!(b.load(K).unwrap().unwrap().0, 2);
        assert!(b.publish(K, eb, 2, &snapshot(3), None, "op4").unwrap());
        assert!(!a.publish(K, epoch, 2, &snapshot(9), None, "op5").unwrap());
        assert_eq!(s.backend().load(K).unwrap(), Some((3, snapshot(3), None)));
    }

    /// Review finding: an empty group is acknowledged only after the
    /// replicas confirm no other owner took over.
    #[test]
    fn an_empty_group_after_another_owners_takeover_is_stale() {
        let s = Setup::new();
        let a = s.backend();
        let ea = a.acquire(K).unwrap();
        assert!(a.publish_turns(K, ea, 0, &[turn(1, 1, 512, 1)]).unwrap());
        assert!(a.publish_turns(K, ea, 1, &[]).unwrap());
        let b = s.backend();
        let eb = b.acquire(K).unwrap();
        b.turn_load(K).unwrap();
        assert!(b.publish_turns(K, eb, 1, &[turn(1, 1, 512, 2)]).unwrap());
        // A still believes revision 1 is its head.
        assert!(!a.publish_turns(K, ea, 1, &[]).unwrap());
    }
}
