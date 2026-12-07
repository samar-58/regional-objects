use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use regional_log::{
    apply_delta, chain, fold_base, last_turn_due, materialize, AppendReply, AppendRequest, Base,
    Entry, Epoch, Hash, InstallReply, InstallRequest, KeyHint, Leader, LeaderError, LogPos,
    MemReplica, PageDelta, Payload, Replica, ReplicaError, SealReply, Seq, Stored,
};
use regional_replica::{server, wire, HttpReplica, SqliteConfig, SqliteReplica};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;

const TEST_TOKEN: &str = "test-replica-secret-token-0123456789";

/// Wrapper allowing generic leader tests to simulate replica outages for any
/// `Replica` implementation.
struct ToggleReplica<R> {
    inner: R,
    down: AtomicBool,
}

impl<R> ToggleReplica<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            down: AtomicBool::new(false),
        }
    }

    fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    fn check_up(&self) -> Result<(), ReplicaError> {
        if self.down.load(Ordering::SeqCst) {
            Err(ReplicaError::Unavailable("replica down".into()))
        } else {
            Ok(())
        }
    }
}

impl<R: Replica> Replica for ToggleReplica<R> {
    fn seal(&self, key: &str, epoch: Epoch) -> Result<SealReply, ReplicaError> {
        self.check_up()?;
        self.inner.seal(key, epoch)
    }

    fn append(&self, key: &str, req: &AppendRequest) -> Result<AppendReply, ReplicaError> {
        self.check_up()?;
        self.inner.append(key, req)
    }

    fn read(&self, key: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
        self.check_up()?;
        self.inner.read(key, from, max)
    }

    fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
        self.check_up()?;
        self.inner.due(now, limit)
    }

    fn hints(&self, keys: &[String]) -> Result<Vec<Option<KeyHint>>, ReplicaError> {
        self.check_up()?;
        self.inner.hints(keys)
    }

    fn install(&self, key: &str, req: &InstallRequest) -> Result<InstallReply, ReplicaError> {
        self.check_up()?;
        self.inner.install(key, req)
    }

    fn base(&self, key: &str) -> Result<Option<Base>, ReplicaError> {
        self.check_up()?;
        self.inner.base(key)
    }
}

/// Manages an in-process axum replica server on a background Tokio runtime so
/// blocking `HttpReplica` clients run safely on OS threads.
struct TestServer {
    addr: SocketAddr,
    replica: Arc<SqliteReplica>,
    shutdown: Option<oneshot::Sender<()>>,
    done: Option<std::sync::mpsc::Receiver<()>>,
}

impl TestServer {
    fn start(rt: &Runtime, db_path: &Path, bind_addr: SocketAddr, token: &str) -> Self {
        Self::start_with_config(rt, db_path, bind_addr, token, SqliteConfig::default())
    }

    fn start_with_config(
        rt: &Runtime,
        db_path: &Path,
        bind_addr: SocketAddr,
        token: &str,
        cfg: SqliteConfig,
    ) -> Self {
        let replica =
            Arc::new(SqliteReplica::open_with(db_path, cfg).expect("open sqlite replica"));
        let served = Arc::clone(&replica);
        let token = token.to_owned();
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let (done_tx, done_rx) = std::sync::mpsc::channel();

        rt.spawn(async move {
            let listener = TcpListener::bind(bind_addr).await.expect("bind listener");
            let local_addr = listener.local_addr().expect("local addr");
            let _ = addr_tx.send(local_addr);
            server::serve(listener, served, &token, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("serve replica");
            let _ = done_tx.send(());
        });

        let addr = addr_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("server started");
        Self {
            addr,
            replica,
            shutdown: Some(shutdown_tx),
            done: Some(done_rx),
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn stop(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(rx) = self.done.take() {
            rx.recv_timeout(Duration::from_secs(5))
                .expect("server stopped cleanly");
        }
    }
}

/// Compaction folds run in the background, so a base lands shortly after the
/// append that crossed the threshold. This wrapper waits for every triggered
/// compaction after each append and install, so assertions written for
/// synchronous compaction (as in `MemReplica`) hold for `SqliteReplica` too.
struct Synced {
    inner: Arc<dyn Replica>,
    store: Arc<SqliteReplica>,
}

impl Synced {
    fn direct(store: SqliteReplica) -> Self {
        let store = Arc::new(store);
        Self {
            inner: store.clone(),
            store,
        }
    }

    fn http(client: HttpReplica, srv: &TestServer) -> Self {
        Self {
            inner: Arc::new(client),
            store: Arc::clone(&srv.replica),
        }
    }
}

impl Replica for Synced {
    fn seal(&self, key: &str, epoch: Epoch) -> Result<SealReply, ReplicaError> {
        self.inner.seal(key, epoch)
    }
    fn append(&self, key: &str, req: &AppendRequest) -> Result<AppendReply, ReplicaError> {
        let reply = self.inner.append(key, req);
        self.store.wait_for_compactions();
        reply
    }
    fn install(&self, key: &str, req: &InstallRequest) -> Result<InstallReply, ReplicaError> {
        let reply = self.inner.install(key, req);
        self.store.wait_for_compactions();
        reply
    }
    fn read(&self, key: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
        self.inner.read(key, from, max)
    }
    fn base(&self, key: &str) -> Result<Option<Base>, ReplicaError> {
        self.inner.base(key)
    }
    fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
        self.inner.due(now, limit)
    }
    fn hints(&self, keys: &[String]) -> Result<Vec<Option<KeyHint>>, ReplicaError> {
        self.inner.hints(keys)
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(rx) = self.done.take() {
            let _ = rx.recv_timeout(Duration::from_secs(5));
        }
    }
}

fn bg_runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime")
}

fn start_entry(seq: Seq, epoch: Epoch) -> Entry {
    Entry {
        seq,
        epoch,
        payload: Payload::EpochStart,
    }
}

fn turn_entry(seq: Seq, epoch: Epoch, tag: u8, due: Option<i64>) -> Entry {
    Entry {
        seq,
        epoch,
        payload: Payload::Turn {
            due,
            delta: PageDelta {
                page_size: 512,
                db_pages: 1,
                pages: vec![(1, vec![tag; 512])],
            },
        },
    }
}

fn turn_payload(tag: u8) -> Payload {
    turn_payload_due(tag, None)
}

fn turn_payload_due(tag: u8, due: Option<i64>) -> Payload {
    Payload::Turn {
        due,
        delta: PageDelta {
            page_size: 512,
            db_pages: 1,
            pages: vec![(1, vec![tag; 512])],
        },
    }
}

fn turn_tags(log: &[Stored]) -> Vec<u8> {
    log.iter()
        .filter_map(|s| match &s.entry.payload {
            Payload::Turn { delta, .. } => Some(delta.pages[0].1[0]),
            Payload::EpochStart => None,
        })
        .collect()
}

fn append_req(leader: Epoch, prev: Option<&Stored>, entries: Vec<Entry>) -> AppendRequest {
    append_req_commit(leader, prev, entries, 0)
}

fn append_req_commit(
    leader: Epoch,
    prev: Option<&Stored>,
    entries: Vec<Entry>,
    commit: Seq,
) -> AppendRequest {
    AppendRequest {
        leader_epoch: leader,
        prev_seq: prev.map_or(0, |s| s.entry.seq),
        prev_hash: prev.map_or(Hash::GENESIS, |s| s.hash),
        entries,
        commit,
    }
}

// ============================================================================
// Generic Replica conformance scenarios (mirrors crates/log/src/replica.rs)
// ============================================================================

fn run_replica_conformance<R: Replica>(make: impl Fn(&str) -> R) {
    // 1. fenced_epoch_changes_nothing
    {
        let r = make("fenced");
        assert!(matches!(r.seal("k", 5).unwrap(), SealReply::Sealed { .. }));
        assert_eq!(
            r.append("k", &append_req(4, None, vec![start_entry(1, 4)]))
                .unwrap(),
            AppendReply::Fenced { promised: 5 }
        );
        assert!(r.read("k", 1, 16).unwrap().is_empty());
        assert_eq!(r.seal("k", 4).unwrap(), SealReply::Fenced { promised: 5 });
    }

    // 2. duplicate_or_stale_request_never_truncates
    {
        let r = make("dup");
        let first = append_req(1, None, vec![start_entry(1, 1)]);
        assert_eq!(
            r.append("k", &first).unwrap(),
            AppendReply::Ok { matched: 1 }
        );
        let one = r.read("k", 1, 16).unwrap()[0].clone();
        assert_eq!(
            r.append("k", &append_req(1, Some(&one), vec![start_entry(2, 1)]))
                .unwrap(),
            AppendReply::Ok { matched: 2 }
        );
        // The first request arrives again after the second.
        assert_eq!(
            r.append("k", &first).unwrap(),
            AppendReply::Ok { matched: 1 }
        );
        assert_eq!(r.read("k", 1, 16).unwrap().len(), 2);
    }

    // 3. conflicting_suffix_is_replaced
    {
        let r = make("conflict");
        r.append(
            "k",
            &append_req(1, None, vec![start_entry(1, 1), start_entry(2, 1)]),
        )
        .unwrap();
        let one = r.read("k", 1, 16).unwrap()[0].clone();
        assert_eq!(
            r.append("k", &append_req(2, Some(&one), vec![start_entry(2, 2)]))
                .unwrap(),
            AppendReply::Ok { matched: 2 }
        );
        let entries = r.read("k", 1, 16).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].entry.epoch, 2);
        assert_eq!(r.seal("k", 1).unwrap(), SealReply::Fenced { promised: 2 });
    }

    // 4. gap_reports_mismatch_and_keeps_promise
    {
        let r = make("mismatch");
        let ghost = Stored {
            entry: start_entry(3, 1),
            hash: Hash([9; 32]),
        };
        let reply = r
            .append("k", &append_req(3, Some(&ghost), vec![start_entry(4, 3)]))
            .unwrap();
        assert_eq!(reply, AppendReply::Mismatch { last: None });
        assert_eq!(r.seal("k", 2).unwrap(), SealReply::Fenced { promised: 3 });
    }

    // 5. rejects_malformed_requests
    {
        let r = make("malformed");
        assert!(matches!(r.seal("k", 0), Err(ReplicaError::Invalid(_))));
        assert!(matches!(r.read("k", 0, 10), Err(ReplicaError::Invalid(_))));
        assert!(matches!(
            r.append("k", &append_req(1, None, vec![start_entry(2, 1)])),
            Err(ReplicaError::Invalid(_))
        ));
        assert!(matches!(
            r.append("k", &append_req(1, None, vec![start_entry(1, 2)])),
            Err(ReplicaError::Invalid(_))
        ));
        assert!(matches!(
            r.append(
                "k",
                &append_req(2, None, vec![start_entry(1, 2), start_entry(2, 1)])
            ),
            Err(ReplicaError::Invalid(_))
        ));
    }

    // 6. due index: tracking, clearing, preserving across EpochStart, recomputation on truncation
    {
        let r = make("due");
        // Key "b" due at 100, key "a" due at 100, key "c" due at 50.
        r.append(
            "b",
            &append_req(1, None, vec![turn_entry(1, 1, 1, Some(100))]),
        )
        .unwrap();
        r.append(
            "a",
            &append_req(1, None, vec![turn_entry(1, 1, 2, Some(100))]),
        )
        .unwrap();
        r.append(
            "c",
            &append_req(1, None, vec![turn_entry(1, 1, 3, Some(50))]),
        )
        .unwrap();

        assert_eq!(
            r.due(100, 10).unwrap(),
            vec![("c".into(), 50), ("a".into(), 100), ("b".into(), 100)]
        );
        assert_eq!(
            r.due(100, 2).unwrap(),
            vec![("c".into(), 50), ("a".into(), 100)]
        );
        assert_eq!(r.due(49, 10).unwrap(), vec![]);

        // EpochStart after a Turn must keep the Turn's due.
        let c1 = r.read("c", 1, 1).unwrap().pop().unwrap();
        r.append("c", &append_req(2, Some(&c1), vec![start_entry(2, 2)]))
            .unwrap();
        assert_eq!(r.due(50, 10).unwrap(), vec![("c".into(), 50)]);

        // A Turn with due=None clears the key from the due index.
        let c2 = r.read("c", 2, 1).unwrap().pop().unwrap();
        r.append(
            "c",
            &append_req(2, Some(&c2), vec![turn_entry(3, 2, 4, None)]),
        )
        .unwrap();
        assert_eq!(r.due(50, 10).unwrap(), vec![]);

        // Truncating away the due=None turn restores due=50 from seq 1!
        r.append("c", &append_req(3, Some(&c1), vec![start_entry(2, 3)]))
            .unwrap();
        assert_eq!(r.due(50, 10).unwrap(), vec![("c".into(), 50)]);

        // Truncating from seq 1 with EpochStart clears due.
        r.append("c", &append_req(4, None, vec![start_entry(1, 4)]))
            .unwrap();
        assert_eq!(r.due(50, 10).unwrap(), vec![]);
    }

    // 7. read pagination and bounds
    {
        let r = make("read_page");
        let entries: Vec<Entry> = (1..=5).map(|s| turn_entry(s, 1, s as u8, None)).collect();
        r.append("k", &append_req(1, None, entries)).unwrap();
        let first_two = r.read("k", 1, 2).unwrap();
        assert_eq!(first_two.len(), 2);
        assert_eq!(first_two[0].entry.seq, 1);
        assert_eq!(first_two[1].entry.seq, 2);

        let next_three = r.read("k", 3, 10).unwrap();
        assert_eq!(next_three.len(), 3);
        assert_eq!(next_three[0].entry.seq, 3);
        assert_eq!(next_three[2].entry.seq, 5);

        assert!(r.read("k", 6, 10).unwrap().is_empty());
        assert!(r.read("k", 1, 0).unwrap().is_empty());
    }
}

// ============================================================================
// Generic Leader conformance scenarios (mirrors crates/log/src/leader.rs)
// ============================================================================

type ToggleCluster<R> = (Vec<Arc<ToggleReplica<R>>>, Vec<Arc<dyn Replica>>);

fn make_toggle_cluster<R: Replica + 'static>(replicas: Vec<R>) -> ToggleCluster<R> {
    let toggles: Vec<Arc<ToggleReplica<R>>> = replicas
        .into_iter()
        .map(|r| Arc::new(ToggleReplica::new(r)))
        .collect();
    let dynr: Vec<Arc<dyn Replica>> = toggles
        .iter()
        .map(|t| Arc::clone(t) as Arc<dyn Replica>)
        .collect();
    (toggles, dynr)
}

fn run_leader_conformance<R: Replica + 'static>(make_cluster: impl Fn(&str, usize) -> Vec<R>) {
    // 1. commits_on_majority_and_recovers
    {
        let (nodes, reps) = make_toggle_cluster(make_cluster("majority", 3));
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        a.append(turn_payload(1)).unwrap();
        nodes[2].set_down(true);
        a.append(turn_payload(2)).unwrap();
        nodes[2].set_down(false);
        let b = Leader::recover("k", 2, reps).unwrap();
        assert_eq!(turn_tags(b.log()), vec![1, 2]);
        assert!(matches!(
            a.append(turn_payload(3)),
            Err(LeaderError::Fenced { .. })
        ));
    }

    // 2. no_quorum_poisons
    {
        let (nodes, reps) = make_toggle_cluster(make_cluster("poison", 3));
        let mut a = Leader::recover("k", 1, reps).unwrap();
        nodes[1].set_down(true);
        nodes[2].set_down(true);
        assert!(matches!(
            a.append(turn_payload(1)),
            Err(LeaderError::NoQuorum(_))
        ));
        nodes[1].set_down(false);
        nodes[2].set_down(false);
        assert!(a.append(turn_payload(2)).is_err());
    }

    // 3. uncommitted_entry_on_minority_is_replaced
    {
        let (nodes, reps) = make_toggle_cluster(make_cluster("replace", 3));
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        a.append(turn_payload(1)).unwrap();
        nodes[1].set_down(true);
        nodes[2].set_down(true);
        assert!(a.append(turn_payload(2)).is_err());
        nodes[1].set_down(false);
        nodes[2].set_down(false);

        nodes[0].set_down(true);
        let mut b = Leader::recover("k", 2, reps.clone()).unwrap();
        nodes[0].set_down(false);
        b.append(turn_payload(3)).unwrap();

        let mut c = Leader::recover("k", 3, reps).unwrap();
        assert_eq!(turn_tags(c.log()), vec![1, 3]);
        nodes[1].set_down(true);
        c.append(turn_payload(4)).unwrap();
        assert_eq!(
            turn_tags(&nodes[0].inner.read("k", 1, 64).unwrap()),
            vec![1, 3, 4]
        );
    }

    // 4. minority_entry_adopted_when_sealed
    {
        let (nodes, reps) = make_toggle_cluster(make_cluster("adopt", 3));
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        nodes[1].set_down(true);
        nodes[2].set_down(true);
        assert!(a.append(turn_payload(7)).is_err());
        nodes[1].set_down(false);

        let b = Leader::recover("k", 2, reps).unwrap();
        assert_eq!(turn_tags(b.log()), vec![7]);
    }

    // 5. lagging_replica_catches_up
    {
        let (nodes, reps) = make_toggle_cluster(make_cluster("catchup", 3));
        nodes[2].set_down(true);
        let mut a = Leader::recover("k", 1, reps).unwrap();
        for t in 1..=5 {
            a.append(turn_payload(t)).unwrap();
        }
        nodes[2].set_down(false);
        nodes[0].set_down(true);
        a.append(turn_payload(6)).unwrap();
        assert_eq!(
            turn_tags(&nodes[2].inner.read("k", 1, 64).unwrap()),
            vec![1, 2, 3, 4, 5, 6]
        );
    }

    // 6. stale_owner_cannot_commit_after_seal
    {
        let (_nodes, reps) = make_toggle_cluster(make_cluster("stale", 3));
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        let _b = Leader::recover("k", 2, reps).unwrap();
        assert!(matches!(
            a.append(turn_payload(1)),
            Err(LeaderError::Fenced { promised: 2 })
        ));
    }
}

#[test]
fn sqlite_replica_conformance() {
    let dir = TempDir::new().unwrap();
    run_replica_conformance(|name| {
        SqliteReplica::open(dir.path().join(format!("{name}.sqlite"))).unwrap()
    });
    run_leader_conformance(|name, n| {
        (0..n)
            .map(|i| SqliteReplica::open(dir.path().join(format!("{name}-{i}.sqlite"))).unwrap())
            .collect()
    });
}

#[test]
fn http_replica_conformance() {
    let dir = TempDir::new().unwrap();
    let rt = bg_runtime();
    let mut servers: Vec<TestServer> = Vec::new();
    let servers_ref = std::cell::RefCell::new(&mut servers);

    run_replica_conformance(|name| {
        let srv = TestServer::start(
            &rt,
            &dir.path().join(format!("http-{name}.sqlite")),
            "127.0.0.1:0".parse().unwrap(),
            TEST_TOKEN,
        );
        let client = HttpReplica::new(&srv.url(), TEST_TOKEN).unwrap();
        servers_ref.borrow_mut().push(srv);
        client
    });

    run_leader_conformance(|name, n| {
        (0..n)
            .map(|i| {
                let srv = TestServer::start(
                    &rt,
                    &dir.path().join(format!("http-leader-{name}-{i}.sqlite")),
                    "127.0.0.1:0".parse().unwrap(),
                    TEST_TOKEN,
                );
                let client = HttpReplica::new(&srv.url(), TEST_TOKEN).unwrap();
                servers_ref.borrow_mut().push(srv);
                client
            })
            .collect()
    });

    for srv in servers {
        srv.stop();
    }
}

#[test]
fn http_auth_and_error_mapping() {
    let dir = TempDir::new().unwrap();
    let rt = bg_runtime();
    let srv = TestServer::start(
        &rt,
        &dir.path().join("auth.sqlite"),
        "127.0.0.1:0".parse().unwrap(),
        TEST_TOKEN,
    );

    // Wrong token -> 401 -> Unavailable on HttpReplica.
    let bad = HttpReplica::new(&srv.url(), "wrong-token").unwrap();
    assert!(matches!(
        bad.seal("k", 1),
        Err(ReplicaError::Unavailable(_))
    ));

    // Unreachable server -> Unavailable.
    let closed_port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    };
    let dead = HttpReplica::with_timeout(
        &format!("http://{closed_port}"),
        TEST_TOKEN,
        Duration::from_millis(500),
    )
    .unwrap();
    assert!(matches!(
        dead.seal("k", 1),
        Err(ReplicaError::Unavailable(_))
    ));

    // Good token works.
    let good = HttpReplica::new(&srv.url(), TEST_TOKEN).unwrap();
    assert!(matches!(
        good.seal("k", 1).unwrap(),
        SealReply::Sealed {
            promised: 1,
            last: None,
            base: None,
        }
    ));

    srv.stop();
}

// ============================================================================
// Durability across restart
// ============================================================================

#[test]
fn durability_across_restart() {
    let dir = TempDir::new().unwrap();
    let paths: Vec<PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("r{i}.sqlite")))
        .collect();

    let committed_log: Vec<Stored> = {
        let replicas: Vec<Arc<dyn Replica>> = paths
            .iter()
            .map(|p| Arc::new(SqliteReplica::open(p).unwrap()) as Arc<dyn Replica>)
            .collect();
        let mut leader = Leader::recover("obj/durability", 1, replicas).unwrap();
        for i in 1..=25u8 {
            let due = if i % 5 == 0 {
                None
            } else {
                Some(1_000 + i64::from(i))
            };
            leader.append(turn_payload_due(i, due)).unwrap();
        }
        leader.append(turn_payload_due(99, Some(4242))).unwrap();
        leader.log().to_vec()
        // Drop leader and all 3 SqliteReplicas here (joins writer threads, closes DBs).
    };

    // Reopen all 3 replicas from the same files.
    let reopened: Vec<Arc<SqliteReplica>> = paths
        .iter()
        .map(|p| Arc::new(SqliteReplica::open(p).unwrap()))
        .collect();

    // At least a quorum (2 of 3) must durably have the final due time before recovery
    // (the lagging minority replica may still be behind when Leader::append returned).
    let due_before = reopened
        .iter()
        .filter(|r| r.due(5000, 10).unwrap() == vec![("obj/durability".into(), 4242)])
        .count();
    assert!(
        due_before >= 2,
        "expected majority with final due before recovery, got {due_before}"
    );

    let dyn_reopened: Vec<Arc<dyn Replica>> = reopened
        .iter()
        .map(|r| Arc::clone(r) as Arc<dyn Replica>)
        .collect();

    // Recover with higher epoch 2.
    let recovered = Leader::recover("obj/durability", 2, dyn_reopened).unwrap();
    assert_eq!(recovered.log().len(), committed_log.len() + 1);
    assert_eq!(&recovered.log()[..committed_log.len()], &committed_log[..]);
    assert_eq!(
        recovered.log().last().unwrap().entry.payload,
        Payload::EpochStart
    );
    assert_eq!(recovered.log().last().unwrap().entry.epoch, 2);

    // At least a majority must now be fenced at epoch 2 and preserve the due time
    // across EpochStart.
    let fenced_with_due = reopened
        .iter()
        .filter(|r| {
            r.seal("obj/durability", 1).unwrap() == SealReply::Fenced { promised: 2 }
                && r.due(5000, 10).unwrap() == vec![("obj/durability".into(), 4242)]
        })
        .count();
    assert!(
        fenced_with_due >= 2,
        "expected majority fenced at epoch 2 with due preserved, got {fenced_with_due}"
    );
}

#[test]
fn group_commit_tx_failure_evicts_cache_and_replies_unavailable() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("tx-fail.sqlite");
    let cfg = SqliteConfig {
        max_batch: 64,
        batch_window: Duration::from_millis(20),
        idle_linger: Duration::from_millis(20),
        ..SqliteConfig::default()
    };
    let replica = Arc::new(SqliteReplica::open_with(&db_path, cfg).unwrap());

    // Commit seq 1 on key "a" so "a" is populated in the writer's KeyMeta cache.
    let r1 = replica
        .append("a", &append_req(1, None, vec![start_entry(1, 1)]))
        .unwrap();
    assert_eq!(r1, AppendReply::Ok { matched: 1 });
    let a1 = replica.read("a", 1, 1).unwrap().pop().unwrap();

    // 1. Deterministic partial-write failure: promises update runs before entries
    //    insert, which trips the trigger. Rollback must revert the promise on disk
    //    and evict "a" from the in-memory KeyMeta cache.
    let admin = rusqlite::Connection::open(&db_path).unwrap();
    admin
        .execute_batch(
            "CREATE TRIGGER fail_a_seq2 BEFORE INSERT ON entries \
             WHEN NEW.key = 'a' AND NEW.seq = 2 \
             BEGIN SELECT RAISE(ABORT, 'injected seq2 failure'); END;",
        )
        .unwrap();
    let err = replica.append("a", &append_req(5, Some(&a1), vec![start_entry(2, 5)]));
    assert!(matches!(err, Err(ReplicaError::Unavailable(_))));
    admin.execute_batch("DROP TRIGGER fail_a_seq2;").unwrap();

    assert_eq!(
        replica.seal("a", 2).unwrap(),
        SealReply::Sealed {
            promised: 2,
            last: Some(a1.pos()),
            base: None,
        }
    );
    assert_eq!(replica.read("a", 1, 10).unwrap().len(), 1);

    // 2. Multi-key batch failure: "a" mutates its cached meta (epoch 2 -> 6),
    //    then "boom" fails in the same batch; both receive Unavailable and "a"'s
    //    cache is evicted so it reloads promised=2 from disk.
    admin
        .execute_batch(
            "CREATE TRIGGER fail_boom BEFORE INSERT ON entries \
             WHEN NEW.key = 'boom' \
             BEGIN SELECT RAISE(ABORT, 'injected batch failure'); END;",
        )
        .unwrap();

    let barrier = Arc::new(Barrier::new(2));
    let r_a = Arc::clone(&replica);
    let b_a = Arc::clone(&barrier);
    let a1_clone = a1.clone();
    let t_a = thread::spawn(move || {
        b_a.wait();
        r_a.append(
            "a",
            &append_req(6, Some(&a1_clone), vec![start_entry(2, 6)]),
        )
    });

    let r_b = Arc::clone(&replica);
    let b_b = Arc::clone(&barrier);
    let t_b = thread::spawn(move || {
        b_b.wait();
        r_b.append("boom", &append_req(1, None, vec![start_entry(1, 1)]))
    });

    let res_a = t_a.join().unwrap();
    let res_b = t_b.join().unwrap();
    assert!(
        matches!(res_b, Err(ReplicaError::Unavailable(_))),
        "expected Unavailable for boom, got {res_b:?}"
    );
    admin.execute_batch("DROP TRIGGER fail_boom;").unwrap();
    drop(admin);

    if res_a.is_err() {
        assert!(matches!(res_a, Err(ReplicaError::Unavailable(_))));
        assert_eq!(
            replica.seal("a", 3).unwrap(),
            SealReply::Sealed {
                promised: 3,
                last: Some(a1.pos()),
                base: None,
            }
        );
        assert_eq!(replica.read("a", 1, 10).unwrap().len(), 1);
    } else {
        let mem_entries = replica.read("a", 1, 10).unwrap();
        drop(replica);
        let reopened = SqliteReplica::open(&db_path).unwrap();
        assert_eq!(reopened.read("a", 1, 10).unwrap(), mem_entries);
    }
}

// ============================================================================
// Group commit: concurrent keys & intra-batch same-key ordering
// ============================================================================

#[test]
fn group_commit_concurrent_keys_and_reopen() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("group.sqlite");
    let num_keys = 32usize;
    let appends_per_key = 20usize;

    let expected: Vec<(String, Vec<Stored>)> = {
        let cfg = SqliteConfig {
            max_batch: 64,
            batch_window: Duration::from_millis(2),
            idle_linger: Duration::from_millis(1),
            ..SqliteConfig::default()
        };
        let replica = Arc::new(SqliteReplica::open_with(&db_path, cfg).unwrap());
        let barrier = Arc::new(Barrier::new(num_keys));

        let mut handles = Vec::with_capacity(num_keys);
        for k in 0..num_keys {
            let replica = Arc::clone(&replica);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                let key = format!("key-{k:03}");
                barrier.wait();
                let mut prev: Option<Stored> = None;
                let mut written = Vec::with_capacity(appends_per_key);
                for step in 1..=appends_per_key {
                    let entry = turn_entry(
                        step as u64,
                        1,
                        ((k + step) % 251) as u8,
                        Some((k * 1000 + step) as i64),
                    );
                    let req = append_req(1, prev.as_ref(), vec![entry.clone()]);
                    let reply = replica.append(&key, &req).unwrap();
                    assert_eq!(
                        reply,
                        AppendReply::Ok {
                            matched: step as u64
                        }
                    );

                    let read_back = replica.read(&key, step as u64, 1).unwrap();
                    assert_eq!(read_back.len(), 1);
                    assert_eq!(read_back[0].entry, entry);
                    prev = Some(read_back[0].clone());
                    written.push(read_back[0].clone());
                }
                (key, written)
            }));
        }

        handles
            .into_iter()
            .map(|h| h.join().expect("worker thread"))
            .collect()
    };

    // Reopen from disk and confirm every acknowledged entry survived.
    let reopened = SqliteReplica::open(&db_path).unwrap();
    for (key, written) in &expected {
        let on_disk = reopened.read(key, 1, appends_per_key + 10).unwrap();
        assert_eq!(&on_disk, written, "mismatch for {key}");
    }
    let due = reopened.due(i64::MAX, num_keys + 10).unwrap();
    assert_eq!(due.len(), num_keys);
}

#[test]
fn group_commit_same_key_in_single_batch() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("same-key-batch.sqlite");
    // Use a longer batch window so concurrent seals on the same key land in one batch.
    let cfg = SqliteConfig {
        max_batch: 64,
        batch_window: Duration::from_millis(5),
        idle_linger: Duration::from_millis(5),
        ..SqliteConfig::default()
    };
    let replica = Arc::new(SqliteReplica::open_with(&db_path, cfg).unwrap());
    let n = 16usize;
    let barrier = Arc::new(Barrier::new(n));
    let mut handles = Vec::with_capacity(n);
    for epoch in 1..=(n as u64) {
        let r = Arc::clone(&replica);
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            (epoch, r.seal("hot-key", epoch).unwrap())
        }));
    }
    let results: Vec<(u64, SealReply)> = handles.into_iter().map(|h| h.join().unwrap()).collect();

    // The highest epoch MUST succeed, and every fenced reply must report a strictly higher epoch.
    let highest = results.iter().find(|(e, _)| *e == n as u64).unwrap();
    assert_eq!(
        highest.1,
        SealReply::Sealed {
            promised: n as u64,
            last: None,
            base: None,
        }
    );
    for (e, reply) in &results {
        if let SealReply::Fenced { promised } = reply {
            assert!(*promised > *e);
        }
    }
    drop(replica);

    // After reopen, promised epoch is n.
    let reopened = SqliteReplica::open(&db_path).unwrap();
    assert_eq!(
        reopened.seal("hot-key", (n - 1) as u64).unwrap(),
        SealReply::Fenced { promised: n as u64 }
    );
}

// ============================================================================
// End-to-end over 3 loopback HTTP replica servers
// ============================================================================

#[test]
fn end_to_end_http_cluster_failover_and_catchup() {
    let dir = TempDir::new().unwrap();
    let rt = bg_runtime();
    let paths: Vec<PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("e2e-{i}.sqlite")))
        .collect();

    let mut servers: Vec<Option<TestServer>> = paths
        .iter()
        .map(|p| {
            Some(TestServer::start(
                &rt,
                p,
                "127.0.0.1:0".parse().unwrap(),
                TEST_TOKEN,
            ))
        })
        .collect();
    let addrs: Vec<SocketAddr> = servers.iter().map(|s| s.as_ref().unwrap().addr).collect();

    let clients: Vec<Arc<HttpReplica>> = addrs
        .iter()
        .map(|a| Arc::new(HttpReplica::new(&format!("http://{a}"), TEST_TOKEN).unwrap()))
        .collect();
    let dyn_replicas: Vec<Arc<dyn Replica>> = clients
        .iter()
        .map(|c| Arc::clone(c) as Arc<dyn Replica>)
        .collect();

    // Recover epoch 1 and append 200 turns.
    let mut leader = Leader::recover("obj/e2e", 1, dyn_replicas.clone()).unwrap();
    for i in 1..=200u32 {
        leader.append(turn_payload((i % 251) as u8)).unwrap();
    }

    // Stop server 2 completely.
    servers[2].take().unwrap().stop();

    // Keep appending 30 more turns while server 2 is down (quorum of 2).
    for i in 201..=230u32 {
        leader.append(turn_payload((i % 251) as u8)).unwrap();
    }
    let expected_tags: Vec<u8> = (1..=230u32).map(|i| (i % 251) as u8).collect();
    assert_eq!(turn_tags(leader.log()), expected_tags);

    // Restart server 2 on the same DB file and same loopback address.
    servers[2] = Some(TestServer::start(&rt, &paths[2], addrs[2], TEST_TOKEN));

    // Recover with a new epoch (epoch 2) and confirm it has the full log.
    let mut leader2 = Leader::recover("obj/e2e", 2, dyn_replicas.clone()).unwrap();
    assert_eq!(turn_tags(leader2.log()), expected_tags);

    // Take server 1 down so the next append MUST replicate to restarted server 2.
    servers[1].take().unwrap().stop();
    leader2.append(turn_payload(250)).unwrap();

    // Confirm server 2 caught up with the entire log (231 turns + 2 EpochStarts = 233 entries).
    let mut r2_entries = Vec::new();
    let mut from = 1;
    loop {
        let chunk = clients[2].read("obj/e2e", from, 100).unwrap();
        if chunk.is_empty() {
            break;
        }
        from += chunk.len() as u64;
        r2_entries.extend(chunk);
    }
    assert_eq!(r2_entries, leader2.log());

    for srv in servers.into_iter().flatten() {
        srv.stop();
    }
}

// ============================================================================
// Replica::hints conformance, reopen, scale, and HTTP validation
// ============================================================================

fn default_hints(replica: &dyn Replica, keys: &[String]) -> Vec<Option<KeyHint>> {
    keys.iter()
        .map(|key| {
            let entries = replica.read(key, 1, usize::MAX).unwrap();
            entries.last().map(|last| KeyHint {
                last: last.pos(),
                due: last_turn_due(&entries),
            })
        })
        .collect()
}

fn assert_hints_agree(replica: &dyn Replica, mem: &MemReplica, keys: &[String]) {
    let got = replica.hints(keys).unwrap();
    let expected_default = default_hints(replica, keys);
    let expected_mem = mem.hints(keys).unwrap();
    assert_eq!(
        got, expected_default,
        "disagreed with default Replica::hints"
    );
    assert_eq!(got, expected_mem, "disagreed with MemReplica::hints");
}

fn mirror_seal(replica: &dyn Replica, mem: &MemReplica, key: &str, epoch: Epoch) {
    let r1 = replica.seal(key, epoch).unwrap();
    let r2 = mem.seal(key, epoch).unwrap();
    assert_eq!(r1, r2);
}

fn mirror_append(replica: &dyn Replica, mem: &MemReplica, key: &str, req: &AppendRequest) {
    let r1 = replica.append(key, req).unwrap();
    let r2 = mem.append(key, req).unwrap();
    assert_eq!(r1, r2);
}

fn run_hints_scenario<R: Replica>(
    replica: R,
    reopen: impl FnOnce(R) -> R,
) -> (R, MemReplica, Vec<String>) {
    let mem = MemReplica::new();
    let query_keys: Vec<String> = vec![
        "missing".into(),
        "sealed_only".into(),
        "epoch_only".into(),
        "turn_due".into(),
        "truncate_restore".into(),
        "truncate_replace".into(),
        "truncate_all".into(),
        // Duplicate key and trailing missing key to verify order & duplicate handling.
        "turn_due".into(),
        "missing_2".into(),
    ];

    // Empty key slice.
    assert_hints_agree(&replica, &mem, &[]);
    // All missing initially.
    assert_hints_agree(&replica, &mem, &query_keys);

    // Sealed-only key still has no entries -> None.
    mirror_seal(&replica, &mem, "sealed_only", 3);
    assert_hints_agree(&replica, &mem, &query_keys);

    // Key with only an EpochStart entry -> Some(last, due: None).
    mirror_append(
        &replica,
        &mem,
        "epoch_only",
        &append_req(1, None, vec![start_entry(1, 1)]),
    );
    assert_hints_agree(&replica, &mem, &query_keys);

    // Appends with Turn(due: Some) followed by EpochStart (due must carry forward).
    mirror_append(
        &replica,
        &mem,
        "turn_due",
        &append_req(1, None, vec![turn_entry(1, 1, 10, Some(500))]),
    );
    assert_hints_agree(&replica, &mem, &query_keys);
    let td1 = mem.entries("turn_due")[0].clone();
    mirror_append(
        &replica,
        &mem,
        "turn_due",
        &append_req(2, Some(&td1), vec![start_entry(2, 2)]),
    );
    let h = replica.hints(&["turn_due".into()]).unwrap()[0]
        .clone()
        .unwrap();
    assert_eq!(h.last.seq, 2);
    assert_eq!(h.last.epoch, 2);
    assert_eq!(h.due, Some(500));
    assert_hints_agree(&replica, &mem, &query_keys);

    // Turn with due: None clears due, and a subsequent EpochStart keeps due: None.
    let td2 = mem.entries("turn_due")[1].clone();
    mirror_append(
        &replica,
        &mem,
        "turn_due",
        &append_req(
            2,
            Some(&td2),
            vec![turn_entry(3, 2, 11, None), start_entry(4, 2)],
        ),
    );
    assert_eq!(
        replica.hints(&["turn_due".into()]).unwrap()[0]
            .as_ref()
            .unwrap()
            .due,
        None
    );
    assert_hints_agree(&replica, &mem, &query_keys);

    // Duplicate/stale request must not alter hints.
    mirror_append(
        &replica,
        &mem,
        "turn_due",
        &append_req(2, Some(&td1), vec![start_entry(2, 2)]),
    );
    assert_hints_agree(&replica, &mem, &query_keys);

    // Truncation restoring an earlier due time:
    // seq 1: Turn(due=Some(-100)), seq 2: Turn(due=None), seq 3: EpochStart -> due is None.
    mirror_append(
        &replica,
        &mem,
        "truncate_restore",
        &append_req(
            1,
            None,
            vec![
                turn_entry(1, 1, 20, Some(-100)),
                turn_entry(2, 1, 21, None),
                start_entry(3, 1),
            ],
        ),
    );
    assert_hints_agree(&replica, &mem, &query_keys);
    // Conflicting suffix at seq 2 with EpochStart truncates seq 2..=3, restoring due=-100.
    let tr1 = mem.entries("truncate_restore")[0].clone();
    mirror_append(
        &replica,
        &mem,
        "truncate_restore",
        &append_req(2, Some(&tr1), vec![start_entry(2, 2)]),
    );
    let tr_hint = replica.hints(&["truncate_restore".into()]).unwrap()[0]
        .clone()
        .unwrap();
    assert_eq!(tr_hint.last.seq, 2);
    assert_eq!(tr_hint.last.epoch, 2);
    assert_eq!(tr_hint.due, Some(-100));
    assert_hints_agree(&replica, &mem, &query_keys);

    // Truncation replacing a conflicting Turn with a new Turn and different due.
    mirror_append(
        &replica,
        &mem,
        "truncate_replace",
        &append_req(
            1,
            None,
            vec![
                turn_entry(1, 1, 30, Some(10)),
                turn_entry(2, 1, 31, Some(20)),
                turn_entry(3, 1, 32, Some(30)),
            ],
        ),
    );
    assert_hints_agree(&replica, &mem, &query_keys);
    let rep1 = mem.entries("truncate_replace")[0].clone();
    mirror_append(
        &replica,
        &mem,
        "truncate_replace",
        &append_req(2, Some(&rep1), vec![turn_entry(2, 2, 99, Some(0))]),
    );
    let rep_hint = replica.hints(&["truncate_replace".into()]).unwrap()[0]
        .clone()
        .unwrap();
    assert_eq!(rep_hint.last.seq, 2);
    assert_eq!(rep_hint.last.epoch, 2);
    assert_eq!(rep_hint.due, Some(0));
    assert_hints_agree(&replica, &mem, &query_keys);

    // Truncation from seq 1 with EpochStart clears due completely.
    mirror_append(
        &replica,
        &mem,
        "truncate_all",
        &append_req(1, None, vec![turn_entry(1, 1, 40, Some(777))]),
    );
    assert_hints_agree(&replica, &mem, &query_keys);
    mirror_append(
        &replica,
        &mem,
        "truncate_all",
        &append_req(2, None, vec![start_entry(1, 2)]),
    );
    let all_hint = replica.hints(&["truncate_all".into()]).unwrap()[0]
        .clone()
        .unwrap();
    assert_eq!(all_hint.last.seq, 1);
    assert_eq!(all_hint.last.epoch, 2);
    assert_eq!(all_hint.due, None);
    assert_hints_agree(&replica, &mem, &query_keys);

    // Reopen and verify every hint agrees after restart.
    let reopened = reopen(replica);
    assert_hints_agree(&reopened, &mem, &query_keys);
    assert_hints_agree(&reopened, &mem, &[]);
    (reopened, mem, query_keys)
}

#[test]
fn sqlite_hints_conformance_and_reopen() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("hints-sqlite.sqlite");
    let replica = SqliteReplica::open(&db_path).unwrap();
    let _ = run_hints_scenario(replica, |old| {
        drop(old);
        SqliteReplica::open(&db_path).unwrap()
    });
}

#[test]
fn http_hints_conformance_and_reopen() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("hints-http.sqlite");
    let rt = bg_runtime();
    let srv = TestServer::start(&rt, &db_path, "127.0.0.1:0".parse().unwrap(), TEST_TOKEN);
    let client = HttpReplica::new(&srv.url(), TEST_TOKEN).unwrap();
    let mut srv_holder = Some(srv);

    let (_client, _mem, _keys) = run_hints_scenario(client, |old| {
        drop(old);
        srv_holder.take().unwrap().stop();
        let restarted =
            TestServer::start(&rt, &db_path, "127.0.0.1:0".parse().unwrap(), TEST_TOKEN);
        let new_client = HttpReplica::new(&restarted.url(), TEST_TOKEN).unwrap();
        srv_holder = Some(restarted);
        new_client
    });

    if let Some(s) = srv_holder {
        s.stop();
    }
}

#[test]
fn hints_4096_keys_sqlite_and_http() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("hints-4096.sqlite");
    let n = 4096usize;

    // Populate 4096 keys using SqliteReplica (batching via multiple threads for speed).
    let expected: Vec<Option<KeyHint>> = {
        let replica = Arc::new(SqliteReplica::open(&db_path).unwrap());
        let workers = 8usize;
        let per_worker = n / workers;
        let mut handles = Vec::with_capacity(workers);
        for w in 0..workers {
            let r = Arc::clone(&replica);
            handles.push(thread::spawn(move || {
                let mut local = Vec::with_capacity(per_worker);
                let start = w * per_worker;
                for i in start..(start + per_worker) {
                    let key = format!("k/{i:04}");
                    let due = if i % 3 == 0 {
                        None
                    } else {
                        Some(10_000 + i as i64)
                    };
                    let entries = if i % 5 == 0 {
                        vec![turn_entry(1, 1, (i % 251) as u8, due), start_entry(2, 1)]
                    } else {
                        vec![turn_entry(1, 1, (i % 251) as u8, due)]
                    };
                    r.append(&key, &append_req(1, None, entries)).unwrap();
                    let stored = r.read(&key, 1, 4).unwrap();
                    let last = stored.last().unwrap().pos();
                    local.push(Some(KeyHint { last, due }));
                }
                local
            }));
        }
        let mut out = Vec::with_capacity(n);
        for h in handles {
            out.extend(h.join().unwrap());
        }
        out
    };

    let keys: Vec<String> = (0..n).map(|i| format!("k/{i:04}")).collect();

    // Verify SqliteReplica::hints over all 4096 keys in one call.
    {
        let sqlite = SqliteReplica::open(&db_path).unwrap();
        let got = sqlite.hints(&keys).unwrap();
        assert_eq!(got, expected);
    }

    // Verify HttpReplica::hints over all 4096 keys in ONE HTTP request.
    let rt = bg_runtime();
    let srv = TestServer::start(&rt, &db_path, "127.0.0.1:0".parse().unwrap(), TEST_TOKEN);
    let client = HttpReplica::new(&srv.url(), TEST_TOKEN).unwrap();
    let got_http = client.hints(&keys).unwrap();
    assert_eq!(got_http, expected);
    srv.stop();
}

#[test]
fn http_hints_malformed_and_bounds() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("hints-http-bounds.sqlite");
    let rt = bg_runtime();
    let srv = TestServer::start(&rt, &db_path, "127.0.0.1:0".parse().unwrap(), TEST_TOKEN);
    let hints_url = format!("{}/v1/hints", srv.url());
    let raw = reqwest::blocking::Client::new();
    let auth = format!("Bearer {TEST_TOKEN}");

    // 1. Malformed payloads -> 400 Bad Request.
    for bad_body in [
        b"".to_vec(),
        b"NOPE\x00\x00\x00\x00".to_vec(),
        b"RLW1\x00\x00".to_vec(),
        // count = 1, truncated key length
        b"RLW1\x00\x00\x00\x01\x00\x00".to_vec(),
        // trailing byte after count = 0
        b"RLW1\x00\x00\x00\x00\x00".to_vec(),
        // invalid UTF-8 key
        b"RLW1\x00\x00\x00\x01\x00\x00\x00\x02\xFF\xFE".to_vec(),
    ] {
        let resp = raw
            .post(&hints_url)
            .header("Authorization", &auth)
            .header("Content-Type", "application/octet-stream")
            .body(bad_body)
            .send()
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    }

    // 2. Key count > MAX_HINTS_KEYS -> 400 Bad Request on server, Invalid on HttpReplica.
    let mut over_keys_body = Vec::new();
    over_keys_body.extend_from_slice(b"RLW1");
    over_keys_body.extend_from_slice(&((wire::MAX_HINTS_KEYS as u32) + 1).to_be_bytes());
    for _ in 0..=wire::MAX_HINTS_KEYS {
        over_keys_body.extend_from_slice(&0u32.to_be_bytes());
    }
    let resp = raw
        .post(&hints_url)
        .header("Authorization", &auth)
        .header("Content-Type", "application/octet-stream")
        .body(over_keys_body)
        .send()
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);

    let client = HttpReplica::new(&srv.url(), TEST_TOKEN).unwrap();
    let too_many: Vec<String> = (0..=wire::MAX_HINTS_KEYS)
        .map(|i| format!("k{i}"))
        .collect();
    assert!(matches!(
        client.hints(&too_many),
        Err(ReplicaError::Invalid(_))
    ));

    // 3. Body size > MAX_HINTS_BODY_BYTES -> 413 Payload Too Large.
    let oversized = vec![0u8; server::MAX_HINTS_BODY_BYTES + 1];
    let resp = raw
        .post(&hints_url)
        .header("Authorization", &auth)
        .header("Content-Type", "application/octet-stream")
        .body(oversized)
        .send()
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);

    // 4. Wrong token -> 401 -> Unavailable on HttpReplica.
    let bad_client = HttpReplica::new(&srv.url(), "wrong-token").unwrap();
    assert!(matches!(
        bad_client.hints(&["a".into()]),
        Err(ReplicaError::Unavailable(_))
    ));

    srv.stop();
}

#[test]
fn hints_reflects_only_committed_state_on_batch_rollback() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("hints-rollback.sqlite");
    let replica = SqliteReplica::open(&db_path).unwrap();

    // Commit seq 1 with due = Some(100).
    replica
        .append(
            "k",
            &append_req(1, None, vec![turn_entry(1, 1, 1, Some(100))]),
        )
        .unwrap();
    let committed = replica.hints(&["k".into()]).unwrap();
    assert_eq!(committed[0].as_ref().unwrap().last.seq, 1);
    assert_eq!(committed[0].as_ref().unwrap().due, Some(100));
    let k1 = replica.read("k", 1, 1).unwrap().pop().unwrap();

    // Inject a failure on due_index update so entries insert succeeds inside the
    // transaction but the batch aborts and rolls back before COMMIT.
    let admin = rusqlite::Connection::open(&db_path).unwrap();
    admin
        .execute_batch(
            "CREATE TRIGGER fail_due_update BEFORE UPDATE ON due_index \
             WHEN NEW.key = 'k' \
             BEGIN SELECT RAISE(ABORT, 'injected due failure'); END;",
        )
        .unwrap();

    let err = replica.append(
        "k",
        &append_req(2, Some(&k1), vec![turn_entry(2, 2, 2, Some(999))]),
    );
    assert!(matches!(err, Err(ReplicaError::Unavailable(_))));
    admin
        .execute_batch("DROP TRIGGER fail_due_update;")
        .unwrap();

    // hints must still reflect only the committed seq 1 / due 100 state.
    assert_eq!(replica.hints(&["k".into()]).unwrap(), committed);
}

// ============================================================================
// Compaction, bases, and install conformance (SqliteReplica & HttpReplica)
// ============================================================================

fn build_stored_chain(entries: &[Entry]) -> Vec<Stored> {
    let mut out = Vec::with_capacity(entries.len());
    let mut prev = Hash::GENESIS;
    for e in entries {
        let h = chain(&prev, e);
        prev = h;
        out.push(Stored {
            entry: e.clone(),
            hash: h,
        });
    }
    out
}

fn turn_entry_page(
    seq: Seq,
    epoch: Epoch,
    pgno: u32,
    db_pages: u32,
    tag: u8,
    due: Option<i64>,
) -> Entry {
    Entry {
        seq,
        epoch,
        payload: Payload::Turn {
            due,
            delta: PageDelta {
                page_size: 512,
                db_pages,
                pages: vec![(pgno, vec![tag; 512])],
            },
        },
    }
}

fn run_base_and_install_conformance<R: Replica>(make: impl Fn(&str, u64, usize) -> R) {
    // 1. Entry-threshold compaction, read("compacted"), seal base, hints, due, and truncation fallback.
    {
        let r = make("compact-entries", 4, 0);
        let entries = vec![
            start_entry(1, 1),
            turn_entry_page(2, 1, 1, 2, 0x11, Some(100)),
            turn_entry_page(3, 1, 2, 2, 0x22, Some(200)),
            start_entry(4, 1),
            turn_entry_page(5, 1, 1, 2, 0x33, None), // clears due
            start_entry(6, 1),
        ];
        let stored = build_stored_chain(&entries);

        // Append seq 1..=5 with commit = 4 -> compacts 1..=4 into base, leaves seq 5 in tail.
        assert_eq!(
            r.append("k", &append_req_commit(1, None, entries[..5].to_vec(), 4))
                .unwrap(),
            AppendReply::Ok { matched: 5 }
        );
        let base = r.base("k").unwrap().expect("compacted base present");
        base.verify().unwrap();
        assert_eq!(base.pos, stored[3].pos());
        assert_eq!(base.turns, 2);
        assert_eq!(base.due, Some(200));
        assert_eq!(base.image, materialize(&entries[..4]).unwrap());

        // Reading compacted seqs fails with Invalid("compacted"); tail read succeeds.
        assert_eq!(
            r.read("k", 1, 10),
            Err(ReplicaError::Invalid("compacted".into()))
        );
        assert_eq!(
            r.read("k", 4, 10),
            Err(ReplicaError::Invalid("compacted".into()))
        );
        assert_eq!(r.read("k", 5, 10).unwrap(), vec![stored[4].clone()]);

        // Seal reports both last and base.
        assert_eq!(
            r.seal("k", 1).unwrap(),
            SealReply::Sealed {
                promised: 1,
                last: Some(stored[4].pos()),
                base: Some(base.pos),
            }
        );

        // Seq 5 cleared due to None, so due() and hints() report None.
        assert!(r.due(i64::MAX, 10).unwrap().is_empty());
        assert_eq!(
            r.hints(&["k".into()]).unwrap(),
            vec![Some(KeyHint {
                last: stored[4].pos(),
                due: None,
            })]
        );

        // Now a newer epoch truncates seq 5 and replaces it with EpochStart at seq 5.
        // Due must fall back to base.due (Some(200))!
        let ep2_start = start_entry(5, 2);
        assert_eq!(
            r.append(
                "k",
                &append_req_commit(2, Some(&stored[3]), vec![ep2_start.clone()], 4)
            )
            .unwrap(),
            AppendReply::Ok { matched: 5 }
        );
        assert_eq!(r.due(250, 10).unwrap(), vec![("k".into(), 200)]);
        let new_last = LogPos {
            seq: 5,
            epoch: 2,
            hash: chain(&stored[3].hash, &ep2_start),
        };
        assert_eq!(
            r.hints(&["k".into()]).unwrap(),
            vec![Some(KeyHint {
                last: new_last,
                due: Some(200),
            })]
        );

        // Overlapping append with prev_seq < base.seq skips <= base.seq and appends seq 6.
        let ep2_6 = turn_entry_page(6, 2, 2, 2, 0x44, Some(500));
        let overlap_entries = vec![
            entries[1].clone(),
            entries[2].clone(),
            entries[3].clone(),
            ep2_start,
            ep2_6.clone(),
        ];
        assert_eq!(
            r.append(
                "k",
                &append_req_commit(2, Some(&stored[0]), overlap_entries, 4)
            )
            .unwrap(),
            AppendReply::Ok { matched: 6 }
        );
        assert_eq!(r.due(600, 10).unwrap(), vec![("k".into(), 500)]);
    }

    // 2. Byte-threshold compaction.
    {
        let r = make("compact-bytes", 0, 1024);
        let entries = vec![
            start_entry(1, 1),
            turn_entry_page(2, 1, 1, 2, 0xAA, Some(10)),
            turn_entry_page(3, 1, 2, 2, 0xBB, Some(20)),
        ];
        assert_eq!(
            r.append("k", &append_req_commit(1, None, entries.clone(), 3))
                .unwrap(),
            AppendReply::Ok { matched: 3 }
        );
        let base = r.base("k").unwrap().expect("compacted by byte threshold");
        assert_eq!(base.pos.seq, 3);
        assert_eq!(base.turns, 2);
        assert_eq!(base.due, Some(20));
        assert_eq!(base.image, materialize(&entries).unwrap());
        assert!(r.read("k", 4, 10).unwrap().is_empty());
        assert_eq!(r.due(30, 10).unwrap(), vec![("k".into(), 20)]);
        assert_eq!(
            r.hints(&["k".into()]).unwrap(),
            vec![Some(KeyHint {
                last: base.pos,
                due: Some(20),
            })]
        );
    }

    // 3. Install cases: bad digest, fenced, AdvanceBase keeping tail, Noop when base >= incoming, ReplaceAll.
    {
        let r = make("install", 0, 0);
        let entries = vec![
            start_entry(1, 1),
            turn_entry_page(2, 1, 1, 2, 1, Some(10)),
            turn_entry_page(3, 1, 2, 2, 2, Some(20)),
            turn_entry_page(4, 2, 1, 2, 3, Some(30)),
            start_entry(5, 2),
        ];
        let stored = build_stored_chain(&entries);
        let base2 = fold_base(None, &stored[..2]).unwrap();
        let base3 = fold_base(None, &stored[..3]).unwrap();

        // Populate seq 1..=5.
        r.append("k", &append_req(2, None, entries.clone()))
            .unwrap();

        // Bad digest -> Invalid.
        let mut bad = base3.clone();
        bad.digest.0[0] ^= 1;
        assert!(matches!(
            r.install(
                "k",
                &InstallRequest {
                    leader_epoch: 3,
                    base: bad,
                }
            ),
            Err(ReplicaError::Invalid(_))
        ));

        // Fenced -> Fenced, changes nothing.
        assert_eq!(
            r.install(
                "k",
                &InstallRequest {
                    leader_epoch: 1,
                    base: base3.clone(),
                }
            )
            .unwrap(),
            InstallReply::Fenced { promised: 2 }
        );
        assert!(r.base("k").unwrap().is_none());

        // AdvanceBase at seq 3 keeps tail [4, 5] and due Some(30).
        assert_eq!(
            r.install(
                "k",
                &InstallRequest {
                    leader_epoch: 3,
                    base: base3.clone(),
                }
            )
            .unwrap(),
            InstallReply::Ok { matched: 3 }
        );
        assert_eq!(r.base("k").unwrap(), Some(base3.clone()));
        assert_eq!(r.read("k", 4, 10).unwrap(), stored[3..].to_vec());
        assert_eq!(r.due(50, 10).unwrap(), vec![("k".into(), 30)]);

        // Older base2 -> Noop (keeps base3 and tail).
        assert_eq!(
            r.install(
                "k",
                &InstallRequest {
                    leader_epoch: 4,
                    base: base2,
                }
            )
            .unwrap(),
            InstallReply::Ok { matched: 2 }
        );
        assert_eq!(r.base("k").unwrap(), Some(base3.clone()));
        assert_eq!(r.read("k", 4, 10).unwrap(), stored[3..].to_vec());

        // ReplaceAll on a conflicting key replaces everything and updates due/hints.
        r.append(
            "conflict",
            &append_req(
                1,
                None,
                vec![start_entry(1, 1), turn_entry(2, 1, 9, Some(999))],
            ),
        )
        .unwrap();
        assert_eq!(
            r.install(
                "conflict",
                &InstallRequest {
                    leader_epoch: 2,
                    base: base3.clone(),
                }
            )
            .unwrap(),
            InstallReply::Ok { matched: 3 }
        );
        assert_eq!(r.base("conflict").unwrap(), Some(base3.clone()));
        assert!(r.read("conflict", 4, 10).unwrap().is_empty());
        assert_eq!(
            r.hints(&["conflict".into()]).unwrap(),
            vec![Some(KeyHint {
                last: base3.pos,
                due: Some(20),
            })]
        );
        assert_eq!(r.due(25, 10).unwrap(), vec![("conflict".into(), 20)]);
    }
}

#[test]
fn sqlite_base_and_install_conformance() {
    let dir = TempDir::new().unwrap();
    run_base_and_install_conformance(|name, ce, cb| {
        let cfg = SqliteConfig {
            compact_entries: ce,
            compact_bytes: cb,
            ..SqliteConfig::default()
        };
        Synced::direct(
            SqliteReplica::open_with(dir.path().join(format!("{name}.sqlite")), cfg).unwrap(),
        )
    });
}

#[test]
fn http_base_and_install_conformance() {
    let dir = TempDir::new().unwrap();
    let rt = bg_runtime();
    let mut servers = Vec::new();
    let servers_ref = std::cell::RefCell::new(&mut servers);
    run_base_and_install_conformance(|name, ce, cb| {
        let cfg = SqliteConfig {
            compact_entries: ce,
            compact_bytes: cb,
            ..SqliteConfig::default()
        };
        let srv = TestServer::start_with_config(
            &rt,
            &dir.path().join(format!("{name}.sqlite")),
            "127.0.0.1:0".parse().unwrap(),
            TEST_TOKEN,
            cfg,
        );
        let client = Synced::http(HttpReplica::new(&srv.url(), TEST_TOKEN).unwrap(), &srv);
        servers_ref.borrow_mut().push(srv);
        client
    });
    for srv in servers {
        srv.stop();
    }
}

#[test]
fn sqlite_compaction_and_install_survive_reopen_and_rollback_atomically() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reopen-compact.sqlite");
    let cfg = SqliteConfig {
        compact_entries: 4,
        compact_bytes: 0,
        ..SqliteConfig::default()
    };

    let entries: Vec<Entry> = (1..=10u64)
        .map(|seq| {
            if seq == 1 {
                start_entry(1, 1)
            } else {
                turn_entry_page(
                    seq,
                    1,
                    ((seq % 3) + 1) as u32,
                    3,
                    seq as u8,
                    Some(seq as i64 * 10),
                )
            }
        })
        .collect();
    let stored = build_stored_chain(&entries);

    {
        let r = SqliteReplica::open_with(&db_path, cfg.clone()).unwrap();
        // Append 1..=6 with commit = 5 -> compacts 1..=5, tail = [6].
        assert_eq!(
            r.append("k", &append_req_commit(1, None, entries[..6].to_vec(), 5))
                .unwrap(),
            AppendReply::Ok { matched: 6 }
        );
        r.wait_for_compactions();
        assert_eq!(r.base("k").unwrap().unwrap().pos, stored[4].pos());
        assert_eq!(r.read("k", 6, 10).unwrap(), vec![stored[5].clone()]);

        // Inject a trigger on `bases` UPDATE so the next compaction fails.
        let admin = rusqlite::Connection::open(&db_path).unwrap();
        admin
            .execute_batch(
                "CREATE TRIGGER fail_base_update BEFORE UPDATE ON bases \
                 WHEN NEW.key = 'k' \
                 BEGIN SELECT RAISE(ABORT, 'injected compact failure'); END;",
            )
            .unwrap();
        // The append (and its new promise) commits; compaction is separate.
        assert_eq!(
            r.append(
                "k",
                &append_req_commit(2, Some(&stored[5]), entries[6..].to_vec(), 9),
            )
            .unwrap(),
            AppendReply::Ok { matched: 10 }
        );
        r.wait_for_compactions();
        assert!(r.stats().compactions_discarded >= 1);
        admin
            .execute_batch("DROP TRIGGER fail_base_update;")
            .unwrap();

        // The failed compaction rolled back completely: old base, full tail.
        assert_eq!(r.base("k").unwrap().unwrap().pos, stored[4].pos());
        assert_eq!(r.read("k", 6, 10).unwrap(), stored[5..10].to_vec());
        assert_eq!(
            r.seal("k", 2).unwrap(),
            SealReply::Sealed {
                promised: 2,
                last: Some(stored[9].pos()),
                base: Some(stored[4].pos()),
            }
        );
    }

    // Reopen from disk and verify base + tail + hints + due survive, and the
    // next threshold crossing retries the compaction cleanly.
    let reopened = SqliteReplica::open_with(&db_path, cfg).unwrap();
    let b1 = reopened.base("k").unwrap().expect("base survived reopen");
    assert_eq!(b1.pos, stored[4].pos());
    assert_eq!(b1.image, materialize(&entries[..5]).unwrap());
    assert_eq!(reopened.read("k", 6, 10).unwrap(), stored[5..10].to_vec());
    assert_eq!(
        reopened.read("k", 5, 10),
        Err(ReplicaError::Invalid("compacted".into()))
    );
    assert_eq!(reopened.due(200, 10).unwrap(), vec![("k".into(), 100)]);

    // A duplicate of 7..=10 with commit=9 changes nothing but compacts 6..=9.
    assert_eq!(
        reopened
            .append(
                "k",
                &append_req_commit(2, Some(&stored[5]), entries[6..].to_vec(), 9)
            )
            .unwrap(),
        AppendReply::Ok { matched: 10 }
    );
    reopened.wait_for_compactions();
    let b2 = reopened.base("k").unwrap().expect("second compaction");
    assert_eq!(b2.pos, stored[8].pos());
    assert_eq!(b2.turns, 8);
    assert_eq!(b2.due, Some(90));
    assert_eq!(b2.image, materialize(&entries[..9]).unwrap());
    assert_eq!(reopened.read("k", 10, 10).unwrap(), vec![stored[9].clone()]);
    assert_eq!(reopened.due(200, 10).unwrap(), vec![("k".into(), 100)]);
}

#[test]
fn sqlite_rejects_old_format_version_2() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("old-v2.sqlite");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE entries (key TEXT, seq INTEGER, epoch INTEGER, hash BLOB, body BLOB);
             PRAGMA user_version = 2;",
        )
        .unwrap();
    }
    let err = SqliteReplica::open(&db_path)
        .err()
        .expect("v2 db must be rejected");
    assert!(err.to_string().contains("format 2"));
}

#[test]
fn http_cluster_compaction_install_catchup_and_reopen() {
    let dir = TempDir::new().unwrap();
    let rt = bg_runtime();
    let paths: Vec<PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("http-compact-{i}.sqlite")))
        .collect();
    let cfg = SqliteConfig {
        compact_entries: 4,
        compact_bytes: 0,
        ..SqliteConfig::default()
    };

    let mut servers: Vec<Option<TestServer>> = paths
        .iter()
        .map(|p| {
            Some(TestServer::start_with_config(
                &rt,
                p,
                "127.0.0.1:0".parse().unwrap(),
                TEST_TOKEN,
                cfg.clone(),
            ))
        })
        .collect();
    let addrs: Vec<SocketAddr> = servers.iter().map(|s| s.as_ref().unwrap().addr).collect();
    let clients: Vec<HttpReplica> = addrs
        .iter()
        .map(|a| HttpReplica::new(&format!("http://{a}"), TEST_TOKEN).unwrap())
        .collect();
    let reps: Vec<Arc<dyn Replica>> = clients
        .iter()
        .map(|c| Arc::new(c.clone()) as Arc<dyn Replica>)
        .collect();

    // Stop replica 2 so it misses 30 turns while replicas 0 & 1 compact repeatedly.
    servers[2].take().unwrap().stop();

    let mut leader = Leader::recover("obj/http-compact", 1, reps.clone())
        .unwrap()
        .with_retain_window(8);
    let mut expected_image = Vec::new();
    for i in 1..=30u32 {
        let payload = Payload::Turn {
            due: Some(i as i64 * 100),
            delta: PageDelta {
                page_size: 512,
                db_pages: 4,
                pages: vec![((i % 4) + 1, vec![(i * 13) as u8; 512])],
            },
        };
        if let Payload::Turn { delta, .. } = &payload {
            apply_delta(&mut expected_image, delta).unwrap();
        }
        leader.append(payload).unwrap();
    }
    assert!(leader.log().len() <= 8);
    assert!(clients[0].base("obj/http-compact").unwrap().is_some());

    // Restart all 3 HTTP servers on their same addresses & SQLite files!
    for slot in &mut servers {
        if let Some(srv) = slot.take() {
            srv.stop();
        }
    }
    for i in 0..3 {
        servers[i] = Some(TestServer::start_with_config(
            &rt,
            &paths[i],
            addrs[i],
            TEST_TOKEN,
            cfg.clone(),
        ));
    }

    // Now stop replica 0 so replica 2 MUST catch up via HTTP /v1/base + /v1/install + /v1/append.
    servers[0].take().unwrap().stop();
    let final_payload = Payload::Turn {
        due: Some(99999),
        delta: PageDelta {
            page_size: 512,
            db_pages: 4,
            pages: vec![(3, vec![0xEE; 512])],
        },
    };
    if let Payload::Turn { delta, .. } = &final_payload {
        apply_delta(&mut expected_image, delta).unwrap();
    }
    leader.append(final_payload).unwrap();
    assert!(
        clients[2].base("obj/http-compact").unwrap().is_some(),
        "lagging HTTP replica must have installed a base"
    );

    // Recover fresh epoch 2 leader over HTTP and verify exact materialized image.
    let mut recovered = Leader::recover("obj/http-compact", 2, reps).unwrap();
    let mut img = recovered.take_base_image().unwrap_or_default();
    for s in recovered.log() {
        if let Payload::Turn { delta, .. } = &s.entry.payload {
            apply_delta(&mut img, delta).unwrap();
        }
    }
    assert_eq!(img, expected_image);

    // Verify server rejects old RLW1 wire payloads with 400 Bad Request, and
    // accepts a large (2 MiB) base image over /v1/install & /v1/base.
    let raw = reqwest::blocking::Client::new();
    let auth = format!("Bearer {TEST_TOKEN}");
    let mut old_seal = wire::encode_seal_req("k", 1).unwrap();
    old_seal[..4].copy_from_slice(b"RLW1");
    let resp = raw
        .post(format!("http://{}/v1/seal", addrs[1]))
        .header("Authorization", &auth)
        .header("Content-Type", "application/octet-stream")
        .body(old_seal)
        .send()
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);

    let big_base = Base::new(
        LogPos {
            seq: 1,
            epoch: 1,
            hash: Hash([0x5A; 32]),
        },
        1,
        Some(42),
        vec![0x7C; 2 * 1024 * 1024],
    );
    assert_eq!(
        clients[1]
            .install(
                "obj/big-base",
                &InstallRequest {
                    leader_epoch: 1,
                    base: big_base.clone(),
                }
            )
            .unwrap(),
        InstallReply::Ok { matched: 1 }
    );
    assert_eq!(clients[1].base("obj/big-base").unwrap(), Some(big_base));

    for srv in servers.into_iter().flatten() {
        srv.stop();
    }
}
