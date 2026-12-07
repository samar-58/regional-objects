//! Background compaction, lazy compacted-entry collection, background WAL
//! checkpoints and process-crash durability for `SqliteReplica`.

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use regional_log::{
    apply_delta, chain, materialize, AppendReply, AppendRequest, Entry, Epoch, Hash, KeyHint,
    Leader, LeaderError, PageDelta, Payload, Replica, ReplicaError, SealReply, Seq, Stored,
};
use regional_replica::{HttpReplica, SqliteConfig, SqliteReplica};
use tempfile::TempDir;

const TOKEN: &str = "stall-test-replica-token-0123456789";

fn turn(page_size: u32, db_pages: u32, pages: &[u32], tag: u8, due: Option<i64>) -> Payload {
    Payload::Turn {
        due,
        delta: PageDelta {
            page_size,
            db_pages,
            pages: pages
                .iter()
                .map(|&p| (p, vec![tag.wrapping_add(p as u8); page_size as usize]))
                .collect(),
        },
    }
}

/// Image and turn count recovered by a fresh leader at `epoch`.
fn recover_image(key: &str, epoch: Epoch, replicas: Vec<Arc<dyn Replica>>) -> (Vec<u8>, u64) {
    let mut leader = Leader::recover(key, epoch, replicas).expect("recover leader");
    leader_image(&mut leader)
}

/// Image and turn count of a just-recovered leader.
fn leader_image(leader: &mut Leader) -> (Vec<u8>, u64) {
    let base_turns = leader.base().map_or(0, |(_, turns, _)| turns);
    let mut image = leader.take_base_image().unwrap_or_default();
    let mut turns = base_turns;
    for s in leader.log() {
        if let Payload::Turn { delta, .. } = &s.entry.payload {
            apply_delta(&mut image, delta).unwrap();
            turns += 1;
        }
    }
    (image, turns)
}

fn image_of(payloads: &[Payload]) -> Vec<u8> {
    let mut image = Vec::new();
    for p in payloads {
        if let Payload::Turn { delta, .. } = p {
            apply_delta(&mut image, delta).unwrap();
        }
    }
    image
}

fn as_replicas(stores: &[Arc<SqliteReplica>]) -> Vec<Arc<dyn Replica>> {
    stores
        .iter()
        .map(|s| Arc::clone(s) as Arc<dyn Replica>)
        .collect()
}

/// Many keys append concurrently while their compactions fold in the
/// background and checkpoints cycle the WAL. Every key's recovered image must
/// equal its full history, before and after reopening.
#[test]
fn background_compaction_under_concurrent_multi_key_load_and_reopen() {
    const KEYS: usize = 8;
    const TURNS: usize = 120;
    let dir = TempDir::new().unwrap();
    let cfg = SqliteConfig {
        compact_entries: 16,
        compact_bytes: 0,
        checkpoint_frames: 64,
        ..SqliteConfig::default()
    };
    let paths: Vec<_> = (0..3)
        .map(|i| dir.path().join(format!("r{i}.sqlite")))
        .collect();
    let open_all = || -> Vec<Arc<SqliteReplica>> {
        paths
            .iter()
            .map(|p| Arc::new(SqliteReplica::open_with(p, cfg.clone()).unwrap()))
            .collect()
    };

    let stores = open_all();
    let reps = as_replicas(&stores);
    let handles: Vec<_> = (0..KEYS)
        .map(|k| {
            let reps = reps.clone();
            thread::spawn(move || {
                let key = format!("load/{k}");
                let mut leader = Leader::recover(&key, 1, reps).unwrap();
                let mut payloads = Vec::with_capacity(TURNS);
                for i in 0..TURNS {
                    let pg = 2 + (i as u32 * 7 + k as u32) % 15;
                    let p = turn(1024, 16, &[1, pg], (i * 13 + k) as u8, Some(i as i64));
                    leader.append(p.clone()).unwrap();
                    payloads.push(p);
                }
                (key, image_of(&payloads))
            })
        })
        .collect();
    let expected: Vec<(String, Vec<u8>)> = handles.into_iter().map(|h| h.join().unwrap()).collect();

    for s in &stores {
        s.wait_for_compactions();
        let st = s.stats();
        assert!(st.folds > 0 && st.compactions > 0, "{st:?}");
        assert!(st.checkpoints + st.bg_checkpoints > 0, "{st:?}");
        // Every fold result was applied or rejected; nothing is stuck.
        assert_eq!(
            st.folds,
            st.compactions + st.compactions_discarded,
            "{st:?}"
        );
    }
    for (key, image) in &expected {
        let (got, turns) = recover_image(key, 2, as_replicas(&stores));
        assert_eq!(&got, image, "{key}");
        assert_eq!(turns, TURNS as u64, "{key}");
    }
    drop(reps);
    drop(stores);

    let stores = open_all();
    for (key, image) in &expected {
        let (got, turns) = recover_image(key, 3, as_replicas(&stores));
        assert_eq!(&got, image, "{key} after reopen");
        assert_eq!(turns, TURNS as u64, "{key} after reopen");
    }
}

fn chain_of(entries: &[Entry]) -> Vec<Stored> {
    let mut prev = Hash::GENESIS;
    entries
        .iter()
        .map(|e| {
            let hash = chain(&prev, e);
            prev = hash;
            Stored {
                entry: e.clone(),
                hash,
            }
        })
        .collect()
}

fn entry(seq: Seq, payload: Payload) -> Entry {
    Entry {
        seq,
        epoch: 1,
        payload,
    }
}

fn count_entries(db: &Path, key: &str, max_seq: i64) -> i64 {
    let conn = rusqlite::Connection::open(db).unwrap();
    conn.query_row(
        "SELECT count(*) FROM entries WHERE key = ?1 AND seq <= ?2",
        rusqlite::params![key, max_seq],
        |r| r.get(0),
    )
    .unwrap()
}

/// After compaction the covered entries stay on disk until a later commit
/// deletes them. Every read path must ignore them, including after a reopen
/// (which re-discovers them), and the next write must collect them.
#[test]
fn compacted_entries_are_invisible_and_collected_lazily() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("gc.sqlite");
    // Collection disabled at first, so the leftover entries stay put.
    let pinned = SqliteConfig {
        compact_entries: 4,
        compact_bytes: 0,
        gc_chunk: 0,
        ..SqliteConfig::default()
    };
    let entries = vec![
        entry(1, Payload::EpochStart),
        entry(2, turn(512, 2, &[1], 1, Some(100))),
        entry(3, turn(512, 2, &[2], 2, Some(200))),
        entry(4, turn(512, 2, &[1], 3, Some(300))),
        entry(5, turn(512, 2, &[2], 4, Some(400))),
        entry(6, turn(512, 2, &[1], 5, Some(600))),
    ];
    let stored = chain_of(&entries);
    let req = |prev: Option<&Stored>, es: &[Entry], commit: Seq| AppendRequest {
        leader_epoch: 1,
        prev_seq: prev.map_or(0, |s| s.entry.seq),
        prev_hash: prev.map_or(Hash::GENESIS, |s| s.hash),
        entries: es.to_vec(),
        commit,
    };
    let key = "k".to_string();
    let check = |r: &SqliteReplica| {
        assert_eq!(r.base("k").unwrap().unwrap().pos, stored[4].pos());
        assert_eq!(
            r.base("k").unwrap().unwrap().image,
            materialize(&entries[..5]).unwrap()
        );
        assert_eq!(r.read("k", 6, 10).unwrap(), Vec::new());
        assert_eq!(
            r.read("k", 5, 10),
            Err(ReplicaError::Invalid("compacted".into()))
        );
        assert_eq!(
            r.hints(std::slice::from_ref(&key)).unwrap(),
            vec![Some(KeyHint {
                last: stored[4].pos(),
                due: Some(400),
            })]
        );
        assert_eq!(r.due(1_000, 10).unwrap(), vec![("k".to_string(), 400)]);
        assert_eq!(
            r.seal("k", 1).unwrap(),
            SealReply::Sealed {
                promised: 1,
                last: Some(stored[4].pos()),
                base: Some(stored[4].pos()),
            }
        );
    };

    {
        let r = SqliteReplica::open_with(&db, pinned.clone()).unwrap();
        assert_eq!(
            r.append("k", &req(None, &entries[..5], 5)).unwrap(),
            AppendReply::Ok { matched: 5 }
        );
        r.wait_for_compactions();
        // The base covers 1..=5, and the covered entries are still on disk.
        assert_eq!(count_entries(&db, "k", 5), 5);
        check(&r);
    }

    // Reopen: loading the key must skip the leftover entries, not report a gap.
    {
        let r = SqliteReplica::open_with(&db, pinned.clone()).unwrap();
        check(&r);
        assert_eq!(count_entries(&db, "k", 5), 5);
    }
    let version: i64 = rusqlite::Connection::open(&db)
        .unwrap()
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 4);

    // With collection on, the leftovers discovered at open are deleted once
    // the writer is idle, without any request.
    let r = SqliteReplica::open_with(
        &db,
        SqliteConfig {
            gc_chunk: 2,
            ..pinned
        },
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while count_entries(&db, "k", 5) > 0 {
        assert!(Instant::now() < deadline, "idle collection never ran");
        thread::sleep(Duration::from_millis(5));
    }
    check(&r);
    assert_eq!(
        rusqlite::Connection::open(&db)
            .unwrap()
            .query_row("SELECT count(*) FROM entries", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        r.append("k", &req(Some(&stored[4]), &entries[5..], 5))
            .unwrap(),
        AppendReply::Ok { matched: 6 }
    );
    assert_eq!(count_entries(&db, "k", 5), 0);
    assert_eq!(r.read("k", 6, 10).unwrap(), vec![stored[5].clone()]);
    assert_eq!(r.due(1_000, 10).unwrap(), vec![("k".to_string(), 600)]);
}

#[test]
fn format_3_upgrades_in_place_and_unknown_formats_are_refused() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("v3.sqlite");
    drop(SqliteReplica::open(&db).unwrap());
    let set_version = |v: i64| {
        rusqlite::Connection::open(&db)
            .unwrap()
            .pragma_update(None, "user_version", v)
            .unwrap();
    };
    set_version(3);
    drop(SqliteReplica::open(&db).unwrap());
    let version: i64 = rusqlite::Connection::open(&db)
        .unwrap()
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 4);

    set_version(5);
    let err = SqliteReplica::open(&db).err().expect("format 5 is refused");
    assert!(err.to_string().contains("format 5"), "{err}");
}

/// Background checkpoints must still let SQLite restart the WAL: the WAL
/// stays far below the volume written, and every entry survives a reopen.
#[test]
fn background_checkpoints_restart_the_wal_and_keep_it_bounded() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("wal.sqlite");
    let wal = dir.path().join("wal.sqlite-wal");
    let cfg = SqliteConfig {
        compact_entries: 0,
        compact_bytes: 0,
        checkpoint_frames: 256,
        ..SqliteConfig::default()
    };
    let store = Arc::new(SqliteReplica::open_with(&db, cfg.clone()).unwrap());
    // Four keys append concurrently, so commits overlap the background
    // checkpoints; about 38 MiB of page images, far more than the WAL may hold.
    let done = Arc::new(AtomicBool::new(false));
    let sampler = {
        let done = Arc::clone(&done);
        let wal = wal.clone();
        thread::spawn(move || {
            let mut largest = 0;
            while !done.load(Ordering::Relaxed) {
                largest = largest.max(std::fs::metadata(&wal).map_or(0, |m| m.len()));
                thread::sleep(Duration::from_millis(2));
            }
            largest
        })
    };
    let writers: Vec<_> = (0..4u32)
        .map(|k| {
            let reps = as_replicas(std::slice::from_ref(&store));
            thread::spawn(move || {
                let key = format!("k{k}");
                let mut leader = Leader::recover(&key, 1, reps).unwrap();
                let mut payloads = Vec::new();
                for round in 0..75u32 {
                    let batch: Vec<Payload> = (0..8)
                        .map(|i| turn(16384, 1, &[1], (k * 64 + round * 8 + i) as u8, None))
                        .collect();
                    payloads.extend(batch.iter().cloned());
                    leader.append_batch(batch).unwrap();
                }
                (key, payloads)
            })
        })
        .collect();
    let histories: Vec<(String, Vec<Payload>)> =
        writers.into_iter().map(|w| w.join().unwrap()).collect();
    done.store(true, Ordering::Relaxed);
    let largest_wal = sampler.join().unwrap();

    let st = store.stats();
    if store.background_checkpoints() {
        assert!(st.bg_checkpoints > 0, "{st:?}");
    } else {
        // SQLite without the WAL-reset fix: only the writer checkpoints.
        assert!(st.checkpoints > 0 && st.bg_checkpoints == 0, "{st:?}");
    }
    assert!(
        largest_wal < 24 * 1024 * 1024,
        "WAL reached {largest_wal} bytes: {st:?}"
    );
    eprintln!("largest WAL {largest_wal} bytes; {st:?}");
    drop(store);

    let store = Arc::new(SqliteReplica::open_with(&db, cfg).unwrap());
    for (key, payloads) in &histories {
        let (image, turns) = recover_image(key, 2, as_replicas(std::slice::from_ref(&store)));
        assert_eq!(turns, payloads.len() as u64, "{key}");
        assert_eq!(image, image_of(payloads), "{key}");
    }
}

fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

fn spawn_replica(db: &Path, addr: SocketAddr) -> Child {
    let child = Command::new(env!("CARGO_BIN_EXE_regional-replica"))
        .env("REPLICA_DB", db)
        .env("REPLICA_BIND", addr.to_string())
        .env("REPLICA_TOKEN", TOKEN)
        // Small thresholds so kills land during folds, compaction applies,
        // garbage collection and checkpoint cycles.
        .env("REPLICA_COMPACT_ENTRIES", "8")
        .env("REPLICA_COMPACT_BYTES", "0")
        .env("REPLICA_CHECKPOINT_FRAMES", "64")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn regional-replica");
    let deadline = Instant::now() + Duration::from_secs(20);
    while TcpStream::connect(addr).is_err() {
        assert!(Instant::now() < deadline, "replica did not start");
        thread::sleep(Duration::from_millis(20));
    }
    child
}

/// Per key: every payload sent, and how many were acknowledged.
#[derive(Default)]
struct History {
    sent: Vec<Payload>,
    acked: usize,
}

/// The recovered state must contain every acknowledged turn, and at most the
/// one unacknowledged turn that was in flight at the kill.
fn assert_recovered(key: &str, h: &History, image: &[u8], turns: u64) {
    let turns = turns as usize;
    assert!(
        turns == h.acked || (turns == h.acked + 1 && turns <= h.sent.len()),
        "{key}: recovered {turns} turns, acked {} of {} sent",
        h.acked,
        h.sent.len()
    );
    assert_eq!(image, image_of(&h.sent[..turns]), "{key}: image");
}

/// SIGKILL the replica process while several keys append large turns, so the
/// kill lands during group commits, background folds, compaction applies,
/// garbage collection and background checkpoints. Nothing acknowledged may
/// be lost, across repeated kills and a final in-process reopen.
#[cfg(unix)]
#[test]
fn sigkill_during_compaction_and_checkpoints_loses_no_acknowledged_append() {
    const KEYS: usize = 4;
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("crash.sqlite");
    let histories: Vec<Arc<Mutex<History>>> = (0..KEYS).map(|_| Arc::default()).collect();

    for cycle in 0..3u64 {
        let addr = free_addr();
        let mut child = spawn_replica(&db, addr);
        let client =
            HttpReplica::with_timeout(&format!("http://{addr}"), TOKEN, Duration::from_secs(10))
                .unwrap();
        let reps: Vec<Arc<dyn Replica>> = vec![Arc::new(client)];
        let stop = Arc::new(AtomicBool::new(false));
        // Set just before the kill: only then may an append lose its quorum.
        let killed = Arc::new(AtomicBool::new(false));
        let (ready_tx, ready_rx) = mpsc::channel();
        let workers: Vec<_> = (0..KEYS)
            .map(|k| {
                let reps = reps.clone();
                let stop = Arc::clone(&stop);
                let killed = Arc::clone(&killed);
                let ready_tx = ready_tx.clone();
                let history = Arc::clone(&histories[k]);
                thread::spawn(move || {
                    let key = format!("crash/{k}");
                    let mut leader = Leader::recover(&key, cycle + 1, reps).unwrap();
                    {
                        let mut h = history.lock().unwrap();
                        let (image, turns) = leader_image(&mut leader);
                        assert_recovered(&key, &h, &image, turns);
                        // A durable in-flight turn is now part of the history.
                        let turns = turns as usize;
                        h.sent.truncate(turns);
                        h.acked = turns;
                    }
                    ready_tx.send(()).unwrap();
                    let mut i = 0u32;
                    while !stop.load(Ordering::Relaxed) {
                        // Sorted: the run wraps past page 40 every eighth turn,
                        // and deltas need strictly increasing page numbers.
                        let mut pages: Vec<u32> = (0..6).map(|p| 1 + (i * 5 + p) % 40).collect();
                        pages.sort_unstable();
                        let p = turn(4096, 40, &pages, (i as usize * 7 + k) as u8, Some(i as i64));
                        history.lock().unwrap().sent.push(p.clone());
                        match leader.append(p) {
                            Ok(_) => {}
                            // The kill: the only replica stopped answering.
                            Err(LeaderError::NoQuorum(_)) if killed.load(Ordering::SeqCst) => break,
                            Err(e) => panic!("{key} turn {i}: {e}"),
                        }
                        history.lock().unwrap().acked += 1;
                        i += 1;
                    }
                })
            })
            .collect();
        drop(ready_tx);
        // Start the kill timer once every worker has recovered, so the kill
        // never interrupts a recovery.
        let ready = (0..KEYS).all(|_| ready_rx.recv_timeout(Duration::from_secs(60)).is_ok());
        if ready {
            thread::sleep(Duration::from_millis(1500 + 400 * cycle));
        }
        killed.store(true, Ordering::SeqCst);
        child.kill().unwrap();
        child.wait().unwrap();
        stop.store(true, Ordering::Relaxed);
        for w in workers {
            w.join().unwrap();
        }
        assert!(ready, "cycle {cycle}: a worker did not recover");
    }

    let store = Arc::new(SqliteReplica::open(&db).unwrap());
    // The killed replicas ran the same default config, so the kills landed
    // with background checkpoints enabled.
    assert!(store.background_checkpoints());
    let mut total = 0;
    for (k, history) in histories.iter().enumerate() {
        let key = format!("crash/{k}");
        let h = history.lock().unwrap();
        let (image, turns) = recover_image(&key, 100, as_replicas(std::slice::from_ref(&store)));
        assert_recovered(&key, &h, &image, turns);
        total += h.acked;
    }
    assert!(total > 0, "no turns acknowledged");
    store.wait_for_compactions();
    let bases = (0..KEYS)
        .filter(|k| store.base(&format!("crash/{k}")).unwrap().is_some())
        .count();
    eprintln!("acknowledged {total} turns; {bases}/{KEYS} keys compacted");
}
