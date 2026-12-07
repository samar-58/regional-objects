//! Local turn work on the hot owner path: object templates, cached
//! statements and their safety, plus ignored benchmarks.
//!
//! `cargo test -p regional-runtime --features replicated-log --release \
//!   --test local_stage -- --ignored --nocapture --test-threads=1` prints
//! per-turn stage percentiles for a hot key and for first-touch objects, on v1 and v2
//! (`BENCH_TURNS`, `BENCH_V1=0`, `BENCH_PAYLOAD`, `BENCH_FSYNC` threads of
//! write+F_FULLFSYNC noise), SQLite heap over a cache-thrashing key mix
//! (`bench_hot_memory`), and raw WAL commit cost by checkpoint mode under
//! replica-like fsync noise (`bench_wal_commit_modes`, `BENCH_NOISE`).
//! The benchmarks load the disk and read process-wide memory counters, so
//! run them one at a time: add `--test-threads=1`, or name one benchmark,
//! e.g. `... --test local_stage bench_hot_memory -- --ignored --nocapture`.
#![cfg(feature = "replicated-log")]

mod common;

use std::sync::Arc;
use std::time::Instant;

use common::config;
use regional_log::{MemReplica, Replica};
use regional_runtime::{CommitMetricsSnapshot, LogBackend, Runtime, SqliteAuthority};
use serde_json::{json, Value};
use tempfile::tempdir;

fn log_runtime(dir: &std::path::Path, replicas: &[Arc<MemReplica>]) -> Runtime {
    let epochs = Arc::new(SqliteAuthority::open(&dir.join("epochs.sqlite"), 2).unwrap());
    let replicas = replicas
        .iter()
        .map(|r| Arc::clone(r) as Arc<dyn Replica>)
        .collect();
    let backend = Arc::new(LogBackend::new(epochs, replicas));
    Runtime::open_with_backend(backend, dir, config()).unwrap()
}

fn replicas() -> Vec<Arc<MemReplica>> {
    (0..3).map(|_| Arc::new(MemReplica::new())).collect()
}

fn stage_ns(s: &CommitMetricsSnapshot, name: &str) -> u64 {
    s.stages
        .iter()
        .find(|m| m.stage == name)
        .map_or(0, |m| m.nanoseconds_total)
}

const STAGES: [&str; 5] = [
    "head",
    "local_stage",
    "apply",
    "sqlite_commit",
    "snapshot_read",
];

/// Per-turn stage samples in microseconds, from metric deltas around each
/// sequential turn.
#[derive(Default)]
struct Samples {
    stages: Vec<Vec<f64>>,
    total: Vec<f64>,
}

impl Samples {
    fn run(&mut self, rt: &Runtime, f: impl FnOnce()) {
        if self.stages.is_empty() {
            self.stages = vec![Vec::new(); STAGES.len()];
        }
        let before = rt.commit_metrics();
        let start = Instant::now();
        f();
        let total = start.elapsed().as_nanos() as f64 / 1e3;
        let after = rt.commit_metrics();
        for (i, s) in STAGES.iter().enumerate() {
            let d = stage_ns(&after, s) - stage_ns(&before, s);
            self.stages[i].push(d as f64 / 1e3);
        }
        self.total.push(total);
    }

    fn report(&self, label: &str) {
        println!("{label} ({} turns), microseconds:", self.total.len());
        let row = |name: &str, v: &[f64]| {
            let mut v = v.to_vec();
            v.sort_by(f64::total_cmp);
            let q = |p: f64| v[((v.len() - 1) as f64 * p) as usize];
            let mean = v.iter().sum::<f64>() / v.len() as f64;
            println!(
                "  {name:14} mean {mean:8.1}  p50 {:8.1}  p90 {:8.1}  p99 {:8.1}  max {:8.1}",
                q(0.5),
                q(0.9),
                q(0.99),
                v[v.len() - 1]
            );
        };
        for (i, s) in STAGES.iter().enumerate() {
            row(s, &self.stages[i]);
        }
        row("send", &self.total);
    }
}

/// Background write+fsync loops on the same volume (BENCH_FSYNC threads),
/// standing in for replica fsyncs on a shared SSD.
struct FsyncNoise {
    stop: Arc<std::sync::atomic::AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
    _dir: tempfile::TempDir,
}

impl FsyncNoise {
    fn start() -> Self {
        use std::io::Write;
        let n: usize = std::env::var("BENCH_FSYNC")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let dir = tempdir().unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let threads = (0..n)
            .map(|i| {
                let stop = Arc::clone(&stop);
                let path = dir.path().join(format!("noise-{i}"));
                std::thread::spawn(move || {
                    let mut f = std::fs::File::create(&path).unwrap();
                    let page = vec![7u8; 64 * 1024];
                    let mut written = 0;
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        f.write_all(&page).unwrap();
                        f.sync_data().unwrap();
                        written += page.len();
                        if written > 64 << 20 {
                            f.set_len(0).unwrap();
                            f = std::fs::File::create(&path).unwrap();
                            written = 0;
                        }
                    }
                })
            })
            .collect();
        Self {
            stop,
            threads,
            _dir: dir,
        }
    }
}

impl Drop for FsyncNoise {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

fn request(i: usize) -> Value {
    static PAD: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let pad = PAD.get_or_init(|| {
        "x".repeat(
            std::env::var("BENCH_PAYLOAD")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
        )
    });
    json!({"type": "Request", "request_id": format!("r{i}"), "expires_at": 4_000_000_000i64, "payload": {"amount": i, "note": "qualification-like payload", "pad": pad}})
}

fn approve(i: usize) -> Value {
    json!({"type": "Approve", "request_id": format!("r{i}"), "by": "bench"})
}

fn hot_key(rt: &Runtime, label: &str, turns: usize) {
    let key = "approval/bench/hot";
    let mut s = Samples::default();
    // Warm up: first touch plus enough turns to reach a steady WAL cycle.
    for i in 0..200 {
        rt.send(
            key,
            &format!("w{i}"),
            if i % 2 == 0 {
                request(i)
            } else {
                approve(i - 1)
            },
        )
        .unwrap();
    }
    for i in 200..200 + turns {
        let cmd = if i % 2 == 0 {
            request(i)
        } else {
            approve(i - 1)
        };
        s.run(rt, || {
            rt.send(key, &format!("e{i}"), cmd).unwrap();
        });
    }
    s.report(label);
}

fn first_touch(rt: &Runtime, label: &str, keys: usize) {
    let mut s = Samples::default();
    for i in 0..keys {
        s.run(rt, || {
            rt.send(&format!("approval/bench/k{i}"), "e0", request(0))
                .unwrap();
        });
    }
    s.report(label);
}

#[test]
#[ignore = "benchmark; run with --release -- --ignored --nocapture"]
fn bench_local_stage() {
    let turns = std::env::var("BENCH_TURNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4000);
    let _noise = FsyncNoise::start();
    {
        let dir = tempdir().unwrap();
        let rt = log_runtime(dir.path(), &replicas());
        hot_key(&rt, "v2 hot key", turns);
        first_touch(&rt, "v2 first touch", 500);
    }
    if std::env::var("BENCH_V1").as_deref() != Ok("0") {
        let dir = tempdir().unwrap();
        let rt = Runtime::open_worker(&dir.path().join("authority.sqlite"), config()).unwrap();
        hot_key(&rt, "v1 hot key", turns);
        first_touch(&rt, "v1 first touch", 500);
    }
}

fn rss_mib() -> f64 {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<f64>()
        .unwrap_or(0.0)
        / 1024.0
}

fn sqlite_mib() -> f64 {
    // SAFETY: reads a global counter.
    (unsafe { rusqlite::ffi::sqlite3_memory_used() }) as f64 / (1024.0 * 1024.0)
}

/// The soak's cache-thrashing mix: more cold keys than cache slots, round
/// robin, plus a few hot keys. Prints SQLite heap and RSS as it goes.
#[test]
#[ignore = "benchmark; run with --release -- --ignored --nocapture"]
fn bench_hot_memory() {
    let passes: usize = std::env::var("BENCH_PASSES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(6);
    let dir = tempdir().unwrap();
    let rt = log_runtime(dir.path(), &replicas());
    let cold = 1056;
    let mut hot_turns = 0;
    let base = sqlite_mib();
    println!("start: sqlite {base:.1} MiB, rss {:.1} MiB", rss_mib());
    let mut peak: f64 = 0.0;
    for pass in 0..passes {
        for i in 0..cold {
            let key = format!("approval/bench/c{i}");
            let n = pass * cold + i;
            rt.send(
                &key,
                &format!("p{pass}"),
                if pass % 2 == 0 {
                    request(pass)
                } else {
                    approve(pass - 1)
                },
            )
            .unwrap();
            if n % 20 == 0 {
                // Four hot keys in turn; each opens a request on one visit
                // and approves it on the next.
                let key = format!("approval/bench/h{}", hot_turns % 4);
                let round = hot_turns / 4;
                let cmd = if round % 2 == 0 {
                    request(round)
                } else {
                    approve(round - 1)
                };
                rt.send(&key, &format!("h{hot_turns}"), cmd).unwrap();
                hot_turns += 1;
            }
            peak = peak.max(sqlite_mib());
        }
        if pass + 1 < passes {
            continue;
        }
        println!(
            "pass {pass}: sqlite {:.1} MiB (peak {peak:.1}), rss {:.1} MiB",
            sqlite_mib(),
            rss_mib()
        );
    }
}

/// Replica-like noise: SQLite WAL databases with synchronous = FULL, each
/// committing a 4 KiB row in a loop.
struct ReplicaNoise {
    stop: Arc<std::sync::atomic::AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
    _dir: tempfile::TempDir,
}

impl ReplicaNoise {
    fn start(n: usize) -> Self {
        let dir = tempdir().unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let threads = (0..n)
            .map(|i| {
                let stop = Arc::clone(&stop);
                let path = dir.path().join(format!("replica-{i}.sqlite"));
                std::thread::spawn(move || {
                    let conn = rusqlite::Connection::open(&path).unwrap();
                    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
                    conn.pragma_update(None, "synchronous", "FULL").unwrap();
                    conn.execute_batch("CREATE TABLE t (b BLOB)").unwrap();
                    let mut n = 0u64;
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        conn.execute("INSERT INTO t VALUES (randomblob(4096))", [])
                            .unwrap();
                        n += 1;
                        if n.is_multiple_of(2000) {
                            conn.execute("DELETE FROM t", []).unwrap();
                        }
                    }
                })
            })
            .collect();
        Self {
            stop,
            threads,
            _dir: dir,
        }
    }
}

impl Drop for ReplicaNoise {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

fn pct(mut v: Vec<f64>) -> String {
    v.sort_by(f64::total_cmp);
    let q = |p: f64| v[((v.len() - 1) as f64 * p) as usize];
    format!(
        "mean {:8.1}  p50 {:7.1}  p90 {:7.1}  p99 {:8.1}  max {:8.1}",
        v.iter().sum::<f64>() / v.len() as f64,
        q(0.5),
        q(0.9),
        q(0.99),
        v[v.len() - 1]
    )
}

/// Raw commit cost of a 3-page write on an object database under replica
/// noise, for WAL truncation versus in-place WAL reuse.
#[test]
#[ignore = "experiment; run with --release -- --ignored --nocapture"]
fn bench_wal_commit_modes() {
    let noise: usize = std::env::var("BENCH_NOISE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3);
    let _noise = ReplicaNoise::start(noise);
    let _full = FsyncNoise::start();
    std::thread::sleep(std::time::Duration::from_millis(300));
    for mode in ["truncate", "reuse", "delete-journal"] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("obj.sqlite");
        let conn = if mode == "delete-journal" {
            let c = rusqlite::Connection::open(&path).unwrap();
            c.pragma_update(None, "journal_mode", "DELETE").unwrap();
            c.pragma_update(None, "synchronous", "OFF").unwrap();
            c
        } else {
            regional_log::open_object_db(&path).unwrap()
        };
        conn.execute_batch("CREATE TABLE r (id INTEGER PRIMARY KEY, b BLOB); CREATE TABLE m (id INTEGER PRIMARY KEY, n INTEGER); INSERT INTO m VALUES (1, 0);").unwrap();
        let mut commits = Vec::new();
        for i in 0..3000 {
            conn.execute_batch("BEGIN IMMEDIATE").unwrap();
            conn.execute("INSERT INTO r (b) VALUES (randomblob(600))", [])
                .unwrap();
            conn.execute("DELETE FROM r WHERE id <= ?1", [i - 200])
                .unwrap();
            conn.execute("UPDATE m SET n = n + 1", []).unwrap();
            let t = Instant::now();
            conn.execute_batch("COMMIT").unwrap();
            commits.push(t.elapsed().as_nanos() as f64 / 1e3);
            if i % 85 == 84 {
                match mode {
                    "truncate" => conn
                        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
                        .unwrap(),
                    "reuse" => conn
                        .query_row("PRAGMA wal_checkpoint(RESTART)", [], |_| Ok(()))
                        .unwrap(),
                    _ => {}
                }
            }
        }
        println!("{mode:15} commit us: {}", pct(commits));
    }
}

// ----- regression tests ---------------------------------------------------

struct Log {
    dir: tempfile::TempDir,
    replicas: Vec<Arc<MemReplica>>,
}

impl Log {
    fn new() -> Self {
        Self {
            dir: tempdir().unwrap(),
            replicas: replicas(),
        }
    }

    /// A fresh worker (own local directory) on the shared log and epochs.
    fn worker(&self) -> (Runtime, Arc<LogBackend>) {
        let epochs =
            Arc::new(SqliteAuthority::open(&self.dir.path().join("epochs.sqlite"), 2).unwrap());
        let replicas = self
            .replicas
            .iter()
            .map(|r| Arc::clone(r) as Arc<dyn Replica>)
            .collect();
        let backend = Arc::new(LogBackend::new(epochs, replicas));
        let rt = Runtime::open_with_backend(
            Arc::clone(&backend) as Arc<dyn regional_runtime::Backend>,
            self.dir.path(),
            config(),
        )
        .unwrap();
        (rt, backend)
    }

    /// The one open local copy in this log's worker directories.
    fn local_copy(&self) -> std::path::PathBuf {
        fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for e in std::fs::read_dir(dir).unwrap().flatten() {
                let p = e.path();
                let name = e.file_name().to_string_lossy().into_owned();
                if p.is_dir() {
                    walk(&p, out);
                } else if name.starts_with("hot-") && name.ends_with(".sqlite") {
                    out.push(p);
                }
            }
        }
        let mut found = Vec::new();
        walk(self.dir.path(), &mut found);
        assert_eq!(found.len(), 1, "{found:?}");
        found.pop().unwrap()
    }
}

/// Every table's rows, in schema order. Equal dumps plus a clean integrity
/// check mean the replicated image holds exactly the local state.
fn dump(conn: &rusqlite::Connection) -> Vec<String> {
    let tables: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let mut out: Vec<String> = conn
        .prepare("SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY name")
        .unwrap()
        .query_map([], |r| {
            Ok(format!(
                "{:?}",
                (0..4)
                    .map(|i| r.get::<_, rusqlite::types::Value>(i))
                    .collect::<rusqlite::Result<Vec<_>>>()?
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    for t in tables {
        let mut stmt = conn
            .prepare(&format!("SELECT * FROM \"{t}\" ORDER BY rowid"))
            .unwrap();
        let n = stmt.column_count();
        let rows = stmt
            .query_map([], |r| {
                Ok(format!(
                    "{t}: {:?}",
                    (0..n)
                        .map(|i| r.get::<_, rusqlite::types::Value>(i))
                        .collect::<rusqlite::Result<Vec<_>>>()?
                ))
            })
            .unwrap();
        out.extend(rows.map(Result::unwrap));
    }
    out
}

/// The published image of `key` is at `revision`, passes an integrity check
/// and holds exactly what the open local copy holds.
fn assert_image_matches_local(log: &Log, backend: &LogBackend, key: &str, revision: i64) {
    use regional_runtime::Backend;
    let (rev, image, _) = backend.load(key).unwrap().expect("published");
    assert_eq!(rev, revision);
    let scratch = tempdir().unwrap();
    let path = scratch.path().join("image.sqlite");
    std::fs::write(&path, &image).unwrap();
    let published = rusqlite::Connection::open(&path).unwrap();
    let check: String = published
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok");
    // A second connection on the owner's open copy reads its committed state
    // through the shared WAL index. Never let it checkpoint on close.
    let local = rusqlite::Connection::open_with_flags(
        log.local_copy(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    local
        .set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        )
        .unwrap();
    assert_eq!(dump(&published), dump(&local));
    let count = |c: &rusqlite::Connection| -> i64 {
        c.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap()
    };
    assert_eq!(count(&published), count(&local));
}

/// A new object starts from the header template. Its first delta must still
/// carry page 1 and every schema page, so the image a replica materializes
/// from an empty file equals the owner's copy, before and after the capture
/// checkpoints and across a restart that discards the local copy.
#[test]
fn first_turn_from_template_replays_exactly() {
    let log = Log::new();
    let key = "approval/acme/template";
    let (rt, backend) = log.worker();
    rt.send(key, "e0", request(0)).unwrap();
    assert_image_matches_local(&log, &backend, key, 1);
    // Copies installed from staged files must stay private to this user.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let copy = log.local_copy();
        let hot_dir = copy.parent().unwrap();
        assert_eq!(hot_dir.file_name().unwrap(), "hot");
        // Both the worker directory (holding `.owner`) and `hot`.
        for d in [hot_dir, hot_dir.parent().unwrap()] {
            let mode = std::fs::metadata(d).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700, "{} mode {mode:o}", d.display());
        }
    }
    // Several checkpoint cycles of the capture (256 frames each).
    for i in 1..400 {
        let cmd = if i % 2 == 0 {
            request(i)
        } else {
            approve(i - 1)
        };
        rt.send(key, &format!("e{i}"), cmd).unwrap();
    }
    assert_image_matches_local(&log, &backend, key, 400);
    let state = rt.inspect(key).unwrap().unwrap();
    drop(rt);
    drop(backend);

    // A restarted worker trusts nothing local: its directory is new and the
    // object comes back from the log.
    let (rt, backend) = log.worker();
    assert_eq!(rt.inspect(key).unwrap().unwrap(), state);
    assert_eq!(rt.receipt(key, "e0").unwrap().unwrap()["revision"], 1);
    rt.send(key, "e400", request(400)).unwrap();
    assert_image_matches_local(&log, &backend, key, 401);
}

/// One command sequence that changes the handler's schema mid-life, rolls
/// back handler writes, replays, conflicts and delivers an alarm, so cached
/// statements are re-prepared, reset and reused on every path.
fn statement_paths(rt: &Runtime, key: &str) -> Vec<Value> {
    let mut out = vec![
        rt.send(key, "a", json!({"add": 1})).unwrap(),
        rt.send(key, "b", json!({"blob": 100})).unwrap(),
        rt.send(key, "c", json!({"add": 2})).unwrap(),
    ];
    match rt.send(key, "d", json!({"fail": "nope"})) {
        Err(regional_runtime::Error::Rejected { receipt, .. }) => out.push(receipt),
        other => panic!("expected a rejection, got {other:?}"),
    }
    // A panicking handler rolls its transaction back and commits nothing.
    match rt.send(key, "e", json!({"add": 50, "panic": true})) {
        Err(regional_runtime::Error::Handler(m)) => out.push(json!(m)),
        other => panic!("expected a handler error, got {other:?}"),
    }
    out.push(rt.send(key, "a", json!({"add": 1})).unwrap());
    assert!(matches!(
        rt.send(key, "a", json!({"add": 5})),
        Err(regional_runtime::Error::EventConflict { .. })
    ));
    out.push(rt.send(key, "f", json!({"alarm": 10})).unwrap());
    assert_eq!(rt.tick(20).unwrap(), 1);
    out.push(rt.receipt(key, "rt:alarm:bump").unwrap().unwrap());
    out.push(rt.send(key, "g", json!({"add": 3})).unwrap());
    out.push(rt.inspect(key).unwrap().unwrap());
    out.push(json!(rt.events(key, 0, 100).unwrap().unwrap()));
    out
}

#[test]
fn cached_statements_match_v1_on_every_path() {
    let key = "counter/acme/statements";
    let log = Log::new();
    let (rt, backend) = log.worker();
    let v2 = statement_paths(&rt, key);
    assert_image_matches_local(&log, &backend, key, 7);

    let dir = tempdir().unwrap();
    let v1 = Runtime::open_worker(&dir.path().join("authority.sqlite"), config()).unwrap();
    assert_eq!(statement_paths(&v1, key), v2);
    assert_eq!(v2[v2.len() - 2], json!({"n": 106}));
}
