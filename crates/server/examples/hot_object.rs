//! Hot-object benchmark (v2 plan step 3.3): concurrent callers drive one
//! object through the runtime, `LogBackend` and three HTTP replicas.
//!
//! ```sh
//! cargo run --release -p regional-server --example hot_object
//! HOT_CALLERS=64 HOT_SECONDS=10 HOT_KEYS=1 cargo run --release -p regional-server --example hot_object
//! HOT_BACKEND=sqlite cargo run --release -p regional-server --example hot_object   # v1 reference
//! ```
//!
//! Every replica is a real `SqliteReplica` (WAL, `synchronous = FULL`) behind
//! the HTTP server, on loopback, in this process. Each turn writes a 1 KiB
//! value into one of 64 rows of the object's table, with a fresh event ID.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use regional_log::Replica;
use regional_replica::{server, HttpReplica, SqliteReplica};
use regional_runtime::{Config, Handler, LogBackend, Registry, Runtime, SqliteAuthority};
use rusqlite::Transaction;
use serde_json::{json, Value};

const TOKEN: &str = "hot-object-benchmark-token-0123456789";

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let callers = env("HOT_CALLERS", 32) as usize;
    let seconds = env("HOT_SECONDS", 10);
    let keys = env("HOT_KEYS", 1).max(1) as usize;
    let dir = tempfile::tempdir().unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();

    let mut replicas: Vec<Arc<dyn Replica>> = Vec::new();
    for i in 0..3 {
        let replica =
            Arc::new(SqliteReplica::open(dir.path().join(format!("r{i}.sqlite"))).unwrap());
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        rt.spawn(async move {
            server::serve(listener, replica, TOKEN, std::future::pending())
                .await
                .unwrap();
        });
        replicas.push(Arc::new(
            HttpReplica::new(&format!("http://{addr}"), TOKEN).unwrap(),
        ));
    }
    let epochs = Arc::new(SqliteAuthority::open(&dir.path().join("epochs.sqlite"), 1).unwrap());
    let backend = Arc::new(LogBackend::new(epochs, replicas));
    let mut registry = Registry::builtin();
    registry.register("bench", Bench).unwrap();
    let mut config = Config {
        registry,
        limits: Default::default(),
    };
    config.limits.max_waiters_per_key = callers + 8;
    config.limits.max_inflight = callers + 8;
    // HOT_BACKEND=sqlite runs the v1 snapshot path on a local SQLite
    // authority instead, for comparison.
    let runtime = Arc::new(match std::env::var("HOT_BACKEND").as_deref() {
        Ok("sqlite") => Runtime::open_worker(&dir.path().join("v1.sqlite"), config).unwrap(),
        _ => Runtime::open_with_backend(backend, dir.path(), config).unwrap(),
    });

    let payload = "x".repeat(1024);
    // Warm every key so the measurement excludes first takeover.
    for k in 0..keys {
        runtime
            .send(
                &format!("bench/acme/k{k}"),
                "warm",
                request("warm", &payload),
            )
            .unwrap();
    }

    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let latencies = Arc::new(Mutex::new(Vec::<u64>::new()));
    let start = Instant::now();
    let handles: Vec<_> = (0..callers)
        .map(|c| {
            let (runtime, stop, done, failed, latencies, payload) = (
                Arc::clone(&runtime),
                Arc::clone(&stop),
                Arc::clone(&done),
                Arc::clone(&failed),
                Arc::clone(&latencies),
                payload.clone(),
            );
            std::thread::spawn(move || {
                let key = format!("bench/acme/k{}", c % keys);
                let mut local = Vec::new();
                let mut n = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let id = format!("c{c}-{n}");
                    n += 1;
                    let t = Instant::now();
                    match runtime.send(&key, &id, request(&id, &payload)) {
                        Ok(_) => {
                            local.push(t.elapsed().as_micros() as u64);
                            done.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(_) => {
                            failed.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                latencies.lock().unwrap().extend(local);
            })
        })
        .collect();
    std::thread::sleep(Duration::from_secs(seconds));
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }
    let elapsed = start.elapsed().as_secs_f64();
    let mut lat = latencies.lock().unwrap().clone();
    lat.sort_unstable();
    let pct = |p: f64| {
        lat.get(((lat.len() as f64 * p) as usize).min(lat.len().saturating_sub(1)))
            .map_or(0.0, |us| *us as f64 / 1000.0)
    };
    let publishes = runtime
        .commit_metrics()
        .stages
        .iter()
        .find(|s| s.stage == "publish")
        .map_or(0, |s| s.count);
    let turns = done.load(Ordering::Relaxed);
    println!(
        "backend={} keys={keys} callers={callers} seconds={elapsed:.1} turns={turns} failed={} \
         throughput={:.0}/s per_key={:.0}/s p50={:.2}ms p95={:.2}ms p99={:.2}ms max={:.2}ms \
         groups={publishes} turns_per_group={:.1}",
        std::env::var("HOT_BACKEND").unwrap_or_else(|_| "log".into()),
        failed.load(Ordering::Relaxed),
        turns as f64 / elapsed,
        turns as f64 / elapsed / keys as f64,
        pct(0.50),
        pct(0.95),
        pct(0.99),
        pct(1.0),
        turns as f64 / publishes.max(1) as f64,
    );
}

fn request(id: &str, payload: &str) -> Value {
    json!({"slot": id.len() as i64 + id.bytes().map(i64::from).sum::<i64>(), "value": payload})
}

/// Writes `value` into row `slot % 64`, so state stays bounded.
struct Bench;

impl Handler for Bench {
    fn apply(&self, tx: &Transaction<'_>, cmd: &Value) -> Result<Value, String> {
        tx.execute_batch("CREATE TABLE IF NOT EXISTS kv (k INTEGER PRIMARY KEY, v TEXT NOT NULL)")
            .map_err(|e| e.to_string())?;
        let slot = cmd["slot"].as_i64().unwrap_or(0) % 64;
        let value = cmd["value"].as_str().unwrap_or_default();
        tx.execute(
            "INSERT INTO kv (k, v) VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
            rusqlite::params![slot, value],
        )
        .map_err(|e| e.to_string())?;
        Ok(json!({"slot": slot}))
    }
    fn inspect(&self, tx: &Transaction<'_>) -> Result<Value, String> {
        let rows: i64 = tx
            .query_row("SELECT count(*) FROM kv", [], |r| r.get(0))
            .unwrap_or(0);
        Ok(json!({"rows": rows}))
    }
}
