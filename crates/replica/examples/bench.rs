//! Loopback 3-replica benchmark: N concurrent keys, each a [`Leader`] that
//! appends M turns of 1–4 page (4 KiB) deltas to an object whose image is
//! `BENCH_IMAGE_PAGES` pages. With the default sizes every key crosses the
//! 256-entry compaction threshold several times, so the run includes replica
//! compactions and WAL checkpoints under multi-key load.
//!
//! ```sh
//! cargo run --release -p regional-replica --example bench --offline
//! BENCH_KEYS=32 BENCH_APPENDS=1000 BENCH_MODE=direct cargo run --release -p regional-replica --example bench
//! ```
//!
//! Environment (defaults in brackets): `BENCH_KEYS` [16], `BENCH_APPENDS` [600]
//! per key, `BENCH_IMAGE_PAGES` [256] initial image pages per key,
//! `BENCH_MODE` [`http`] or `direct` (in-process replicas, no HTTP),
//! `BENCH_COMPACT_ENTRIES` [256], `BENCH_COMPACT_BYTES` [4 MiB],
//! `BENCH_CHECKPOINT_FRAMES` [1000], `BENCH_BG_CHECKPOINTS` [true], `BENCH_GC_CHUNK` [32],
//! `BENCH_INTERVAL_US` [0] pause per key between appends (0 = closed loop).

use std::env;
use std::net::SocketAddr;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use regional_log::{Leader, PageDelta, Payload, Replica};
use regional_replica::{server, HttpReplica, SqliteConfig, SqliteReplica, WriterStats};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

const BENCH_TOKEN: &str = "bench-replica-token-0123456789abcdef";
const PAGE_SIZE: u32 = 4096;

struct BenchServer {
    addr: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
    done: Option<std::sync::mpsc::Receiver<()>>,
}

impl BenchServer {
    fn start(rt: &tokio::runtime::Runtime, replica: Arc<SqliteReplica>) -> Self {
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let (done_tx, done_rx) = std::sync::mpsc::channel();

        rt.spawn(async move {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind loopback");
            let addr = listener.local_addr().expect("local addr");
            let _ = addr_tx.send(addr);
            server::serve(listener, replica, BENCH_TOKEN, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("serve replica");
            let _ = done_tx.send(());
        });

        let addr = addr_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("server start");
        Self {
            addr,
            shutdown: Some(shutdown_tx),
            done: Some(done_rx),
        }
    }

    fn stop(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(rx) = self.done.take() {
            let _ = rx.recv_timeout(Duration::from_secs(5));
        }
    }
}

fn percentile(sorted_us: &[u64], pct: f64) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let idx = ((pct / 100.0) * (sorted_us.len() - 1) as f64).round() as usize;
    sorted_us[idx.min(sorted_us.len() - 1)] as f64 / 1000.0
}

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

/// First turn writes the whole image; later turns rewrite page 1 (the header)
/// and up to three pages spread across the image.
fn make_turn(key_idx: usize, step: usize, image_pages: u32) -> Payload {
    let fill = |p: u32| ((key_idx * 31 + step * 17 + p as usize) & 0xFF) as u8;
    let pages: Vec<(u32, Vec<u8>)> = if step == 0 {
        (1..=image_pages)
            .map(|p| (p, vec![fill(p); PAGE_SIZE as usize]))
            .collect()
    } else {
        let extra = (key_idx + step) % 4;
        let mut pgnos = vec![1u32];
        for i in 0..extra {
            let p = 2 + ((step * 7 + i * 13 + key_idx) as u32 % (image_pages - 1).max(1));
            if !pgnos.contains(&p) {
                pgnos.push(p);
            }
        }
        pgnos.sort_unstable();
        pgnos
            .into_iter()
            .map(|p| (p, vec![fill(p); PAGE_SIZE as usize]))
            .collect()
    };
    Payload::Turn {
        due: Some(1_700_000_000_000 + step as i64),
        delta: PageDelta {
            page_size: PAGE_SIZE,
            db_pages: image_pages,
            pages,
        },
    }
}

fn print_stats(i: usize, s: &WriterStats, db: &std::path::Path) {
    let avg = |total: u64, n: u64| {
        if n == 0 {
            0.0
        } else {
            total as f64 / n as f64 / 1000.0
        }
    };
    let size = |suffix: &str| {
        std::fs::metadata(format!("{}{suffix}", db.display()))
            .map(|m| m.len() as f64 / (1024.0 * 1024.0))
            .unwrap_or(0.0)
    };
    println!(
        "  replica {i}: batches={} cmds={} batch avg/max={:.2}/{:.2} ms | commit avg/max={:.2}/{:.2} ms | \
         compactions={} (discarded {}) apply avg/max={:.2}/{:.2} ms fold avg/max={:.2}/{:.2} ms | checkpoints writer={} avg/max={:.2}/{:.2} ms bg={} avg/max={:.2}/{:.2} ms | gc backlog={} | db={:.1} MiB wal={:.1} MiB",
        s.batches,
        s.commands,
        avg(s.batch_us_total, s.batches),
        s.batch_us_max as f64 / 1000.0,
        avg(s.commit_us_total, s.batches),
        s.commit_us_max as f64 / 1000.0,
        s.compactions,
        s.compactions_discarded,
        avg(s.compact_us_total, s.compactions),
        s.compact_us_max as f64 / 1000.0,
        avg(s.fold_us_total, s.folds),
        s.fold_us_max as f64 / 1000.0,
        s.checkpoints,
        avg(s.checkpoint_us_total, s.checkpoints),
        s.checkpoint_us_max as f64 / 1000.0,
        s.bg_checkpoints,
        avg(s.bg_checkpoint_us_total, s.bg_checkpoints),
        s.bg_checkpoint_us_max as f64 / 1000.0,
        s.gc_backlog,
        size(""),
        size("-wal"),
    );
}

fn main() {
    let keys: usize = env_or("BENCH_KEYS", 16);
    let appends_per_key: usize = env_or("BENCH_APPENDS", 600);
    let image_pages: u32 = env_or("BENCH_IMAGE_PAGES", 256u32).max(2);
    let direct = env::var("BENCH_MODE").is_ok_and(|m| m == "direct");
    let interval = Duration::from_micros(env_or("BENCH_INTERVAL_US", 0u64));
    let defaults = SqliteConfig::default();
    let cfg = SqliteConfig {
        compact_entries: env_or("BENCH_COMPACT_ENTRIES", defaults.compact_entries),
        compact_bytes: env_or("BENCH_COMPACT_BYTES", defaults.compact_bytes),
        checkpoint_frames: env_or("BENCH_CHECKPOINT_FRAMES", defaults.checkpoint_frames),
        background_checkpoints: env_or("BENCH_BG_CHECKPOINTS", defaults.background_checkpoints),
        gc_chunk: env_or("BENCH_GC_CHUNK", defaults.gc_chunk),
        ..defaults
    };

    let dir = TempDir::new().expect("tempdir");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio runtime");

    let paths: Vec<_> = (0..3)
        .map(|i| dir.path().join(format!("replica-{i}.sqlite")))
        .collect();
    let stores: Vec<Arc<SqliteReplica>> = paths
        .iter()
        .map(|p| Arc::new(SqliteReplica::open_with(p, cfg.clone()).expect("open replica")))
        .collect();
    let servers: Vec<BenchServer> = if direct {
        Vec::new()
    } else {
        stores
            .iter()
            .map(|r| BenchServer::start(&rt, Arc::clone(r)))
            .collect()
    };
    let replicas: Vec<Arc<dyn Replica>> = if direct {
        stores
            .iter()
            .map(|r| Arc::clone(r) as Arc<dyn Replica>)
            .collect()
    } else {
        servers
            .iter()
            .map(|s| {
                Arc::new(
                    HttpReplica::new(&format!("http://{}", s.addr), BENCH_TOKEN)
                        .expect("http replica"),
                ) as Arc<dyn Replica>
            })
            .collect()
    };

    let barrier = Arc::new(Barrier::new(keys + 1));
    let mut handles = Vec::with_capacity(keys);
    for k in 0..keys {
        let reps = replicas.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let key = format!("bench/key-{k:04}");
            let mut leader = Leader::recover(&key, 1, reps).expect("recover leader");
            // The first turn writes the whole image and is excluded.
            leader
                .append(make_turn(k, 0, image_pages))
                .expect("seed image");
            let mut latencies_us = Vec::with_capacity(appends_per_key);
            barrier.wait();
            for step in 1..=appends_per_key {
                let payload = make_turn(k, step, image_pages);
                let t0 = Instant::now();
                leader.append(payload).expect("append turn");
                latencies_us.push(t0.elapsed().as_micros() as u64);
                if !interval.is_zero() {
                    thread::sleep(interval);
                }
            }
            latencies_us
        }));
    }

    barrier.wait();
    let before: Vec<WriterStats> = stores.iter().map(|r| r.stats()).collect();
    let wall_start = Instant::now();
    let mut all_us = Vec::with_capacity(keys * appends_per_key);
    for h in handles {
        all_us.extend(h.join().expect("worker"));
    }
    let wall = wall_start.elapsed();
    all_us.sort_unstable();

    let total = all_us.len();
    let throughput = total as f64 / wall.as_secs_f64();
    let build_profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    let transport = if direct { "direct" } else { "http" };

    println!(
        "regional-replica benchmark ({build_profile} build, {transport}, 3 replicas, \
         {image_pages}-page images, 1-4 x 4KiB pages/turn)"
    );
    println!(
        "  keys={keys}, appends/key={appends_per_key}, total={total}, wall={:.3}s, \
         pause={}us, background checkpoints={}",
        wall.as_secs_f64(),
        interval.as_micros(),
        stores[0].background_checkpoints()
    );
    println!("  throughput: {throughput:.1} appends/s");
    println!(
        "  latency:    p50={:.2} ms, p95={:.2} ms, p99={:.2} ms, p99.9={:.2} ms, max={:.2} ms",
        percentile(&all_us, 50.0),
        percentile(&all_us, 95.0),
        percentile(&all_us, 99.0),
        percentile(&all_us, 99.9),
        percentile(&all_us, 100.0),
    );
    for (i, r) in stores.iter().enumerate() {
        let now = r.stats();
        let b = before[i];
        let delta = WriterStats {
            batches: now.batches - b.batches,
            commands: now.commands - b.commands,
            batch_us_total: now.batch_us_total - b.batch_us_total,
            commit_us_total: now.commit_us_total - b.commit_us_total,
            compactions: now.compactions - b.compactions,
            compact_us_total: now.compact_us_total - b.compact_us_total,
            compactions_discarded: now.compactions_discarded - b.compactions_discarded,
            folds: now.folds - b.folds,
            fold_us_total: now.fold_us_total - b.fold_us_total,
            checkpoints: now.checkpoints - b.checkpoints,
            checkpoint_us_total: now.checkpoint_us_total - b.checkpoint_us_total,
            bg_checkpoints: now.bg_checkpoints - b.bg_checkpoints,
            bg_checkpoint_us_total: now.bg_checkpoint_us_total - b.bg_checkpoint_us_total,
            ..now
        };
        print_stats(i, &delta, &paths[i]);
    }

    drop(replicas);
    for srv in servers {
        srv.stop();
    }
}
