//! Loopback 3-replica HTTP benchmark: N concurrent keys × M appends of
//! 1–4 page (4 KiB) deltas.
//!
//! Run in debug mode (workspace disk constraint):
//!   cargo run -p regional-replica --example bench --offline

use std::env;
use std::net::SocketAddr;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use regional_log::{Leader, PageDelta, Payload, Replica};
use regional_replica::{server, HttpReplica, SqliteReplica};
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
    fn start(rt: &tokio::runtime::Runtime, db_path: &std::path::Path) -> Self {
        let replica = Arc::new(SqliteReplica::open(db_path).expect("open sqlite replica"));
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

fn make_turn(key_idx: usize, step: usize) -> Payload {
    let page_count = ((key_idx + step) % 4) + 1;
    let db_pages = (page_count as u32).max(4);
    let mut pages = Vec::with_capacity(page_count);
    for p in 1..=(page_count as u32) {
        let fill = ((key_idx * 31 + step * 17 + p as usize) & 0xFF) as u8;
        pages.push((p, vec![fill; PAGE_SIZE as usize]));
    }
    Payload::Turn {
        due: Some(1_700_000_000_000 + step as i64),
        delta: PageDelta {
            page_size: PAGE_SIZE,
            db_pages,
            pages,
        },
    }
}

fn main() {
    let keys: usize = env::var("BENCH_KEYS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(16);
    let appends_per_key: usize = env::var("BENCH_APPENDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(50);

    let dir = TempDir::new().expect("tempdir");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio runtime");

    let servers: Vec<BenchServer> = (0..3)
        .map(|i| BenchServer::start(&rt, &dir.path().join(format!("replica-{i}.sqlite"))))
        .collect();

    let replicas: Vec<Arc<dyn Replica>> = servers
        .iter()
        .map(|s| {
            Arc::new(
                HttpReplica::new(&format!("http://{}", s.addr), BENCH_TOKEN).expect("http replica"),
            ) as Arc<dyn Replica>
        })
        .collect();

    let barrier = Arc::new(Barrier::new(keys + 1));
    let mut handles = Vec::with_capacity(keys);

    for k in 0..keys {
        let reps = replicas.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let key = format!("bench/key-{k:04}");
            let mut leader = Leader::recover(&key, 1, reps).expect("recover leader");
            let mut latencies_us = Vec::with_capacity(appends_per_key);
            barrier.wait();
            for step in 0..appends_per_key {
                let payload = make_turn(k, step);
                let t0 = Instant::now();
                leader.append(payload).expect("append turn");
                latencies_us.push(t0.elapsed().as_micros() as u64);
            }
            latencies_us
        }));
    }

    barrier.wait();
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

    println!(
        "regional-replica loopback benchmark ({build_profile} build, 3 replicas, 1-4 x 4KiB pages)"
    );
    println!(
        "  keys={keys}, appends/key={appends_per_key}, total={total}, wall={:.3}s",
        wall.as_secs_f64()
    );
    println!("  throughput: {throughput:.1} appends/s");
    println!(
        "  latency:    p50={:.2} ms, p95={:.2} ms, p99={:.2} ms, max={:.2} ms",
        percentile(&all_us, 50.0),
        percentile(&all_us, 95.0),
        percentile(&all_us, 99.0),
        percentile(&all_us, 100.0),
    );

    drop(replicas);
    for srv in servers {
        srv.stop();
    }
}
