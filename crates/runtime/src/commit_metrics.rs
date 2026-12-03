//! Fixed-size, worker-local counters for the object commit path.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

/// Inclusive histogram bounds in nanoseconds, shared by every stage.
pub const COMMIT_STAGE_BOUNDS_NS: [u64; 9] = [
    10_000,
    100_000,
    1_000_000,
    5_000_000,
    10_000_000,
    25_000_000,
    100_000_000,
    250_000_000,
    1_000_000_000,
];

/// Time spent in one commit-path stage, including failed invocations.
#[derive(Clone, Copy, Debug)]
pub struct CommitStageMetrics {
    pub stage: &'static str,
    pub count: u64,
    pub cumulative_buckets: [u64; COMMIT_STAGE_BOUNDS_NS.len()],
    pub nanoseconds_total: u64,
}

/// Cumulative worker totals. Concurrent samples may be visible in only some
/// fields of a snapshot.
#[derive(Clone, Debug)]
pub struct CommitMetricsSnapshot {
    pub stages: [CommitStageMetrics; STAGES.len()],
    pub restored_bytes_total: u64,
    pub snapshot_read_bytes_total: u64,
    pub publish_attempt_bytes_total: u64,
}

#[derive(Clone, Copy)]
pub(crate) enum Stage {
    SlotWait,
    Acquire,
    Head,
    LocalTransaction,
    Apply,
    Pending,
    SqliteCommit,
    SnapshotRead,
    SnapshotHash,
    Publish,
    PublishAttempt,
}

const STAGES: [(Stage, &str); 11] = [
    (Stage::SlotWait, "slot_wait"),
    (Stage::Acquire, "acquire"),
    (Stage::Head, "head"),
    (Stage::LocalTransaction, "local_stage"),
    (Stage::Apply, "apply"),
    (Stage::Pending, "pending"),
    (Stage::SqliteCommit, "sqlite_commit"),
    (Stage::SnapshotRead, "snapshot_read"),
    (Stage::SnapshotHash, "snapshot_hash"),
    (Stage::Publish, "publish"),
    (Stage::PublishAttempt, "publish_attempt"),
];

#[derive(Default)]
struct Timing {
    buckets: [AtomicU64; COMMIT_STAGE_BOUNDS_NS.len() + 1],
    nanoseconds: AtomicU64,
}

#[derive(Default)]
pub(crate) struct CommitMetrics {
    timings: [Timing; STAGES.len()],
    pub restored_bytes: AtomicU64,
    pub snapshot_read_bytes: AtomicU64,
    pub publish_attempt_bytes: AtomicU64,
}

impl CommitMetrics {
    pub fn time<T>(&self, stage: Stage, f: impl FnOnce() -> T) -> T {
        let start = Instant::now();
        let result = f();
        let elapsed = start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let timing = &self.timings[stage as usize];
        timing.nanoseconds.fetch_add(elapsed, Relaxed);
        let bucket = COMMIT_STAGE_BOUNDS_NS.partition_point(|&bound| bound < elapsed);
        timing.buckets[bucket].fetch_add(1, Relaxed);
        result
    }

    pub fn snapshot(&self) -> CommitMetricsSnapshot {
        CommitMetricsSnapshot {
            stages: STAGES.map(|(stage, name)| {
                let timing = &self.timings[stage as usize];
                let mut count = 0;
                let cumulative_buckets = std::array::from_fn(|i| {
                    count += timing.buckets[i].load(Relaxed);
                    count
                });
                count += timing.buckets[COMMIT_STAGE_BOUNDS_NS.len()].load(Relaxed);
                CommitStageMetrics {
                    stage: name,
                    cumulative_buckets,
                    count,
                    nanoseconds_total: timing.nanoseconds.load(Relaxed),
                }
            }),
            restored_bytes_total: self.restored_bytes.load(Relaxed),
            snapshot_read_bytes_total: self.snapshot_read_bytes.load(Relaxed),
            publish_attempt_bytes_total: self.publish_attempt_bytes.load(Relaxed),
        }
    }
}
