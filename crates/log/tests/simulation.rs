//! Per-seed schedules use real Leader calls and OS threads. Replay a seed with
//! SIM_START=<seed> SIM_SEEDS=1 cargo test -p regional-log --offline --test simulation -- --ignored --exact soak
//! Thread scheduling can still change which replies reach a quorum first.

#[path = "sim/network.rs"]
mod network;
#[path = "sim/oracle.rs"]
mod oracle;

use std::sync::atomic::AtomicU64;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

use network::{Cluster, Mode, Rng};
use oracle::{append, append_batch, confirm, tick, turn, Attempt, Oracle};
use regional_log::{quorum, Leader, LeaderError, Payload, Stored};

const TIMEOUT: Duration = Duration::from_millis(200);
const ROUNDS: usize = 40;
const COMPACTION_ROUNDS: usize = 60;

/// Wait for stragglers before partitioning an initially synchronized cluster.
fn settle(cluster: &Cluster, log: &[Stored]) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while cluster.nodes.iter().any(|n| n.entries(&cluster.key) != log) {
        assert!(
            std::time::Instant::now() < deadline,
            "replicas did not settle at {:?}",
            log.last().map(Stored::pos)
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn recover(cluster: &Cluster, epoch: u64) -> Result<Leader, LeaderError> {
    Leader::recover_with(&cluster.key, epoch, cluster.replicas(), TIMEOUT)
}

fn recover_owner(cluster: &Cluster, epoch: u64, lazy: bool) -> Result<Leader, LeaderError> {
    let result = if lazy {
        Leader::recover_lazy(&cluster.key, epoch, cluster.replicas(), TIMEOUT)
    } else {
        recover(cluster, epoch)
    };
    if let Ok(owner) = &result {
        assert_eq!(owner.is_settled(), !lazy);
    }
    result
}

/// Byte floor for a scenario's owners, chosen from the seed without drawing
/// from the scenario's random stream (which would change existing seeds).
/// `Some(0)` trims every entry all replicas acknowledged.
fn pick_floor(seed: u64) -> Option<usize> {
    match seed % 4 {
        0 => None,
        1 => Some(0),
        2 => Some(600),
        _ => Some(4096),
    }
}

fn configure(
    owner: &mut Leader,
    oracle: &mut Oracle,
    retain_window: Option<usize>,
    floor: Option<usize>,
) {
    if let Some(w) = retain_window {
        oracle.check_recovered_image(owner);
        owner.set_retain_window(w);
    }
    if let Some(f) = floor {
        owner.set_retain_floor_bytes(f);
    }
}

fn install(
    result: Result<Leader, LeaderError>,
    owners: &mut Vec<Leader>,
    oracle: &mut Oracle,
    retain_window: Option<usize>,
    floor: Option<usize>,
) {
    match result {
        Ok(mut owner) => {
            oracle.recovered(&owner);
            configure(&mut owner, oracle, retain_window, floor);
            owners.push(owner);
        }
        Err(LeaderError::NoQuorum(_) | LeaderError::Fenced { .. }) => {}
        Err(e) => panic!("valid recovery failed: {e}"),
    }
}

fn pick_owner(owners: &[Leader], rng: &mut Rng) -> usize {
    let newest = owners.len() - 1;
    if newest > 0 && rng.pick(4) == 0 {
        rng.pick(newest)
    } else {
        newest
    }
}

fn alloc_tags(next_tag: &mut i64, count: usize) -> Vec<i64> {
    let start = *next_tag;
    *next_tag += count as i64;
    (start..start + count as i64).collect()
}

fn pick_append_count(rng: &mut Rng, retain_window: Option<usize>) -> usize {
    match rng.pick(10) {
        0..=3 => 1,
        4..=8 => 2 + rng.pick(5),
        _ => match retain_window {
            // Cross both replica compaction thresholds (3..=7) and the leader's
            // retain window in a single batch.
            Some(w) => w + 1 + rng.pick(3),
            None => 2 + rng.pick(5),
        },
    }
}

fn run_append(owner: &mut Leader, tags: &[i64], clock: &AtomicU64) -> Attempt {
    if tags.len() == 1 {
        append(owner, tags[0], clock)
    } else {
        append_batch(owner, tags, clock)
    }
}

fn turn_tags(log: &[Stored]) -> Vec<i64> {
    log.iter()
        .filter_map(|s| match &s.entry.payload {
            Payload::Turn { due, .. } => *due,
            Payload::EpochStart => None,
        })
        .collect()
}

fn run_scenario(seed: u64, compaction: bool) {
    let mut rng = Rng(seed);
    let n = if rng.pick(4) == 0 { 5 } else { 3 };
    let cluster = if compaction {
        Cluster::with_compaction(format!("sim-compact-{seed}"), n, &mut rng)
    } else {
        Cluster::new(format!("sim-{seed}"), n, &mut rng)
    };
    let retain_window = compaction.then(|| 4 + rng.pick(9));
    let floor = pick_floor(seed);
    // Separate stream for image probes, so existing seeds keep their schedules.
    let mut probe = Rng(seed ^ 0x9e37_79b9_7f4a_7c15);
    let rounds = if compaction {
        COMPACTION_ROUNDS
    } else {
        ROUNDS
    };
    let clock = AtomicU64::new(0);
    let mut oracle = Oracle::default();
    let mut epoch = 1;
    let mut next_tag = 1i64;
    let mut first_owner = recover_owner(&cluster, epoch, rng.pick(2) == 0).unwrap();
    oracle.recovered(&first_owner);
    configure(&mut first_owner, &mut oracle, retain_window, floor);
    let mut owners = vec![first_owner];
    let first = append(&mut owners[0], 0, &clock);
    first.result.as_ref().unwrap();
    oracle.attempt(first, epoch);
    cluster.set_mode(Mode::Noisy);

    for _round in 0..rounds {
        let fence = oracle.recovered_epoch;
        let i = pick_owner(&owners, &mut rng);
        for node in &cluster.nodes {
            node.advance_round();
        }
        match rng.pick(12) {
            0..=2 => {
                epoch += 1;
                install(
                    recover_owner(&cluster, epoch, rng.pick(2) == 0),
                    &mut owners,
                    &mut oracle,
                    retain_window,
                    floor,
                );
            }
            3..=4 => {
                // The new owner can seal while the old append or batch reply is in flight.
                epoch += 1;
                let count = pick_append_count(&mut rng, retain_window);
                let tags = alloc_tags(&mut next_tag, count);
                let barrier = Barrier::new(2);
                let (attempt, recovery, completed) = thread::scope(|scope| {
                    let owner = &mut owners[i];
                    let pending = scope.spawn(|| {
                        barrier.wait();
                        run_append(owner, &tags, &clock)
                    });
                    barrier.wait();
                    let recovery = recover_owner(&cluster, epoch, rng.pick(2) == 0);
                    let completed = tick(&clock);
                    (pending.join().unwrap(), recovery, completed)
                });
                let fence_at_start = if recovery.is_ok() && completed < attempt.started {
                    epoch
                } else {
                    fence
                };
                // Even an overlapping lower-epoch append or batch that returns Ok must be
                // present in the higher-epoch log, irrespective of reply order.
                oracle.attempt(attempt, fence_at_start);
                install(recovery, &mut owners, &mut oracle, retain_window, floor);
            }
            5 if owners.len() > 1 => {
                let stale_index = rng.pick(owners.len() - 1);
                let count_a = pick_append_count(&mut rng, retain_window);
                let tags_a = alloc_tags(&mut next_tag, count_a);
                let count_b = pick_append_count(&mut rng, retain_window);
                let tags_b = alloc_tags(&mut next_tag, count_b);
                let (current, old) = owners.split_last_mut().unwrap();
                let barrier = Barrier::new(2);
                let (a, b) = thread::scope(|scope| {
                    let pending = scope.spawn(|| {
                        barrier.wait();
                        run_append(&mut old[stale_index], &tags_a, &clock)
                    });
                    barrier.wait();
                    let b = run_append(current, &tags_b, &clock);
                    (pending.join().unwrap(), b)
                });
                oracle.attempt(a, fence);
                oracle.attempt(b, fence);
            }
            6 => cluster.nodes[rng.pick(n)].partition(2 + rng.pick(4)),
            7 => {
                let mode = if rng.pick(2) == 0 {
                    Mode::Healthy
                } else {
                    Mode::Noisy
                };
                cluster.nodes[rng.pick(n)].set_mode(mode);
            }
            8 => {
                oracle.attempt(confirm(&mut owners[i], &clock), fence);
                if probe.pick(2) == 0 {
                    oracle.check_fetched_image(&mut owners[i]);
                }
            }
            _ => {
                let count = pick_append_count(&mut rng, retain_window);
                let tags = alloc_tags(&mut next_tag, count);
                oracle.attempt(run_append(&mut owners[i], &tags, &clock), fence);
                if probe.pick(3) == 0 {
                    oracle.check_fetched_image(&mut owners[i]);
                }
            }
        }
        oracle.replicas(&cluster);
    }

    // Liveness with exactly a majority. Rotate that majority for the final
    // recovery so a replica that missed the append can participate in the seal.
    let rotate = rng.pick(n);
    let minority = n - quorum(n);
    let majority_only = |offset: usize| {
        cluster.set_mode(Mode::Healthy);
        for j in 0..minority {
            cluster.nodes[(rotate + offset + j) % n].set_mode(Mode::DropRequest);
        }
    };
    majority_only(0);
    let mut owner = recover_owner(&cluster, epoch + 1, rng.pick(2) == 0).unwrap();
    oracle.recovered(&owner);
    configure(&mut owner, &mut oracle, retain_window, floor);
    let final_count = if rng.pick(2) == 0 { 1 } else { 2 + rng.pick(5) };
    let final_tags = alloc_tags(&mut next_tag, final_count);
    let attempt = run_append(&mut owner, &final_tags, &clock);
    attempt.result.as_ref().unwrap();
    oracle.attempt(attempt, epoch + 1);
    oracle.check_fetched_image(&mut owner);
    majority_only(minority);
    let mut final_owner = recover(&cluster, epoch + 2).unwrap();
    oracle.recovered(&final_owner);
    if compaction {
        oracle.check_recovered_image(&mut final_owner);
    }
    // The base image is consumed by now (if any), so this exercises the
    // replica path whenever the owner recovered from a base.
    oracle.check_fetched_image(&mut final_owner);

    // The delivery lock in set_mode makes the final per-node snapshot stable
    // even for detached threads that have yet to enter the Replica wrapper.
    cluster.set_mode(Mode::DropRequest);
    oracle.replicas(&cluster);
}

fn check_seed(seed: u64, compaction: bool) {
    if let Err(cause) = std::panic::catch_unwind(|| run_scenario(seed, compaction)) {
        let message = cause
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| cause.downcast_ref::<&str>().copied())
            .unwrap_or("unknown panic");
        let kind = if compaction { "compaction" } else { "standard" };
        panic!("SIM_START={seed} SIM_SEEDS=1 ({kind}): {message}");
    }
}

const FIXED_SEEDS: &[u64] = &[
    0,
    1,
    2,
    3,
    7,
    13,
    31,
    42,
    97,
    255,
    1024,
    8191,
    65537,
    0xdead_beef,
    u64::MAX,
];

#[test]
fn fixed_seeds() {
    for &seed in FIXED_SEEDS {
        check_seed(seed, false);
    }
}

#[test]
fn fixed_seeds_compaction() {
    for &seed in FIXED_SEEDS {
        check_seed(seed, true);
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    match std::env::var(name) {
        Ok(s) => s
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be an unsigned integer")),
        Err(std::env::VarError::NotPresent) => default,
        Err(e) => panic!("{name}: {e}"),
    }
}

fn run_soak(compaction: bool) {
    let start = env_u64("SIM_START", 0);
    let count = env_u64("SIM_SEEDS", 20_000);
    assert!(
        count > 0 && start.checked_add(count - 1).is_some(),
        "invalid seed range"
    );
    let workers = thread::available_parallelism()
        .map_or(1, |n| n.get().min(4))
        .min(count as usize);
    let now = Instant::now();
    thread::scope(|scope| {
        for worker in 0..workers {
            scope.spawn(move || {
                for offset in (worker as u64..count).step_by(workers) {
                    check_seed(start + offset, compaction);
                }
            });
        }
    });
    let label = if compaction { "compaction" } else { "standard" };
    eprintln!(
        "passed {count} {label} seeds starting at {start} in {:.2?}",
        now.elapsed()
    );
}

#[test]
#[ignore = "long-running seeded simulations"]
fn soak() {
    run_soak(false);
}

#[test]
#[ignore = "long-running compaction-enabled seeded simulations"]
fn soak_compaction() {
    run_soak(true);
}

#[test]
fn uncertain_turn_can_be_inherited_or_absent() {
    for (mode, inherited) in [(Mode::LoseReply, true), (Mode::DropRequest, false)] {
        let cluster = Cluster::new(format!("uncertain-{inherited}"), 3, &mut Rng(0));
        let mut owner = recover(&cluster, 1).unwrap();
        let clock = AtomicU64::new(0);
        let mut oracle = Oracle::default();
        oracle.recovered(&owner);
        cluster.set_mode(mode);
        let attempt = append(&mut owner, 1234, &clock);
        assert!(matches!(attempt.result, Err(LeaderError::NoQuorum(_))));
        oracle.attempt(attempt, 1);
        cluster.set_mode(Mode::Healthy);
        let owner = recover(&cluster, 2).unwrap();
        oracle.recovered(&owner);
        assert_eq!(
            owner.log().iter().any(|s| s.entry.payload == turn(1234)),
            inherited
        );
        oracle.replicas(&cluster);
    }
}

#[test]
fn reused_epoch_is_rejected_when_its_entries_are_visible() {
    // This test deliberately violates the epoch allocator's precondition.
    // Reusing an epoch could create two different entries at one
    // `(epoch, seq)`. Recovery refuses an epoch that already appears in the
    // adopted log. Reuse whose entries never reached the sealed majority stays
    // undetectable, so the allocator's uniqueness remains a precondition.
    let cluster = Cluster::new("reused-epoch".into(), 3, &mut Rng(0));
    let _first = recover(&cluster, 1).unwrap();
    assert!(matches!(
        recover(&cluster, 1),
        Err(LeaderError::Corrupt(m)) if m.contains("already used")
    ));
}

#[test]
fn committed_log_excludes_a_turn_dropped_by_every_replica() {
    let cluster = Cluster::new("dropped".into(), 3, &mut Rng(0));
    let mut owner = recover(&cluster, 1).unwrap();
    let confirmed = owner.log().to_vec();
    cluster.set_mode(Mode::DropRequest);
    assert!(matches!(
        owner.append(turn(1)),
        Err(LeaderError::NoQuorum(_))
    ));
    assert!(cluster.nodes.iter().all(|r| r
        .entries(&cluster.key)
        .iter()
        .all(|s| s.entry.payload != turn(1))));
    assert_eq!(owner.log(), confirmed);
}

#[test]
fn failed_batch_partial_prefix_recovers_consistently() {
    // Case 1: a majority stores only the first two entries of a 4-entry batch
    // before the owner dies. Any recovery majority intersects that majority and
    // adopts the exact 2-entry prefix consistently across all replicas.
    {
        let cluster = Cluster::new("batch-partial-majority".into(), 3, &mut Rng(1));
        let clock = AtomicU64::new(0);
        let mut oracle = Oracle::default();
        let mut owner1 = recover(&cluster, 1).unwrap();
        oracle.recovered(&owner1);
        let base = append(&mut owner1, 1, &clock);
        base.result.as_ref().unwrap();
        oracle.attempt(base, 1);
        // The append returned at a majority. Let the third replica's copy land
        // before injecting faults, so the expected replica states hold.
        settle(&cluster, owner1.log());

        cluster.nodes[0].set_mode(Mode::PartialPrefix(2));
        cluster.nodes[1].set_mode(Mode::PartialPrefix(2));
        cluster.nodes[2].set_mode(Mode::DropRequest);

        let failed = append_batch(&mut owner1, &[10, 11, 12, 13], &clock);
        assert!(matches!(failed.result, Err(LeaderError::NoQuorum(_))));
        assert!(owner1.poisoned().is_some());
        assert_eq!(turn_tags(owner1.log()), vec![1]);
        assert_eq!(
            turn_tags(&cluster.nodes[0].entries(&cluster.key)),
            vec![1, 10, 11]
        );
        assert_eq!(
            turn_tags(&cluster.nodes[1].entries(&cluster.key)),
            vec![1, 10, 11]
        );
        assert_eq!(turn_tags(&cluster.nodes[2].entries(&cluster.key)), vec![1]);
        oracle.attempt(failed, 1);
        oracle.replicas(&cluster);
        drop(owner1);

        // Seal {0, 2}: node 0 holds the 2-entry prefix while node 2 does not.
        cluster.nodes[0].set_mode(Mode::Healthy);
        cluster.nodes[1].set_mode(Mode::DropRequest);
        cluster.nodes[2].set_mode(Mode::Healthy);
        let mut owner2 = recover(&cluster, 2).unwrap();
        oracle.recovered(&owner2);
        assert_eq!(turn_tags(owner2.log()), vec![1, 10, 11]);

        // Bring node 1 back and commit a follow-up turn through {1, 2} so all
        // three replicas converge on the adopted prefix.
        cluster.nodes[0].set_mode(Mode::DropRequest);
        cluster.nodes[1].set_mode(Mode::Healthy);
        let follow = append(&mut owner2, 20, &clock);
        follow.result.as_ref().unwrap();
        oracle.attempt(follow, 2);

        cluster.set_mode(Mode::Healthy);
        let owner3 = recover(&cluster, 3).unwrap();
        oracle.recovered(&owner3);
        assert_eq!(turn_tags(owner3.log()), vec![1, 10, 11, 20]);
        oracle.replicas(&cluster);
    }

    // Case 2: only a minority stores the first two entries of a 4-entry batch,
    // and the new owner seals the complementary majority. Recovery adopts
    // nothing from the batch and overwrites the minority's uncommitted prefix.
    {
        let cluster = Cluster::new("batch-partial-minority".into(), 3, &mut Rng(2));
        let clock = AtomicU64::new(0);
        let mut oracle = Oracle::default();
        let mut owner1 = recover(&cluster, 1).unwrap();
        oracle.recovered(&owner1);
        let base = append(&mut owner1, 1, &clock);
        base.result.as_ref().unwrap();
        oracle.attempt(base, 1);
        settle(&cluster, owner1.log());

        cluster.nodes[0].set_mode(Mode::PartialPrefix(2));
        cluster.nodes[1].set_mode(Mode::DropRequest);
        cluster.nodes[2].set_mode(Mode::DropRequest);

        let failed = append_batch(&mut owner1, &[10, 11, 12, 13], &clock);
        assert!(matches!(failed.result, Err(LeaderError::NoQuorum(_))));
        assert_eq!(
            turn_tags(&cluster.nodes[0].entries(&cluster.key)),
            vec![1, 10, 11]
        );
        assert_eq!(turn_tags(&cluster.nodes[1].entries(&cluster.key)), vec![1]);
        assert_eq!(turn_tags(&cluster.nodes[2].entries(&cluster.key)), vec![1]);
        oracle.attempt(failed, 1);
        oracle.replicas(&cluster);
        drop(owner1);

        cluster.nodes[0].set_mode(Mode::DropRequest);
        cluster.nodes[1].set_mode(Mode::Healthy);
        cluster.nodes[2].set_mode(Mode::Healthy);
        let mut owner2 = recover(&cluster, 2).unwrap();
        oracle.recovered(&owner2);
        assert_eq!(turn_tags(owner2.log()), vec![1]);

        // Force catch-up onto node 0; its uncommitted [10, 11] prefix must be truncated.
        cluster.nodes[0].set_mode(Mode::Healthy);
        cluster.nodes[1].set_mode(Mode::DropRequest);
        let follow = append(&mut owner2, 20, &clock);
        follow.result.as_ref().unwrap();
        oracle.attempt(follow, 2);
        assert_eq!(
            turn_tags(&cluster.nodes[0].entries(&cluster.key)),
            vec![1, 20]
        );

        cluster.set_mode(Mode::Healthy);
        let owner3 = recover(&cluster, 3).unwrap();
        oracle.recovered(&owner3);
        assert_eq!(turn_tags(owner3.log()), vec![1, 20]);
        oracle.replicas(&cluster);
    }
}

#[test]
fn batch_crossing_replica_compaction_boundary() {
    let cluster = Cluster::with_fixed_compaction("batch-compact".into(), 3, 4, 0, &mut Rng(3));
    let clock = AtomicU64::new(0);
    let mut oracle = Oracle::default();
    let mut owner1 = recover(&cluster, 1).unwrap();
    oracle.recovered(&owner1);
    oracle.check_recovered_image(&mut owner1);

    // Partition node 2 and commit a 5-entry batch (seqs 2..=6). `req.commit` is
    // 1 (< threshold 4), so no replica compacts yet.
    cluster.nodes[2].set_mode(Mode::DropRequest);
    let b1 = append_batch(&mut owner1, &[1, 2, 3, 4, 5], &clock);
    assert_eq!(
        b1.result
            .as_ref()
            .unwrap()
            .iter()
            .map(|p| p.seq)
            .collect::<Vec<_>>(),
        vec![2, 3, 4, 5, 6]
    );
    oracle.attempt(b1, 1);
    assert!(cluster.nodes[0].snapshot(&cluster.key).0.is_none());
    assert!(cluster.nodes[1].snapshot(&cluster.key).0.is_none());

    // Reconnect node 2 and take node 0 down. The next batch (seqs 7..=11)
    // carries `commit = 6 >= 4`, so node 1 compacts 1..=6 while appending the
    // batch, and node 2 rewinds with [2..=11] crossing the compaction boundary
    // inside a single AppendRequest.
    cluster.nodes[2].set_mode(Mode::Healthy);
    cluster.nodes[0].set_mode(Mode::DropRequest);
    let b2 = append_batch(&mut owner1, &[6, 7, 8, 9, 10], &clock);
    assert_eq!(
        b2.result
            .as_ref()
            .unwrap()
            .iter()
            .map(|p| p.seq)
            .collect::<Vec<_>>(),
        vec![7, 8, 9, 10, 11]
    );
    oracle.attempt(b2, 1);
    for idx in [1, 2] {
        let (base, tail) = cluster.nodes[idx].snapshot(&cluster.key);
        let base = base.expect("replica should have compacted at seq 6");
        assert_eq!(base.pos.seq, 6);
        assert_eq!(turn_tags(&tail), vec![6, 7, 8, 9, 10]);
    }
    oracle.replicas(&cluster);

    // Shrink the leader's retain window below the next batch size so the batch
    // crosses both the replica compaction threshold (4) and retain window (4).
    owner1.set_retain_window(4);
    cluster.nodes[0].set_mode(Mode::Healthy);
    let b3 = append_batch(&mut owner1, &[11, 12, 13, 14, 15, 16], &clock);
    assert_eq!(
        b3.result
            .as_ref()
            .unwrap()
            .iter()
            .map(|p| p.seq)
            .collect::<Vec<_>>(),
        vec![12, 13, 14, 15, 16, 17]
    );
    oracle.attempt(b3, 1);
    assert!(owner1.log().len() <= 4);

    let mut owner2 = recover(&cluster, 2).unwrap();
    let (base_pos, base_turns, _) = owner2.base().expect("recovered from compacted base");
    assert!(base_pos.seq >= 11);
    assert_eq!(base_turns, base_pos.seq - 1);
    oracle.recovered(&owner2);
    oracle.check_recovered_image(&mut owner2);
    oracle.replicas(&cluster);
}

#[test]
fn batch_to_replica_needing_install_first() {
    let cluster = Cluster::with_fixed_compaction("batch-install".into(), 3, 3, 0, &mut Rng(4));
    let clock = AtomicU64::new(0);
    let mut oracle = Oracle::default();
    let mut owner1 = recover(&cluster, 1).unwrap();
    oracle.recovered(&owner1);
    oracle.check_recovered_image(&mut owner1);
    owner1.set_retain_window(4);

    settle(&cluster, owner1.log());
    // Partition node 2 at seq 1 while committing 3 batches on {0, 1} so both
    // replicas compact and the leader's base advances well past seq 1.
    cluster.nodes[2].set_mode(Mode::DropRequest);
    for batch in [&[1, 2, 3, 4][..], &[5, 6, 7, 8], &[9, 10, 11, 12]] {
        let attempt = append_batch(&mut owner1, batch, &clock);
        attempt.result.as_ref().unwrap();
        oracle.attempt(attempt, 1);
        assert!(owner1.log().len() <= 4);
    }
    assert!(owner1.base().unwrap().0.seq >= 9);
    assert!(cluster.nodes[2].snapshot(&cluster.key).0.is_none());
    assert_eq!(cluster.nodes[2].entries(&cluster.key).len(), 1);
    assert!(cluster.nodes[0].snapshot(&cluster.key).0.is_some());
    assert!(cluster.nodes[1].snapshot(&cluster.key).0.is_some());

    // Bring node 2 back and take node 0 down so node 2 must catch up via
    // `install` + tail before committing a 5-entry batch (also > retain_window).
    cluster.nodes[2].set_mode(Mode::Healthy);
    cluster.nodes[0].set_mode(Mode::DropRequest);
    let attempt = append_batch(&mut owner1, &[13, 14, 15, 16, 17], &clock);
    assert_eq!(
        attempt
            .result
            .as_ref()
            .unwrap()
            .iter()
            .map(|p| p.seq)
            .collect::<Vec<_>>(),
        vec![14, 15, 16, 17, 18]
    );
    oracle.attempt(attempt, 1);
    assert!(owner1.log().len() <= 4);
    let (installed_base, tail) = cluster.nodes[2].snapshot(&cluster.key);
    assert!(
        installed_base.is_some(),
        "lagging replica should have installed a base"
    );
    assert_eq!(tail.last().unwrap().entry.seq, 18);
    oracle.replicas(&cluster);

    // Take node 1 down and bring node 0 up so node 2 is the only replica in the
    // seal quorum holding seqs 14..=18, then recover and verify the full image.
    cluster.nodes[1].set_mode(Mode::DropRequest);
    cluster.nodes[0].set_mode(Mode::Healthy);
    let mut owner2 = recover(&cluster, 2).unwrap();
    oracle.recovered(&owner2);
    oracle.check_recovered_image(&mut owner2);
    assert_eq!(owner2.last().unwrap().seq, 19);
    oracle.replicas(&cluster);
}

#[test]
fn racing_lazy_owners_fence_the_earlier_owner_before_settlement() {
    for confirm_first in [true, false] {
        let cluster = Cluster::new(format!("lazy-race-{confirm_first}"), 3, &mut Rng(5));
        cluster.nodes[2].set_mode(Mode::DropRequest);
        let clock = AtomicU64::new(0);
        let mut oracle = Oracle::default();
        let mut initial = recover(&cluster, 1).unwrap();
        oracle.recovered(&initial);
        let ack = append(&mut initial, 1, &clock);
        ack.result.as_ref().unwrap();
        oracle.attempt(ack, 1);
        cluster.nodes[1].set_mode(Mode::DropRequest);
        let minority = append(&mut initial, 7, &clock);
        assert!(matches!(minority.result, Err(LeaderError::NoQuorum(_))));
        oracle.attempt(minority, 1);
        cluster.nodes[1].set_mode(Mode::Healthy);

        // Epoch 2 seals {0, 1}, including the minority turn on 0. While its
        // replies are in flight, epoch 3 seals {1, 2} and misses that turn.
        // Capture node 2's dropped request before healing its link. Otherwise
        // a late epoch 2 seal can reach it after epoch 3 and fence recovery
        // before we get to test settlement.
        let pauses = [0, 1, 2].map(|i| cluster.nodes[i].pause_seal_reply(2));
        let (mut earlier, mut later) = thread::scope(|s| {
            let pending = s.spawn(|| {
                Leader::recover_lazy(&cluster.key, 2, cluster.replicas(), Duration::from_secs(5))
            });
            for (sealed, _) in &pauses {
                sealed.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            cluster.nodes[0].set_mode(Mode::DropRequest);
            cluster.nodes[2].set_mode(Mode::Healthy);
            let later = recover_owner(&cluster, 3, true).unwrap();
            cluster.nodes[0].set_mode(Mode::Healthy);
            for (_, resume) in pauses {
                resume.send(()).unwrap();
            }
            (pending.join().unwrap().unwrap(), later)
        });
        oracle.recovered(&earlier);
        assert_eq!(turn_tags(earlier.log()), [1, 7]);
        oracle.recovered(&later);
        assert_eq!(turn_tags(later.log()), [1]);
        let stale = if confirm_first {
            confirm(&mut earlier, &clock)
        } else {
            append(&mut earlier, 8, &clock)
        };
        assert!(matches!(
            stale.result,
            Err(LeaderError::Fenced { promised: 3 })
        ));
        oracle.attempt(stale, 3);
        assert!(!earlier.is_settled());
        let winner = confirm(&mut later, &clock);
        winner.result.as_ref().unwrap();
        oracle.attempt(winner, 3);
        let next = recover(&cluster, 4).unwrap();
        oracle.recovered(&next);
        assert_eq!(turn_tags(next.log()), [1]);
        oracle.replicas(&cluster);
    }
}

#[test]
fn eager_recovery_adopts_the_partial_first_batch_of_a_lazy_owner() {
    let cluster = Cluster::new("partial-lazy".into(), 3, &mut Rng(6));
    let clock = AtomicU64::new(0);
    let mut oracle = Oracle::default();
    let mut lazy = recover_owner(&cluster, 1, true).unwrap();
    oracle.recovered(&lazy);
    cluster.nodes[0].set_mode(Mode::PartialPrefix(2));
    cluster.nodes[1].set_mode(Mode::PartialPrefix(2));
    cluster.nodes[2].set_mode(Mode::DropRequest);
    let partial = append_batch(&mut lazy, &[10, 11, 12], &clock);
    assert!(matches!(partial.result, Err(LeaderError::NoQuorum(_))));
    oracle.attempt(partial, 1);
    assert!(!lazy.is_settled());
    assert!(lazy.log().is_empty());
    let prefix = cluster.nodes[0].entries(&cluster.key);
    assert_eq!(prefix.len(), 2);
    assert_eq!(prefix[0].entry.payload, Payload::EpochStart);
    assert_eq!(prefix[1].entry.payload, turn(10));
    assert_eq!(cluster.nodes[1].entries(&cluster.key), prefix);
    assert!(cluster.nodes[2].entries(&cluster.key).is_empty());
    drop(lazy);

    cluster.set_mode(Mode::Healthy);
    cluster.nodes[0].set_mode(Mode::DropRequest);
    let eager = recover(&cluster, 2).unwrap();
    oracle.recovered(&eager);
    assert_eq!(eager.log()[..2], prefix);
    assert_eq!(eager.log().len(), 3);
    oracle.replicas(&cluster);
}

#[test]
fn settling_a_lazy_owner_preserves_its_adopted_minority_turn() {
    for operation in ["append", "batch", "confirm"] {
        let cluster = Cluster::new(format!("adopted-{operation}"), 3, &mut Rng(7));
        let clock = AtomicU64::new(0);
        let mut oracle = Oracle::default();
        let mut initial = recover_owner(&cluster, 1, true).unwrap();
        oracle.recovered(&initial);
        cluster.nodes[1].set_mode(Mode::DropRequest);
        cluster.nodes[2].set_mode(Mode::DropRequest);
        let minority = append(&mut initial, 10, &clock);
        assert!(matches!(minority.result, Err(LeaderError::NoQuorum(_))));
        oracle.attempt(minority, 1);

        cluster.nodes[1].set_mode(Mode::Healthy);
        let mut lazy = recover_owner(&cluster, 2, true).unwrap();
        oracle.recovered(&lazy);
        assert_eq!(turn_tags(lazy.log()), [10]);
        let settled = match operation {
            "append" => append(&mut lazy, 11, &clock),
            "batch" => append_batch(&mut lazy, &[11, 12], &clock),
            "confirm" => confirm(&mut lazy, &clock),
            _ => unreachable!(),
        };
        settled.result.as_ref().unwrap();
        oracle.attempt(settled, 2);
        let committed = lazy.log().to_vec();
        cluster.nodes[0].set_mode(Mode::DropRequest);
        cluster.nodes[2].set_mode(Mode::Healthy);
        let next = recover_owner(&cluster, 3, true).unwrap();
        oracle.recovered(&next);
        assert_eq!(next.log(), committed);
        oracle.replicas(&cluster);
    }
}

#[test]
fn lazy_recovery_retries_when_its_source_compacts_after_seal() {
    // A single source prevents fallback to an unaffected replica.
    let cluster = Cluster::with_fixed_compaction("seal-read".into(), 1, 3, 0, &mut Rng(8));
    let clock = AtomicU64::new(0);
    let mut oracle = Oracle::default();
    let mut initial = recover(&cluster, 1).unwrap();
    oracle.recovered(&initial);
    let first = append(&mut initial, 10, &clock);
    first.result.as_ref().unwrap();
    oracle.attempt(first, 1);
    let (sealed, resume) = cluster.nodes[0].pause_seal_reply(2);
    thread::scope(|scope| {
        let pending = scope.spawn(|| {
            Leader::recover_lazy(&cluster.key, 2, cluster.replicas(), Duration::from_secs(5))
        });
        sealed.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(cluster.nodes[0].snapshot(&cluster.key).0.is_none());
        let mut intervening = recover(&cluster, 3).unwrap();
        oracle.recovered(&intervening);
        let next = append(&mut intervening, 11, &clock);
        next.result.as_ref().unwrap();
        oracle.attempt(next, 3);
        assert_eq!(
            cluster.nodes[0].snapshot(&cluster.key).0.unwrap().pos.seq,
            3
        );
        resume.send(()).unwrap();
        let result = pending.join().unwrap();
        assert!(
            matches!(result, Err(LeaderError::NoQuorum(ref m)) if m == "replica compacted during recovery"),
            "{:?}",
            result.err()
        );
    });

    let mut retry = recover_owner(&cluster, 4, true).unwrap();
    oracle.recovered(&retry);
    assert_eq!(retry.base().unwrap().0.seq, 3);
    assert_eq!(turn_tags(retry.log()), [11]);
    oracle.check_recovered_image(&mut retry);
    let settled = confirm(&mut retry, &clock);
    settled.result.as_ref().unwrap();
    oracle.attempt(settled, 4);
    oracle.replicas(&cluster);
}

#[test]
fn lazy_confirm_advances_commit_to_epoch_start() {
    for empty_batch in [false, true] {
        let cluster = Cluster::new(format!("lazy-confirm-commit-{empty_batch}"), 3, &mut Rng(9));
        let mut owner = recover_owner(&cluster, 1, true).unwrap();
        if empty_batch {
            assert!(owner.append_batch(Vec::new()).unwrap().is_empty());
        } else {
            owner.confirm().unwrap();
        }
        assert!(owner.is_settled());
        assert_eq!(owner.commit(), owner.last().unwrap().seq);
    }
}
