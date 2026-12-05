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
use oracle::{append, tick, turn, Oracle};
use regional_log::{chain, quorum, Entry, Leader, LeaderError, LogPos};

const TIMEOUT: Duration = Duration::from_millis(200);
const ROUNDS: usize = 40;

fn recover(cluster: &Cluster, epoch: u64) -> Result<Leader, LeaderError> {
    Leader::recover_with(&cluster.key, epoch, cluster.replicas(), TIMEOUT)
}

fn install(result: Result<Leader, LeaderError>, owners: &mut Vec<Leader>, oracle: &mut Oracle) {
    match result {
        Ok(owner) => {
            oracle.recovered(&owner);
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

fn scenario(seed: u64) {
    let mut rng = Rng(seed);
    let n = if rng.pick(4) == 0 { 5 } else { 3 };
    let cluster = Cluster::new(format!("sim-{seed}"), n, &mut rng);
    let clock = AtomicU64::new(0);
    let mut oracle = Oracle::default();
    let mut epoch = 1;
    let mut owners = vec![recover(&cluster, epoch).unwrap()];
    oracle.recovered(&owners[0]);
    let first = append(&mut owners[0], 0, &clock);
    first.result.as_ref().unwrap();
    oracle.attempt(first, epoch);
    cluster.set_mode(Mode::Noisy);

    for round in 0..ROUNDS {
        let tag = 1 + round as i64 * 2;
        let fence = oracle.recovered_epoch;
        let i = pick_owner(&owners, &mut rng);
        for node in &cluster.nodes {
            node.advance_round();
        }
        match rng.pick(12) {
            0..=2 => {
                epoch += 1;
                install(recover(&cluster, epoch), &mut owners, &mut oracle);
            }
            3..=4 => {
                // The new owner can seal while the old append's reply is in flight.
                epoch += 1;
                let barrier = Barrier::new(2);
                let (attempt, recovery, completed) = thread::scope(|scope| {
                    let owner = &mut owners[i];
                    let pending = scope.spawn(|| {
                        barrier.wait();
                        append(owner, tag, &clock)
                    });
                    barrier.wait();
                    let recovery = recover(&cluster, epoch);
                    let completed = tick(&clock);
                    (pending.join().unwrap(), recovery, completed)
                });
                let fence_at_start = if recovery.is_ok() && completed < attempt.started {
                    epoch
                } else {
                    fence
                };
                // Even an overlapping lower-epoch append that returns Ok must be
                // present in the higher-epoch log, irrespective of reply order.
                oracle.attempt(attempt, fence_at_start);
                install(recovery, &mut owners, &mut oracle);
            }
            5 if owners.len() > 1 => {
                let stale_index = rng.pick(owners.len() - 1);
                let (current, old) = owners.split_last_mut().unwrap();
                let barrier = Barrier::new(2);
                let (a, b) = thread::scope(|scope| {
                    let pending = scope.spawn(|| {
                        barrier.wait();
                        append(&mut old[stale_index], tag, &clock)
                    });
                    barrier.wait();
                    let b = append(current, tag + 1, &clock);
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
            _ => oracle.attempt(append(&mut owners[i], tag, &clock), fence),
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
    let mut owner = recover(&cluster, epoch + 1).unwrap();
    oracle.recovered(&owner);
    let attempt = append(&mut owner, i64::MAX, &clock);
    attempt.result.as_ref().unwrap();
    oracle.attempt(attempt, epoch + 1);
    majority_only(minority);
    oracle.recovered(&recover(&cluster, epoch + 2).unwrap());

    // The delivery lock in set_mode makes the final per-node snapshot stable
    // even for detached threads that have yet to enter the Replica wrapper.
    cluster.set_mode(Mode::DropRequest);
    oracle.replicas(&cluster);
}

fn check_seed(seed: u64) {
    if let Err(cause) = std::panic::catch_unwind(|| scenario(seed)) {
        let message = cause
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| cause.downcast_ref::<&str>().copied())
            .unwrap_or("unknown panic");
        panic!("SIM_START={seed} SIM_SEEDS=1: {message}");
    }
}

#[test]
fn fixed_seeds() {
    for seed in [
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
    ] {
        check_seed(seed);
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

#[test]
#[ignore = "long-running seeded simulations"]
fn soak() {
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
                    check_seed(start + offset);
                }
            });
        }
    });
    eprintln!(
        "passed {count} seeds starting at {start} in {:.2?}",
        now.elapsed()
    );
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
fn epoch_reuse_makes_position_identity_ambiguous() {
    // This test alone deliberately violates the epoch allocator's precondition.
    // Recovery accepts the duplicate epoch. Inspect the first owner's next
    // candidate alongside the barrier already committed by the second owner.
    let cluster = Cluster::new("reused-epoch".into(), 3, &mut Rng(0));
    let first = recover(&cluster, 1).unwrap();
    let second = recover(&cluster, 1).unwrap();
    let prev = first.last().unwrap();
    let entry = Entry {
        seq: prev.seq + 1,
        epoch: first.epoch(),
        payload: turn(1),
    };
    let candidate = LogPos {
        seq: entry.seq,
        epoch: entry.epoch,
        hash: chain(&prev.hash, &entry),
    };
    let barrier = second.last().unwrap();
    assert_eq!(
        LogPos::order(Some(&candidate)),
        LogPos::order(Some(&barrier))
    );
    assert_ne!(candidate.hash, barrier.hash);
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
