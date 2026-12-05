//! Owner-side protocol: recovery under a fresh epoch and quorum appends.

use std::fmt;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use crate::entry::{chain, Entry, Epoch, Hash, LogPos, Payload, Seq, Stored};
use crate::replica::{AppendReply, AppendRequest, Replica, ReplicaError, SealReply};

/// Majority of `n` replicas.
pub fn quorum(n: usize) -> usize {
    n / 2 + 1
}

const READ_CHUNK: usize = 256;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeaderError {
    /// A replica has promised a newer epoch. This owner must stop serving.
    Fenced { promised: Epoch },
    /// Fewer than a majority answered in time. For `append` the entry may or
    /// may not be committed; the leader is poisoned and a new owner (with a
    /// new epoch) must recover to decide.
    NoQuorum(String),
    /// A replica returned data that breaks the protocol, or rejected a
    /// request as malformed.
    Corrupt(String),
}

impl fmt::Display for LeaderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LeaderError::Fenced { promised } => write!(f, "fenced by epoch {promised}"),
            LeaderError::NoQuorum(m) => write!(f, "no quorum: {m}"),
            LeaderError::Corrupt(m) => write!(f, "corrupt: {m}"),
        }
    }
}

impl std::error::Error for LeaderError {}

/// The single writer of one key's log for one epoch.
///
/// Every epoch must be used by at most one `recover` call, ever. The epoch
/// source (a conditional write on the ownership record) provides this. Reusing
/// an epoch would let two different entries share an `(epoch, seq)` position
/// and break log matching.
pub struct Leader {
    key: Arc<str>,
    epoch: Epoch,
    replicas: Vec<Arc<dyn Replica>>,
    log: Vec<Stored>,
    /// Highest seq known to match our log on each replica. `None`: unknown.
    matched: Vec<Option<Seq>>,
    timeout: Duration,
    poisoned: Option<LeaderError>,
}

impl fmt::Debug for Leader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Leader")
            .field("key", &self.key)
            .field("epoch", &self.epoch)
            .field("last", &self.last())
            .field("matched", &self.matched)
            .field("poisoned", &self.poisoned)
            .finish()
    }
}

impl Leader {
    pub fn recover(
        key: &str,
        epoch: Epoch,
        replicas: Vec<Arc<dyn Replica>>,
    ) -> Result<Leader, LeaderError> {
        Self::recover_with(key, epoch, replicas, DEFAULT_TIMEOUT)
    }

    /// Seal a majority at `epoch`, adopt the most up-to-date log among the
    /// sealed replicas, and commit an `EpochStart` entry. On success every
    /// entry in `log()` is committed and the caller may serve the key.
    pub fn recover_with(
        key: &str,
        epoch: Epoch,
        replicas: Vec<Arc<dyn Replica>>,
        timeout: Duration,
    ) -> Result<Leader, LeaderError> {
        if replicas.is_empty() {
            return Err(LeaderError::Corrupt("no replicas configured".into()));
        }
        if epoch == 0 {
            return Err(LeaderError::Corrupt("epoch starts at 1".into()));
        }
        let key: Arc<str> = key.into();
        let n = replicas.len();
        let need = quorum(n);
        let deadline = Instant::now() + timeout;

        let (tx, rx) = mpsc::channel();
        for (i, r) in replicas.iter().enumerate() {
            let (r, key) = (Arc::clone(r), Arc::clone(&key));
            call(&tx, i, move || r.seal(&key, epoch));
        }
        drop(tx);
        let mut sealed: Vec<(usize, Option<LogPos>)> = Vec::new();
        let mut answered = 0;
        while sealed.len() < need && answered < n {
            let Some((i, res)) = recv_until(&rx, deadline) else {
                break;
            };
            answered += 1;
            match res {
                Ok(SealReply::Sealed { last, .. }) => sealed.push((i, last)),
                Ok(SealReply::Fenced { promised }) => return Err(LeaderError::Fenced { promised }),
                Err(ReplicaError::Invalid(m)) => return Err(LeaderError::Corrupt(m)),
                Err(ReplicaError::Unavailable(_)) => {}
            }
        }
        if sealed.len() < need {
            return Err(LeaderError::NoQuorum(format!(
                "sealed {} of {n} replicas, need {need}",
                sealed.len()
            )));
        }

        let best = sealed
            .iter()
            .map(|(_, last)| *last)
            .max_by_key(|last| LogPos::order(last.as_ref()))
            .flatten();
        if let Some(target) = best.filter(|t| t.epoch >= epoch) {
            return Err(LeaderError::Corrupt(format!(
                "epoch {epoch} was already used: the log holds an entry from epoch {}",
                target.epoch
            )));
        }
        let log = match best {
            None => Vec::new(),
            Some(target) => {
                let sources: Vec<usize> = sealed
                    .iter()
                    .filter(|(_, last)| *last == Some(target))
                    .map(|(i, _)| *i)
                    .collect();
                let mut fetched = Err(LeaderError::NoQuorum("no source".into()));
                for i in sources {
                    fetched = fetch_log_until(Arc::clone(&replicas[i]), &key, target, deadline);
                    if fetched.is_ok() {
                        break;
                    }
                }
                fetched?
            }
        };

        let mut matched = vec![None; n];
        for (i, last) in &sealed {
            matched[*i] = match last {
                None => Some(0),
                Some(p) if position_matches(&log, p) => Some(p.seq),
                Some(_) => None,
            };
        }
        let mut leader = Leader {
            key,
            epoch,
            replicas,
            log,
            matched,
            timeout,
            poisoned: None,
        };
        // The whole recovery shares the caller's deadline.
        leader.timeout = deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(1));
        leader.append(Payload::EpochStart)?;
        leader.timeout = timeout;
        Ok(leader)
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// Committed log, including entries inherited from earlier epochs.
    pub fn log(&self) -> &[Stored] {
        &self.log
    }

    pub fn last(&self) -> Option<LogPos> {
        self.log.last().map(Stored::pos)
    }

    /// Set once an append failed with an uncertain or fatal outcome. Every
    /// later append returns this error. Recover under a new epoch.
    pub fn poisoned(&self) -> Option<&LeaderError> {
        self.poisoned.as_ref()
    }

    /// Read barrier (Raft's ReadIndex). Returns once a majority has confirmed
    /// that it has promised no epoch above ours. Every write this leader
    /// committed is in `log()`, and no other owner can commit until it seals a
    /// majority, so `log()` is the committed state at some point during this
    /// call. `Fenced` poisons the leader. `NoQuorum` does not, because a
    /// barrier writes nothing.
    pub fn confirm(&mut self) -> Result<(), LeaderError> {
        if let Some(e) = &self.poisoned {
            return Err(e.clone());
        }
        let n = self.replicas.len();
        let need = quorum(n);
        let deadline = Instant::now() + self.timeout;
        let (tx, rx) = mpsc::channel();
        for (i, r) in self.replicas.iter().enumerate() {
            let (r, key, epoch) = (Arc::clone(r), Arc::clone(&self.key), self.epoch);
            call(&tx, i, move || r.seal(&key, epoch));
        }
        drop(tx);
        let mut confirmed = 0;
        let mut answered = 0;
        let mut failure = None;
        while confirmed < need && answered < n {
            let Some((_, res)) = recv_until(&rx, deadline) else {
                break;
            };
            answered += 1;
            match res {
                Ok(SealReply::Sealed { .. }) => confirmed += 1,
                Ok(SealReply::Fenced { promised }) => {
                    failure = Some(LeaderError::Fenced { promised });
                    break;
                }
                Err(ReplicaError::Invalid(m)) => {
                    failure = Some(LeaderError::Corrupt(m));
                    break;
                }
                Err(ReplicaError::Unavailable(_)) => {}
            }
        }
        let failure = failure.or_else(|| {
            (confirmed < need).then(|| {
                LeaderError::NoQuorum(format!("confirmed by {confirmed} of {n}, need {need}"))
            })
        });
        match failure {
            None => Ok(()),
            // A barrier writes nothing, so missing replies leave the leader
            // usable. A newer epoch or a protocol violation does not.
            Some(e @ LeaderError::NoQuorum(_)) => Err(e),
            Some(e) => {
                self.poisoned = Some(e.clone());
                Err(e)
            }
        }
    }

    /// Append one entry created by this epoch and return once a majority has
    /// stored it. On `Err` the leader is poisoned.
    pub fn append(&mut self, payload: Payload) -> Result<LogPos, LeaderError> {
        let mut positions = self.append_batch(vec![payload])?;
        Ok(positions.pop().expect("one position per payload"))
    }

    /// Append several entries created by this epoch in one quorum round and
    /// return their positions once a majority has stored all of them. On
    /// `Err` none of them is known to be committed, `log()` keeps only the
    /// earlier committed entries, and the leader is poisoned.
    pub fn append_batch(&mut self, payloads: Vec<Payload>) -> Result<Vec<LogPos>, LeaderError> {
        if let Some(e) = &self.poisoned {
            return Err(e.clone());
        }
        if payloads.is_empty() {
            return Ok(Vec::new());
        }
        let committed = self.log.len();
        let result = self.replicate(payloads);
        if let Err(e) = &result {
            // `log()` promises committed entries only. The uncertain entries
            // may still survive on replicas, where a later recovery decides.
            self.log.truncate(committed);
            self.poisoned = Some(e.clone());
        }
        result
    }

    fn replicate(&mut self, payloads: Vec<Payload>) -> Result<Vec<LogPos>, LeaderError> {
        let first = self.log.len() as u64 + 1;
        for payload in payloads {
            let prev = self.last().map_or(Hash::GENESIS, |p| p.hash);
            let entry = Entry {
                seq: self.log.len() as u64 + 1,
                epoch: self.epoch,
                payload,
            };
            let hash = chain(&prev, &entry);
            self.log.push(Stored { entry, hash });
        }
        let target = self.log.len() as u64;
        let n = self.replicas.len();
        let need = quorum(n);
        let deadline = Instant::now() + self.timeout;

        let (tx, rx) = mpsc::channel();
        let mut outstanding = 0;
        // Send only the new entries. A replica that lacks their predecessor
        // answers Mismatch with its last position, and the rewind below sends
        // exactly the missing suffix. Resending from a remembered position
        // instead would grow every request to a replica whose acknowledgements
        // keep arriving after the quorum.
        for i in 0..n {
            self.send(i, first - 1, &tx);
            outstanding += 1;
        }
        let mut rewinds = vec![0u8; n];
        let mut acked = 0;
        while acked < need && outstanding > 0 {
            let Some((i, res)) = recv_until(&rx, deadline) else {
                break;
            };
            outstanding -= 1;
            match res {
                Ok(AppendReply::Ok { matched }) => {
                    if matched > target {
                        return Err(LeaderError::Corrupt(format!(
                            "replica {i} matched {matched} beyond {target}"
                        )));
                    }
                    self.matched[i] = Some(self.matched[i].map_or(matched, |m| m.max(matched)));
                    if matched == target {
                        acked += 1;
                    }
                }
                Ok(AppendReply::Fenced { promised }) => {
                    return Err(LeaderError::Fenced { promised })
                }
                Ok(AppendReply::Mismatch { last }) => {
                    rewinds[i] += 1;
                    if rewinds[i] <= 2 {
                        // First try the replica's own last entry if it is on
                        // our log, then fall back to sending the whole log.
                        let from = match last {
                            Some(p) if rewinds[i] == 1 && position_matches(&self.log, &p) => p.seq,
                            _ => 0,
                        };
                        self.matched[i] = Some(from);
                        self.send(i, from, &tx);
                        outstanding += 1;
                    }
                }
                Err(ReplicaError::Invalid(m)) => {
                    return Err(LeaderError::Corrupt(format!("replica {i} rejected: {m}")))
                }
                Err(ReplicaError::Unavailable(_)) => {}
            }
        }
        if acked < need {
            return Err(LeaderError::NoQuorum(format!(
                "seq {target} stored on {acked} of {n} replicas, need {need}"
            )));
        }
        Ok(self.log[first as usize - 1..]
            .iter()
            .map(Stored::pos)
            .collect())
    }

    /// Send replica `i` every entry after seq `from`.
    fn send(&self, i: usize, from: Seq, tx: &mpsc::Sender<Reply<AppendReply>>) {
        debug_assert!(from <= self.log.len() as u64);
        let req = AppendRequest {
            leader_epoch: self.epoch,
            prev_seq: from,
            prev_hash: match from {
                0 => Hash::GENESIS,
                s => self.log[s as usize - 1].hash,
            },
            entries: self.log[from as usize..]
                .iter()
                .map(|s| s.entry.clone())
                .collect(),
        };
        let (r, key) = (Arc::clone(&self.replicas[i]), Arc::clone(&self.key));
        call(tx, i, move || r.append(&key, &req));
    }
}

/// Whether `key` has no committed entries, decided without taking ownership.
/// A committed entry is stored on a majority, and any two majorities
/// intersect, so a majority of empty logs proves nothing is committed.
/// `Ok(false)` means some replica holds entries, which may or may not be
/// committed: recover to find out.
pub fn committed_empty(
    key: &str,
    replicas: &[Arc<dyn Replica>],
    timeout: Duration,
) -> Result<bool, LeaderError> {
    let n = replicas.len();
    let need = quorum(n);
    let deadline = Instant::now() + timeout;
    let key: Arc<str> = key.into();
    let (tx, rx) = mpsc::channel();
    for (i, r) in replicas.iter().enumerate() {
        let (r, key) = (Arc::clone(r), Arc::clone(&key));
        call(&tx, i, move || r.read(&key, 1, 1));
    }
    drop(tx);
    let (mut empty, mut answered) = (0, 0);
    while empty < need && answered < n {
        let Some((_, res)) = recv_until(&rx, deadline) else {
            break;
        };
        answered += 1;
        match res {
            Ok(entries) if entries.is_empty() => empty += 1,
            Ok(_) => return Ok(false),
            Err(ReplicaError::Invalid(m)) => return Err(LeaderError::Corrupt(m)),
            Err(ReplicaError::Unavailable(_)) => {}
        }
    }
    if empty >= need {
        Ok(true)
    } else {
        Err(LeaderError::NoQuorum(format!(
            "{empty} of {n} replicas answered empty, need {need}"
        )))
    }
}

type Reply<T> = (usize, Result<T, ReplicaError>);

/// Run one replica call on its own thread and send its result to `tx`. A
/// thread that cannot be spawned reports the replica as unavailable.
fn call<T: Send + 'static>(
    tx: &mpsc::Sender<Reply<T>>,
    i: usize,
    f: impl FnOnce() -> Result<T, ReplicaError> + Send + 'static,
) {
    let sender = tx.clone();
    let spawned = thread::Builder::new()
        .name("regional-log-rpc".into())
        .spawn(move || {
            let _ = sender.send((i, f()));
        });
    if spawned.is_err() {
        let _ = tx.send((
            i,
            Err(ReplicaError::Unavailable("cannot spawn thread".into())),
        ));
    }
}

fn recv_until<T>(rx: &mpsc::Receiver<T>, deadline: Instant) -> Option<T> {
    let wait = deadline.saturating_duration_since(Instant::now());
    rx.recv_timeout(wait).ok()
}

fn position_matches(log: &[Stored], p: &LogPos) -> bool {
    p.seq >= 1 && log.get(p.seq as usize - 1).is_some_and(|s| s.pos() == *p)
}

/// Read and verify a replica's log through `target`.
/// `fetch_log` on its own thread, abandoned at `deadline`.
fn fetch_log_until(
    replica: Arc<dyn Replica>,
    key: &str,
    target: LogPos,
    deadline: Instant,
) -> Result<Vec<Stored>, LeaderError> {
    let (tx, rx) = mpsc::channel();
    let key = key.to_string();
    call(&tx, 0, move || {
        Ok(fetch_log(replica.as_ref(), &key, target))
    });
    match recv_until(&rx, deadline) {
        Some((_, Ok(result))) => result,
        Some((_, Err(e))) => Err(LeaderError::NoQuorum(format!("read: {e}"))),
        None => Err(LeaderError::NoQuorum("read timed out".into())),
    }
}

fn fetch_log(replica: &dyn Replica, key: &str, target: LogPos) -> Result<Vec<Stored>, LeaderError> {
    let mut log: Vec<Stored> = Vec::with_capacity((target.seq as usize).min(READ_CHUNK));
    let mut prev = Hash::GENESIS;
    let mut prev_epoch = 0;
    while (log.len() as u64) < target.seq {
        let from = log.len() as u64 + 1;
        let want = ((target.seq - from + 1) as usize).min(READ_CHUNK);
        let chunk = replica.read(key, from, want).map_err(|e| match e {
            ReplicaError::Unavailable(m) => LeaderError::NoQuorum(format!("read: {m}")),
            ReplicaError::Invalid(m) => LeaderError::Corrupt(format!("read: {m}")),
        })?;
        if chunk.is_empty() || chunk.len() > want {
            return Err(LeaderError::NoQuorum(format!(
                "read from seq {from} returned {} entries",
                chunk.len()
            )));
        }
        for (k, s) in chunk.into_iter().enumerate() {
            let seq = from + k as u64;
            // Each read is a consistent snapshot of the replica's log, but a
            // newer owner may truncate it between reads. A break at the start
            // of a later chunk is that race, not corruption.
            if k == 0
                && from > 1
                && (s.entry.epoch < prev_epoch || chain(&prev, &s.entry) != s.hash)
            {
                return Err(LeaderError::NoQuorum(
                    "replica log changed during recovery".into(),
                ));
            }
            if s.entry.seq != seq || s.entry.epoch < prev_epoch {
                return Err(LeaderError::Corrupt(format!(
                    "read returned bad entry at {seq}"
                )));
            }
            let h = chain(&prev, &s.entry);
            if h != s.hash {
                return Err(LeaderError::Corrupt(format!(
                    "chain hash mismatch at {seq}"
                )));
            }
            prev = h;
            prev_epoch = s.entry.epoch;
            log.push(s);
        }
    }
    match log.last() {
        Some(s) if s.pos() == target => Ok(log),
        _ => Err(LeaderError::NoQuorum(
            "replica log changed during recovery".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entry::PageDelta;
    use crate::replica::MemReplica;

    fn cluster(n: usize) -> (Vec<Arc<MemReplica>>, Vec<Arc<dyn Replica>>) {
        let mem: Vec<Arc<MemReplica>> = (0..n).map(|_| Arc::new(MemReplica::new())).collect();
        let dynr = mem
            .iter()
            .map(|m| Arc::clone(m) as Arc<dyn Replica>)
            .collect();
        (mem, dynr)
    }

    fn turn(tag: u8) -> Payload {
        Payload::Turn {
            due: None,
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

    #[test]
    fn commits_on_majority_and_recovers() {
        let (mem, reps) = cluster(3);
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        a.append(turn(1)).unwrap();
        mem[2].set_down(true);
        a.append(turn(2)).unwrap();
        mem[2].set_down(false);
        let b = Leader::recover("k", 2, reps.clone()).unwrap();
        assert_eq!(turn_tags(b.log()), vec![1, 2]);
        // The old owner is fenced on the majority.
        assert!(matches!(a.append(turn(3)), Err(LeaderError::Fenced { .. })));
    }

    #[test]
    fn no_quorum_poisons() {
        let (mem, reps) = cluster(3);
        let mut a = Leader::recover("k", 1, reps).unwrap();
        mem[1].set_down(true);
        mem[2].set_down(true);
        assert!(matches!(a.append(turn(1)), Err(LeaderError::NoQuorum(_))));
        mem[1].set_down(false);
        mem[2].set_down(false);
        assert!(a.append(turn(2)).is_err());
    }

    #[test]
    fn uncommitted_entry_on_minority_is_replaced() {
        let (mem, reps) = cluster(3);
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        a.append(turn(1)).unwrap();
        // Only replica 0 stores turn 2.
        mem[1].set_down(true);
        mem[2].set_down(true);
        assert!(a.append(turn(2)).is_err());
        mem[1].set_down(false);
        mem[2].set_down(false);
        // The new owner seals replicas 1 and 2 only and never sees turn 2.
        mem[0].set_down(true);
        let mut b = Leader::recover("k", 2, reps.clone()).unwrap();
        mem[0].set_down(false);
        b.append(turn(3)).unwrap();
        // A third owner sees the committed history, and replica 0 converges.
        let mut c = Leader::recover("k", 3, reps).unwrap();
        assert_eq!(turn_tags(c.log()), vec![1, 3]);
        // Take replica 1 down so the append must reach replica 0.
        mem[1].set_down(true);
        c.append(turn(4)).unwrap();
        assert_eq!(turn_tags(&mem[0].entries("k")), vec![1, 3, 4]);
    }

    #[test]
    fn minority_entry_adopted_when_sealed() {
        let (mem, reps) = cluster(3);
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        mem[1].set_down(true);
        mem[2].set_down(true);
        assert!(a.append(turn(7)).is_err());
        mem[1].set_down(false);
        // Replica 0 is in the sealed majority, so the unacknowledged turn is
        // adopted and becomes committed. The caller saw an uncertain outcome.
        let b = Leader::recover("k", 2, reps).unwrap();
        assert_eq!(turn_tags(b.log()), vec![7]);
    }

    #[test]
    fn lagging_replica_catches_up() {
        let (mem, reps) = cluster(3);
        mem[2].set_down(true);
        let mut a = Leader::recover("k", 1, reps).unwrap();
        for t in 1..=5 {
            a.append(turn(t)).unwrap();
        }
        mem[2].set_down(false);
        mem[0].set_down(true);
        a.append(turn(6)).unwrap();
        assert_eq!(turn_tags(&mem[2].entries("k")), vec![1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn stale_owner_cannot_commit_after_seal() {
        let (_mem, reps) = cluster(3);
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        let _b = Leader::recover("k", 2, reps).unwrap();
        assert!(matches!(
            a.append(turn(1)),
            Err(LeaderError::Fenced { promised: 2 })
        ));
    }

    #[test]
    fn confirm_detects_a_newer_owner() {
        let (_mem, reps) = cluster(3);
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        a.confirm().unwrap();
        let _b = Leader::recover("k", 2, reps).unwrap();
        assert!(matches!(
            a.confirm(),
            Err(LeaderError::Fenced { promised: 2 })
        ));
        assert!(a.poisoned().is_some());
    }

    #[test]
    fn confirm_needs_a_majority() {
        let (mem, reps) = cluster(3);
        let mut a = Leader::recover_with("k", 1, reps, Duration::from_millis(100)).unwrap();
        mem[0].set_down(true);
        a.confirm().unwrap();
        mem[1].set_down(true);
        assert!(matches!(a.confirm(), Err(LeaderError::NoQuorum(_))));
    }

    #[test]
    fn committed_empty_without_taking_ownership() {
        let (mem, reps) = cluster(3);
        let t = Duration::from_millis(100);
        assert!(committed_empty("k", &reps, t).unwrap());
        assert_eq!(mem[0].promised("k"), 0, "probe seals nothing");
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        a.append(turn(1)).unwrap();
        assert!(!committed_empty("k", &reps, t).unwrap());
        mem[0].set_down(true);
        mem[1].set_down(true);
        assert!(matches!(
            committed_empty("k2", &reps, t),
            Err(LeaderError::NoQuorum(_))
        ));
    }

    #[test]
    fn truncation_between_read_chunks_is_retryable() {
        use crate::replica::AppendRequest;
        use std::sync::Mutex;

        /// Truncates its log right after serving the first read chunk.
        struct Racing {
            inner: MemReplica,
            hook: Mutex<Option<AppendRequest>>,
        }
        impl Replica for Racing {
            fn seal(&self, k: &str, e: Epoch) -> Result<SealReply, ReplicaError> {
                self.inner.seal(k, e)
            }
            fn append(&self, k: &str, r: &AppendRequest) -> Result<AppendReply, ReplicaError> {
                self.inner.append(k, r)
            }
            fn read(&self, k: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
                let out = self.inner.read(k, from, max);
                if let Some(req) = self.hook.lock().unwrap().take() {
                    self.inner.append(k, &req).unwrap();
                }
                out
            }
            fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
                self.inner.due(now, limit)
            }
        }

        let (mem, reps) = cluster(1);
        let mut a = Leader::recover("k", 1, reps).unwrap();
        for t in 0..299u16 {
            a.append(turn(t as u8)).unwrap();
        }
        let entries = mem[0].entries("k");
        let target = entries.last().unwrap().pos();
        assert!(target.seq as usize > READ_CHUNK);
        // A newer owner replaces everything from seq 200 on.
        let racing = Racing {
            inner: MemReplica::new(),
            hook: Mutex::new(Some(AppendRequest {
                leader_epoch: 9,
                prev_seq: 199,
                prev_hash: entries[198].hash,
                entries: (200..=260)
                    .map(|seq| Entry {
                        seq,
                        epoch: 9,
                        payload: Payload::EpochStart,
                    })
                    .collect(),
            })),
        };
        racing
            .inner
            .append(
                "k",
                &AppendRequest {
                    leader_epoch: 1,
                    prev_seq: 0,
                    prev_hash: Hash::GENESIS,
                    entries: entries.iter().map(|s| s.entry.clone()).collect(),
                },
            )
            .unwrap();
        assert!(matches!(
            fetch_log(&racing, "k", target),
            Err(LeaderError::NoQuorum(_))
        ));
    }

    #[test]
    fn a_replica_that_always_answers_last_gets_small_requests() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        /// Applies every append, but only after the other replicas answered.
        struct Late {
            inner: MemReplica,
            largest: AtomicUsize,
        }
        impl Replica for Late {
            fn seal(&self, k: &str, e: Epoch) -> Result<SealReply, ReplicaError> {
                self.inner.seal(k, e)
            }
            fn append(&self, k: &str, r: &AppendRequest) -> Result<AppendReply, ReplicaError> {
                self.largest.fetch_max(r.entries.len(), Ordering::SeqCst);
                thread::sleep(Duration::from_millis(5));
                self.inner.append(k, r)
            }
            fn read(&self, k: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
                self.inner.read(k, from, max)
            }
            fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
                self.inner.due(now, limit)
            }
        }

        let late = Arc::new(Late {
            inner: MemReplica::new(),
            largest: AtomicUsize::new(0),
        });
        let reps: Vec<Arc<dyn Replica>> = vec![
            Arc::new(MemReplica::new()),
            Arc::new(MemReplica::new()),
            late.clone(),
        ];
        let mut a = Leader::recover("k", 1, reps).unwrap();
        for t in 0..40 {
            a.append(turn(t)).unwrap();
            // Let the late reply land before the next append.
            thread::sleep(Duration::from_millis(8));
        }
        assert_eq!(late.inner.entries("k").len(), 41);
        assert!(
            late.largest.load(Ordering::SeqCst) <= 2,
            "largest request to the late replica had {} entries",
            late.largest.load(Ordering::SeqCst)
        );
    }

    #[test]
    fn append_batch_commits_every_entry_in_one_round() {
        let (mem, reps) = cluster(3);
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        let positions = a.append_batch(vec![turn(1), turn(2), turn(3)]).unwrap();
        assert_eq!(
            positions.iter().map(|p| p.seq).collect::<Vec<_>>(),
            [2, 3, 4]
        );
        assert_eq!(positions.last().copied(), a.last());
        // A replica that missed the whole batch catches up on the next one.
        mem[2].set_down(true);
        a.append_batch(vec![turn(4), turn(5)]).unwrap();
        mem[2].set_down(false);
        mem[0].set_down(true);
        a.append_batch(vec![turn(6)]).unwrap();
        assert_eq!(turn_tags(&mem[2].entries("k")), vec![1, 2, 3, 4, 5, 6]);
        let b = Leader::recover("k", 2, reps).unwrap();
        assert_eq!(turn_tags(b.log()), vec![1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn failed_batch_leaves_only_committed_entries() {
        let (mem, reps) = cluster(3);
        let mut a = Leader::recover_with("k", 1, reps, Duration::from_millis(100)).unwrap();
        a.append(turn(1)).unwrap();
        mem[1].set_down(true);
        mem[2].set_down(true);
        assert!(a.append_batch(vec![turn(2), turn(3)]).is_err());
        assert_eq!(turn_tags(a.log()), vec![1]);
        assert!(a.append_batch(Vec::new()).is_err(), "poisoned");
    }

    #[test]
    fn hung_replicas_time_out() {
        struct Hang;
        impl Replica for Hang {
            fn seal(&self, _: &str, _: Epoch) -> Result<SealReply, ReplicaError> {
                thread::sleep(Duration::from_secs(60));
                unreachable!()
            }
            fn append(&self, _: &str, _: &AppendRequest) -> Result<AppendReply, ReplicaError> {
                thread::sleep(Duration::from_secs(60));
                unreachable!()
            }
            fn read(&self, _: &str, _: Seq, _: usize) -> Result<Vec<Stored>, ReplicaError> {
                unreachable!()
            }
            fn due(&self, _: i64, _: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
                unreachable!()
            }
        }
        let reps: Vec<Arc<dyn Replica>> =
            vec![Arc::new(MemReplica::new()), Arc::new(Hang), Arc::new(Hang)];
        let start = Instant::now();
        let err = Leader::recover_with("k", 1, reps, Duration::from_millis(100)).unwrap_err();
        assert!(matches!(err, LeaderError::NoQuorum(_)));
        assert!(start.elapsed() < Duration::from_secs(5));
    }
}
