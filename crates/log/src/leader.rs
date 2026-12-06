//! Owner-side protocol: recovery under a fresh epoch and quorum appends.

use std::fmt;
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::dispatch::Dispatcher;
use crate::entry::{chain, Base, Entry, Epoch, Hash, LogPos, Payload, Seq, Stored};
use crate::replica::{
    AppendReply, AppendRequest, InstallReply, InstallRequest, Replica, ReplicaError, SealReply,
};

/// Majority of `n` replicas.
pub fn quorum(n: usize) -> usize {
    n / 2 + 1
}

/// Default number of committed tail entries retained in leader memory.
pub const DEFAULT_RETAIN_WINDOW: usize = 1024;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BaseMeta {
    pos: LogPos,
    turns: u64,
    due: Option<i64>,
}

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
    /// Metadata for the compacted prefix (`seq <= base.pos.seq`).
    base: Option<BaseMeta>,
    /// Base image loaded during recovery, held until [`Leader::take_base_image`]
    /// is called or the leader's base advances past it.
    base_image: Option<Vec<u8>>,
    /// Contiguous tail entries starting at `base_seq() + 1`.
    log: Vec<Stored>,
    /// Highest seq known to be committed (`0` before recovery commits `EpochStart`).
    commit: Seq,
    /// Maximum number of committed tail entries retained in memory.
    retain_window: usize,
    /// Highest seq known to match our log on each replica. `None`: unknown.
    matched: Vec<Option<Seq>>,
    timeout: Duration,
    dispatcher: Arc<Dispatcher>,
    /// Per-leader ordering lane so successive appends to one replica execute
    /// in FIFO order and cannot overtake earlier in-flight appends.
    lane: u64,
    poisoned: Option<LeaderError>,
    /// Recovered lazily: `EpochStart` is not yet committed, so inherited
    /// entries in `log()` may be uncommitted. The next append carries it.
    pending_start: bool,
}

impl fmt::Debug for Leader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Leader")
            .field("key", &self.key)
            .field("epoch", &self.epoch)
            .field("base", &self.base)
            .field("last", &self.last())
            .field("commit", &self.commit)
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

    /// Seal a majority at `epoch`, adopt the most up-to-date log (base plus
    /// tail) among the sealed replicas, and commit an `EpochStart` entry. On
    /// success every entry in `log()` is committed and the caller may serve
    /// the key.
    pub fn recover_with(
        key: &str,
        epoch: Epoch,
        replicas: Vec<Arc<dyn Replica>>,
        timeout: Duration,
    ) -> Result<Leader, LeaderError> {
        Self::recover_with_dispatcher(
            key,
            epoch,
            replicas,
            timeout,
            Arc::clone(Dispatcher::global()),
        )
    }

    /// Same as [`Leader::recover_with`], using a caller-supplied [`Dispatcher`]
    /// for all replica calls made during recovery and by the returned `Leader`.
    pub fn recover_with_dispatcher(
        key: &str,
        epoch: Epoch,
        replicas: Vec<Arc<dyn Replica>>,
        timeout: Duration,
        dispatcher: Arc<Dispatcher>,
    ) -> Result<Leader, LeaderError> {
        Self::recover_inner(key, epoch, replicas, timeout, dispatcher, false)
    }

    /// Recovery that defers `EpochStart`: seal a majority and adopt the most
    /// up-to-date log, but commit `EpochStart` with the next append (or the
    /// next `confirm`) instead of in its own round.
    ///
    /// Until then `log()` and `base()` may include inherited entries that are
    /// not yet committed. Use the state only for work whose outcome is
    /// published through this leader, such as staging a turn whose reply waits
    /// for its own append. Anything that exposes state without appending,
    /// like a read or an existing receipt, must call `confirm()` first.
    /// `is_settled()` reports whether that is still needed.
    pub fn recover_lazy(
        key: &str,
        epoch: Epoch,
        replicas: Vec<Arc<dyn Replica>>,
        timeout: Duration,
    ) -> Result<Leader, LeaderError> {
        Self::recover_inner(
            key,
            epoch,
            replicas,
            timeout,
            Arc::clone(Dispatcher::global()),
            true,
        )
    }

    fn recover_inner(
        key: &str,
        epoch: Epoch,
        replicas: Vec<Arc<dyn Replica>>,
        timeout: Duration,
        dispatcher: Arc<Dispatcher>,
        lazy: bool,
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
            let key = Arc::clone(&key);
            dispatcher.submit(r, i, &tx, move |r| r.seal(&key, epoch));
        }
        drop(tx);
        let mut sealed: Vec<(usize, Option<LogPos>)> = Vec::new();
        let mut sealed_bases: Vec<(usize, Option<LogPos>)> = Vec::new();
        let mut answered = 0;
        while sealed.len() < need && answered < n {
            let Some((i, res)) = recv_until(&rx, deadline) else {
                break;
            };
            answered += 1;
            match res {
                Ok(SealReply::Sealed { last, base, .. }) => {
                    sealed.push((i, last));
                    sealed_bases.push((i, base));
                }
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
        let (fetched_base, log) = match best {
            None => (None, Vec::new()),
            Some(target) => {
                let sources: Vec<usize> = sealed
                    .iter()
                    .filter(|(_, last)| *last == Some(target))
                    .map(|(i, _)| *i)
                    .collect();
                let mut fetched = Err(LeaderError::NoQuorum("no source".into()));
                for i in sources {
                    let has_base = sealed_bases
                        .iter()
                        .find(|(j, _)| *j == i)
                        .is_none_or(|(_, b)| b.is_some());
                    fetched = fetch_state_until(
                        &dispatcher,
                        &replicas[i],
                        &key,
                        target,
                        deadline,
                        has_base,
                    );
                    if fetched.is_ok() {
                        break;
                    }
                }
                fetched?
            }
        };

        let (base, base_image) = match fetched_base {
            Some(b) => (
                Some(BaseMeta {
                    pos: b.pos,
                    turns: b.turns,
                    due: b.due,
                }),
                Some(b.image),
            ),
            None => (None, None),
        };

        let lane = dispatcher.next_lane();
        let mut leader = Leader {
            key,
            epoch,
            replicas,
            base,
            base_image,
            log,
            commit: 0,
            retain_window: DEFAULT_RETAIN_WINDOW,
            matched: vec![None; n],
            timeout,
            dispatcher,
            lane,
            poisoned: None,
            pending_start: lazy,
        };
        for (i, last) in &sealed {
            leader.matched[*i] = match last {
                None => Some(0),
                Some(p) if leader.position_matches(p) => Some(p.seq),
                Some(_) => None,
            };
        }
        // The whole recovery shares the caller's deadline. Do not trim the
        // tail before returning so `take_base_image()` and `log()` match.
        if !lazy {
            leader.timeout = deadline
                .saturating_duration_since(Instant::now())
                .max(Duration::from_millis(1));
            leader.append_batch_inner(vec![Payload::EpochStart], false)?;
            leader.timeout = timeout;
        }
        Ok(leader)
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    /// Whether this epoch's `EpochStart` is committed, so `log()` holds only
    /// committed entries. False only after `recover_lazy` until the first
    /// successful append or `confirm`.
    pub fn is_settled(&self) -> bool {
        !self.pending_start
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// Committed tail entries (`seq > base.pos.seq`), including entries
    /// inherited from earlier epochs.
    pub fn log(&self) -> &[Stored] {
        &self.log
    }

    /// Metadata of the compacted prefix (`(pos, turns, due)`), if any.
    pub fn base(&self) -> Option<(LogPos, u64, Option<i64>)> {
        self.base.map(|b| (b.pos, b.turns, b.due))
    }

    /// Take the base database image fetched during recovery, once.
    ///
    /// Call this immediately after `recover` before appending, as advancing the
    /// leader's base metadata via tail trimming drops an untaken image so it
    /// can never disagree with `base()`.
    pub fn take_base_image(&mut self) -> Option<Vec<u8>> {
        self.base_image.take()
    }

    /// Highest seq this leader knows is committed.
    pub fn commit(&self) -> Seq {
        self.commit
    }

    /// Configure the maximum number of committed tail entries retained in
    /// leader memory (default: [`DEFAULT_RETAIN_WINDOW`]).
    pub fn with_retain_window(mut self, window: usize) -> Self {
        self.set_retain_window(window);
        self
    }

    /// Update the retained committed tail window and trim immediately if
    /// uncommitted appends are not in flight.
    pub fn set_retain_window(&mut self, window: usize) {
        self.retain_window = window;
        if self.poisoned.is_none() {
            self.trim_tail();
        }
    }

    pub fn last(&self) -> Option<LogPos> {
        self.log
            .last()
            .map(Stored::pos)
            .or_else(|| self.base.map(|b| b.pos))
    }

    /// Set once an append failed with an uncertain or fatal outcome. Every
    /// later append returns this error. Recover under a new epoch.
    pub fn poisoned(&self) -> Option<&LeaderError> {
        self.poisoned.as_ref()
    }

    /// Read barrier (Raft's ReadIndex). Returns once a majority has confirmed
    /// that it has promised no epoch above ours. Every write this leader
    /// committed is in `log()` (and `base()`), and no other owner can commit
    /// until it seals a majority, so the leader's state is the committed state
    /// at some point during this call. `Fenced` poisons the leader. `NoQuorum`
    /// does not, because a barrier writes nothing.
    pub fn confirm(&mut self) -> Result<(), LeaderError> {
        if let Some(e) = &self.poisoned {
            return Err(e.clone());
        }
        if self.pending_start {
            // Committing `EpochStart` settles the inherited entries, and a
            // majority accepting an append under this epoch is also proof
            // that no newer owner has sealed a majority.
            return self.append_batch_inner(Vec::new(), true).map(|_| ());
        }
        let n = self.replicas.len();
        let need = quorum(n);
        let deadline = Instant::now() + self.timeout;
        let (tx, rx) = mpsc::channel();
        for (i, r) in self.replicas.iter().enumerate() {
            let (key, epoch) = (Arc::clone(&self.key), self.epoch);
            self.dispatcher
                .submit(r, i, &tx, move |r| r.seal(&key, epoch));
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
        self.append_batch_inner(payloads, true)
    }

    fn append_batch_inner(
        &mut self,
        payloads: Vec<Payload>,
        trim: bool,
    ) -> Result<Vec<LogPos>, LeaderError> {
        if let Some(e) = &self.poisoned {
            return Err(e.clone());
        }
        if payloads.is_empty() && !self.pending_start {
            return Ok(Vec::new());
        }
        let start = self.pending_start;
        let mut payloads = payloads;
        if start {
            payloads.insert(0, Payload::EpochStart);
        }
        let committed_tail_len = self.log.len();
        let result = self.replicate(payloads);
        match result {
            Ok(mut positions) => {
                // The commit index covers every replicated entry, including
                // an internal EpochStart that callers do not see.
                if let Some(last) = positions.last() {
                    self.commit = last.seq;
                }
                if start {
                    // Committing this epoch's start commits every entry it
                    // inherited.
                    self.pending_start = false;
                    positions.remove(0);
                }
                if trim {
                    self.trim_tail();
                }
                Ok(positions)
            }
            Err(e) => {
                // `log()` promises committed entries only. The uncertain entries
                // may still survive on replicas, where a later recovery decides.
                self.log.truncate(committed_tail_len);
                self.poisoned = Some(e.clone());
                Err(e)
            }
        }
    }

    fn base_seq(&self) -> Seq {
        self.base.map_or(0, |b| b.pos.seq)
    }

    fn pos_at(&self, seq: Seq) -> Option<LogPos> {
        if seq == 0 {
            return None;
        }
        if let Some(b) = &self.base {
            if seq < b.pos.seq {
                return None;
            }
            if seq == b.pos.seq {
                return Some(b.pos);
            }
            let idx = usize::try_from(seq - b.pos.seq - 1).ok()?;
            return self.log.get(idx).map(Stored::pos);
        }
        let idx = usize::try_from(seq - 1).ok()?;
        self.log.get(idx).map(Stored::pos)
    }

    fn position_matches(&self, p: &LogPos) -> bool {
        self.pos_at(p.seq).is_some_and(|known| known == *p)
    }

    fn trim_tail(&mut self) {
        let base_seq = self.base_seq();
        let committed_in_tail =
            usize::try_from(self.commit.saturating_sub(base_seq)).unwrap_or(usize::MAX);
        let committed_in_tail = committed_in_tail.min(self.log.len());
        if committed_in_tail <= self.retain_window {
            return;
        }
        let drop_count = committed_in_tail - self.retain_window;
        let mut turns = self.base.map_or(0, |b| b.turns);
        let mut due = self.base.and_then(|b| b.due);
        for stored in &self.log[..drop_count] {
            if let Payload::Turn { due: d, .. } = stored.entry.payload {
                turns += 1;
                due = d;
            }
        }
        let pos = self.log[drop_count - 1].pos();
        self.base = Some(BaseMeta { pos, turns, due });
        self.base_image = None;
        self.log.drain(..drop_count);
    }

    fn replicate(&mut self, payloads: Vec<Payload>) -> Result<Vec<LogPos>, LeaderError> {
        let base_seq = self.base_seq();
        let first_tail_idx = self.log.len();
        let first = base_seq + first_tail_idx as u64 + 1;
        for payload in payloads {
            let prev = self.last().map_or(Hash::GENESIS, |p| p.hash);
            let entry = Entry {
                seq: base_seq + self.log.len() as u64 + 1,
                epoch: self.epoch,
                payload,
            };
            let hash = chain(&prev, &entry);
            self.log.push(Stored { entry, hash });
        }
        let target = base_seq + self.log.len() as u64;
        let n = self.replicas.len();
        let need = quorum(n);
        let deadline = Instant::now() + self.timeout;

        let (tx, rx) = mpsc::channel();
        let mut outstanding = 0;
        // Send only the new entries. A replica that lacks their predecessor
        // answers Mismatch with its last position, and the rewind below sends
        // the missing suffix (or installs a base if the replica fell behind
        // the leader's base).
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
                    if rewinds[i] == 1 {
                        if let Some(p) = last.filter(|p| self.position_matches(p)) {
                            self.matched[i] = Some(p.seq);
                            self.send(i, p.seq, &tx);
                            outstanding += 1;
                        } else if self.base.is_none() {
                            self.matched[i] = Some(0);
                            self.send(i, 0, &tx);
                            outstanding += 1;
                        } else if last.is_some_and(|p| p.seq >= base_seq) {
                            // Replica has entries at or beyond our base: try
                            // sending from `base_seq` before resorting to an
                            // install snapshot transfer.
                            self.matched[i] = Some(base_seq);
                            self.send(i, base_seq, &tx);
                            outstanding += 1;
                        } else {
                            // Replica's log ends before our base: catch up via
                            // InstallSnapshot + tail.
                            rewinds[i] = 2;
                            self.send_install_and_tail(i, first - 1, deadline, &tx);
                            outstanding += 1;
                        }
                    } else if rewinds[i] == 2 {
                        if self.base.is_none() {
                            self.matched[i] = Some(0);
                            self.send(i, 0, &tx);
                            outstanding += 1;
                        } else {
                            self.send_install_and_tail(i, first - 1, deadline, &tx);
                            outstanding += 1;
                        }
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
        Ok(self.log[first_tail_idx..].iter().map(Stored::pos).collect())
    }

    /// Send replica `i` every entry after seq `from` (`from >= base_seq()`).
    fn send(&self, i: usize, from: Seq, tx: &mpsc::Sender<Reply<AppendReply>>) {
        let base_seq = self.base_seq();
        debug_assert!(from >= base_seq && from <= base_seq + self.log.len() as u64);
        let prev_hash = if from == 0 {
            Hash::GENESIS
        } else if from == base_seq {
            self.base
                .expect("base present for non-zero base_seq")
                .pos
                .hash
        } else {
            self.log[(from - base_seq - 1) as usize].hash
        };
        let start_idx = (from - base_seq) as usize;
        let req = AppendRequest {
            leader_epoch: self.epoch,
            prev_seq: from,
            prev_hash,
            entries: self.log[start_idx..]
                .iter()
                .map(|s| s.entry.clone())
                .collect(),
            commit: self.commit,
        };
        let key = Arc::clone(&self.key);
        self.dispatcher
            .submit_ordered(&self.replicas[i], self.lane, i, tx, move |r| {
                r.append(&key, &req)
            });
    }

    /// Fetch a base from another replica whose position is on our committed
    /// history (`base_seq <= base.pos.seq <= max_base_seq` with matching hash),
    /// install it on replica `i`, and then append the remaining tail.
    fn send_install_and_tail(
        &self,
        i: usize,
        max_base_seq: Seq,
        deadline: Instant,
        tx: &mpsc::Sender<Reply<AppendReply>>,
    ) {
        let Some(base) = self.base else {
            let _ = tx.send((
                i,
                Err(ReplicaError::Unavailable(
                    "no leader base for install".into(),
                )),
            ));
            return;
        };
        let key = Arc::clone(&self.key);
        let epoch = self.epoch;
        let commit = self.commit;
        let dispatcher = Arc::clone(&self.dispatcher);
        let others: Vec<Arc<dyn Replica>> = self
            .replicas
            .iter()
            .enumerate()
            .filter(|&(j, _)| j != i)
            .map(|(_, r)| Arc::clone(r))
            .collect();
        let tail = self.log.clone();

        self.dispatcher.submit_ordered(
            &self.replicas[i],
            self.lane,
            i,
            tx,
            move |target_replica| {
                if others.is_empty() {
                    return Err(ReplicaError::Unavailable(
                        "no other replica available to source a base".into(),
                    ));
                }
                let (btx, brx) = mpsc::channel();
                for (idx, peer) in others.iter().enumerate() {
                    let key = Arc::clone(&key);
                    dispatcher.submit(peer, idx, &btx, move |peer| peer.base(&key));
                }
                drop(btx);

                let mut chosen: Option<Base> = None;
                let mut answered = 0;
                while answered < others.len() {
                    let Some((_, res)) = recv_until(&brx, deadline) else {
                        break;
                    };
                    answered += 1;
                    if let Ok(Some(cand)) = res {
                        if cand.verify().is_err() {
                            continue;
                        }
                        let seq = cand.pos.seq;
                        if seq < base.pos.seq || seq > max_base_seq {
                            continue;
                        }
                        let expected = if seq == base.pos.seq {
                            Some(base.pos)
                        } else {
                            tail.get((seq - base.pos.seq - 1) as usize).map(Stored::pos)
                        };
                        if expected == Some(cand.pos) {
                            chosen = Some(cand);
                            break;
                        }
                    }
                }
                let Some(chosen_base) = chosen else {
                    return Err(ReplicaError::Unavailable(
                        "no suitable base available for lagging replica".into(),
                    ));
                };
                let base_pos = chosen_base.pos;
                match target_replica.install(
                    &key,
                    &InstallRequest {
                        leader_epoch: epoch,
                        base: chosen_base,
                    },
                )? {
                    InstallReply::Fenced { promised } => {
                        return Ok(AppendReply::Fenced { promised })
                    }
                    InstallReply::Ok { matched } => {
                        if matched != base_pos.seq {
                            return Err(ReplicaError::Invalid(format!(
                                "install matched {matched}, expected {}",
                                base_pos.seq
                            )));
                        }
                    }
                }
                let start_idx = (base_pos.seq - base.pos.seq) as usize;
                let req = AppendRequest {
                    leader_epoch: epoch,
                    prev_seq: base_pos.seq,
                    prev_hash: base_pos.hash,
                    entries: tail[start_idx..].iter().map(|s| s.entry.clone()).collect(),
                    commit,
                };
                target_replica.append(&key, &req)
            },
        );
    }
}

/// Whether `key` has no committed entries, decided without taking ownership.
/// A committed entry (or compacted base) is stored on a majority, and any two
/// majorities intersect, so a majority of empty hints proves nothing is
/// committed. `Ok(false)` means some replica holds entries or a base, which
/// may or may not be committed: recover to find out.
pub fn committed_empty(
    key: &str,
    replicas: &[Arc<dyn Replica>],
    timeout: Duration,
) -> Result<bool, LeaderError> {
    committed_empty_with_dispatcher(key, replicas, timeout, Dispatcher::global())
}

/// Same as [`committed_empty`], using a caller-supplied [`Dispatcher`].
pub fn committed_empty_with_dispatcher(
    key: &str,
    replicas: &[Arc<dyn Replica>],
    timeout: Duration,
    dispatcher: &Dispatcher,
) -> Result<bool, LeaderError> {
    let n = replicas.len();
    let need = quorum(n);
    let deadline = Instant::now() + timeout;
    let key: Arc<str> = key.into();
    let (tx, rx) = mpsc::channel();
    for (i, r) in replicas.iter().enumerate() {
        let key = Arc::clone(&key);
        dispatcher.submit(r, i, &tx, move |r| r.hints(&[key.to_string()]));
    }
    drop(tx);
    let (mut empty, mut answered) = (0, 0);
    while empty < need && answered < n {
        let Some((_, res)) = recv_until(&rx, deadline) else {
            break;
        };
        answered += 1;
        match res {
            Ok(hints) => match hints.as_slice() {
                [None] => empty += 1,
                [Some(_)] => return Ok(false),
                _ => {
                    return Err(LeaderError::Corrupt(format!(
                        "hints returned {} items for 1 key",
                        hints.len()
                    )))
                }
            },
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

fn recv_until<T>(rx: &mpsc::Receiver<T>, deadline: Instant) -> Option<T> {
    let wait = deadline.saturating_duration_since(Instant::now());
    rx.recv_timeout(wait).ok()
}

/// Fetch and verify a replica's base (if any) and tail through `target`, on a
/// dispatcher worker, abandoned at `deadline`.
fn fetch_state_until(
    dispatcher: &Dispatcher,
    replica: &Arc<dyn Replica>,
    key: &str,
    target: LogPos,
    deadline: Instant,
    has_base: bool,
) -> Result<(Option<Base>, Vec<Stored>), LeaderError> {
    let (tx, rx) = mpsc::channel();
    let key = key.to_string();
    dispatcher.submit(replica, 0, &tx, move |r| {
        Ok(fetch_state(r, &key, target, has_base))
    });
    match recv_until(&rx, deadline) {
        Some((_, Ok(result))) => result,
        Some((_, Err(e))) => Err(LeaderError::NoQuorum(format!("read: {e}"))),
        None => Err(LeaderError::NoQuorum("read timed out".into())),
    }
}

/// Read a replica's base (if its seal reply reported one) and its tail
/// through `target`. Skipping `base()` when the seal reported none saves a
/// round trip; if the replica compacts in between, the tail read reports
/// "compacted" and recovery retries.
fn fetch_state(
    replica: &dyn Replica,
    key: &str,
    target: LogPos,
    has_base: bool,
) -> Result<(Option<Base>, Vec<Stored>), LeaderError> {
    let base = if has_base {
        replica.base(key).map_err(|e| match e {
            ReplicaError::Unavailable(m) => LeaderError::NoQuorum(format!("base: {m}")),
            ReplicaError::Invalid(m) => LeaderError::Corrupt(format!("base: {m}")),
        })?
    } else {
        None
    };
    if let Some(b) = &base {
        b.verify()
            .map_err(|e| LeaderError::Corrupt(format!("base verify: {e}")))?;
        if b.pos.seq > target.seq {
            return Err(LeaderError::NoQuorum(
                "replica compacted past target during recovery".into(),
            ));
        }
        if b.pos.seq == target.seq {
            if b.pos == target {
                return Ok((base, Vec::new()));
            }
            return Err(LeaderError::NoQuorum(
                "replica log changed during recovery".into(),
            ));
        }
    }

    let start_seq = base.as_ref().map_or(1, |b| b.pos.seq + 1);
    let mut prev = base.as_ref().map_or(Hash::GENESIS, |b| b.pos.hash);
    let mut prev_epoch = base.as_ref().map_or(0, |b| b.pos.epoch);
    let total = target.seq - start_seq + 1;
    let mut log: Vec<Stored> = Vec::with_capacity((total as usize).min(READ_CHUNK));
    while start_seq + log.len() as u64 <= target.seq {
        let from = start_seq + log.len() as u64;
        let want = ((target.seq - from + 1) as usize).min(READ_CHUNK);
        let chunk = replica.read(key, from, want).map_err(|e| match e {
            ReplicaError::Unavailable(m) => LeaderError::NoQuorum(format!("read: {m}")),
            ReplicaError::Invalid(m) if m == "compacted" => {
                LeaderError::NoQuorum("replica compacted during recovery".into())
            }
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
                && from > start_seq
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
    let final_pos = log
        .last()
        .map(Stored::pos)
        .or_else(|| base.as_ref().map(|b| b.pos));
    match final_pos {
        Some(p) if p == target => Ok((base, log)),
        _ => Err(LeaderError::NoQuorum(
            "replica log changed during recovery".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;
    use crate::entry::PageDelta;
    use crate::pages::{apply_delta, materialize};
    use crate::replica::MemReplica;

    fn cluster(n: usize) -> (Vec<Arc<MemReplica>>, Vec<Arc<dyn Replica>>) {
        let mem: Vec<Arc<MemReplica>> = (0..n).map(|_| Arc::new(MemReplica::new())).collect();
        let dynr = mem
            .iter()
            .map(|m| Arc::clone(m) as Arc<dyn Replica>)
            .collect();
        (mem, dynr)
    }

    fn cluster_with_compaction(
        n: usize,
        entries: u64,
        bytes: usize,
    ) -> (Vec<Arc<MemReplica>>, Vec<Arc<dyn Replica>>) {
        let mem: Vec<Arc<MemReplica>> = (0..n)
            .map(|_| Arc::new(MemReplica::with_compaction(entries, bytes)))
            .collect();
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

    fn turn_page(pgno: u32, db_pages: u32, tag: u8, due: Option<i64>) -> Payload {
        Payload::Turn {
            due,
            delta: PageDelta {
                page_size: 512,
                db_pages,
                pages: vec![(pgno, vec![tag; 512])],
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

    fn materialize_leader(leader: &mut Leader) -> Vec<u8> {
        let mut img = leader.take_base_image().unwrap_or_default();
        for s in leader.log() {
            if let Payload::Turn { delta, .. } = &s.entry.payload {
                apply_delta(&mut img, delta).unwrap();
            }
        }
        img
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
    fn committed_empty_treats_base_only_key_as_non_empty() {
        let (mem, reps) = cluster_with_compaction(3, 2, 0);
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        a.append(turn(1)).unwrap();
        a.append(turn(2)).unwrap();
        // Force compaction via an extra append carrying commit=3.
        a.append(turn(3)).unwrap();
        // Compact remaining tail on all replicas so tail is empty and only base exists.
        for r in &mem {
            let last = r.entries("k").last().unwrap().pos();
            let base =
                crate::pages::fold_base(r.stored_base("k").as_ref(), &r.entries("k")).unwrap();
            assert_eq!(base.pos, last);
            r.install(
                "k",
                &InstallRequest {
                    leader_epoch: 1,
                    base,
                },
            )
            .unwrap();
            assert!(r.entries("k").is_empty());
            assert!(r.stored_base("k").is_some());
        }
        assert!(!committed_empty("k", &reps, Duration::from_millis(200)).unwrap());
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

        // Disable compaction here because this test specifically exercises
        // multi-chunk tail reads across `READ_CHUNK`.
        let (mem, reps) = cluster_with_compaction(1, 0, 0);
        let mut a = Leader::recover("k", 1, reps).unwrap();
        for t in 0..299u16 {
            a.append(turn(t as u8)).unwrap();
        }
        let entries = mem[0].entries("k");
        let target = entries.last().unwrap().pos();
        assert!(target.seq as usize > READ_CHUNK);
        // A newer owner replaces everything from seq 200 on.
        let racing = Racing {
            inner: MemReplica::with_compaction(0, 0),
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
                commit: 0,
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
                    commit: 0,
                },
            )
            .unwrap();
        assert!(matches!(
            fetch_state(&racing, "k", target, true),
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
    fn lazy_recovery_commits_epoch_start_with_the_first_append() {
        let (mem, reps) = cluster(3);
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        a.append(turn(1)).unwrap();
        drop(a);
        let mut b = Leader::recover_lazy("k", 2, reps.clone(), Duration::from_secs(5)).unwrap();
        assert!(!b.is_settled());
        // Nothing was written for the takeover itself.
        assert!(mem.iter().all(|m| m.entries("k").len() == 2));
        let pos = b.append_batch(vec![turn(2), turn(3)]).unwrap();
        assert!(b.is_settled());
        assert_eq!(pos.len(), 2, "one position per payload, not for EpochStart");
        let tail = mem[0].entries("k");
        assert!(matches!(tail[2].entry.payload, Payload::EpochStart));
        assert_eq!(tail[2].entry.epoch, 2);
        assert_eq!(pos[0].seq, 4);
        let c = Leader::recover("k", 3, reps).unwrap();
        assert_eq!(turn_tags(c.log()), vec![1, 2, 3]);
    }

    #[test]
    fn lazy_recovery_does_not_commit_an_adopted_minority_entry() {
        let (mem, reps) = cluster(3);
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        mem[1].set_down(true);
        mem[2].set_down(true);
        assert!(a.append(turn(7)).is_err(), "turn 7 only on replica 0");
        mem[1].set_down(false);
        // The lazy owner seals {0, 1} and adopts turn 7, but writes nothing.
        let b = Leader::recover_lazy("k", 2, reps.clone(), Duration::from_secs(5)).unwrap();
        assert_eq!(turn_tags(b.log()), vec![7]);
        assert!(!b.is_settled());
        drop(b);
        // A later owner that never sees replica 0 legitimately loses it.
        mem[0].set_down(true);
        mem[2].set_down(false);
        let c = Leader::recover("k", 3, reps).unwrap();
        assert_eq!(turn_tags(c.log()), Vec::<u8>::new());
    }

    #[test]
    fn confirm_settles_a_lazy_leader_and_detects_fencing() {
        let (_mem, reps) = cluster(3);
        let mut a = Leader::recover_lazy("k", 1, reps.clone(), Duration::from_secs(5)).unwrap();
        a.confirm().unwrap();
        assert!(a.is_settled());
        let mut b = Leader::recover_lazy("k", 2, reps.clone(), Duration::from_secs(5)).unwrap();
        let _c = Leader::recover("k", 3, reps).unwrap();
        assert!(matches!(
            b.confirm(),
            Err(LeaderError::Fenced { promised: 3 })
        ));
        assert!(matches!(b.append(turn(1)), Err(LeaderError::Fenced { .. })));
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

    #[test]
    fn recovery_from_base_plus_tail() {
        let (mem, reps) = cluster_with_compaction(3, 5, 0);
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        let mut expected_entries = vec![Entry {
            seq: 1,
            epoch: 1,
            payload: Payload::EpochStart,
        }];
        for i in 1..=12u32 {
            let p = turn_page((i % 3) + 1, 3, i as u8, Some(i as i64 * 10));
            let pos = a.append(p.clone()).unwrap();
            expected_entries.push(Entry {
                seq: pos.seq,
                epoch: pos.epoch,
                payload: p,
            });
        }
        // Replicas compacted at least once.
        assert!(mem.iter().any(|r| r.stored_base("k").is_some()));

        let mut b = Leader::recover("k", 2, reps).unwrap();
        let (base_pos, base_turns, base_due) = b.base().expect("recovered with base");
        assert!(base_pos.seq >= 5);
        assert_eq!(base_turns, base_pos.seq - 1); // seq 1 was EpochStart
        assert_eq!(base_due, Some((base_pos.seq as i64 - 1) * 10));
        assert_eq!(b.log().first().unwrap().entry.seq, base_pos.seq + 1);
        assert_eq!(b.commit(), 14); // 1 EpochStart + 12 turns + 1 EpochStart

        let img = materialize_leader(&mut b);
        assert!(b.take_base_image().is_none(), "take_base_image is once");
        assert_eq!(img, materialize(&expected_entries).unwrap());
    }

    #[test]
    fn recovery_when_replicas_have_different_bases() {
        // Different compaction thresholds on each replica.
        let mem: Vec<Arc<MemReplica>> = vec![
            Arc::new(MemReplica::with_compaction(3, 0)),
            Arc::new(MemReplica::with_compaction(7, 0)),
            Arc::new(MemReplica::with_compaction(0, 0)),
        ];
        let reps: Vec<Arc<dyn Replica>> = mem
            .iter()
            .map(|m| Arc::clone(m) as Arc<dyn Replica>)
            .collect();
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        let mut expected_entries = vec![Entry {
            seq: 1,
            epoch: 1,
            payload: Payload::EpochStart,
        }];
        for i in 1..=15u32 {
            let p = turn_page((i % 4) + 1, 4, (i * 7) as u8, Some(i as i64));
            let pos = a.append(p.clone()).unwrap();
            expected_entries.push(Entry {
                seq: pos.seq,
                epoch: pos.epoch,
                payload: p,
            });
        }
        // Wait briefly so all 3 replicas receive the last append (quorum is 2).
        // Force replica 2 to catch up if it lagged, or just verify different bases exist.
        mem[0].set_down(true);
        let p = turn_page(1, 4, 0xFE, Some(999));
        let pos = a.append(p.clone()).unwrap();
        expected_entries.push(Entry {
            seq: pos.seq,
            epoch: pos.epoch,
            payload: p,
        });
        mem[0].set_down(false);

        let b0 = mem[0].stored_base("k").map(|b| b.pos.seq);
        let b1 = mem[1].stored_base("k").map(|b| b.pos.seq);
        let b2 = mem[2].stored_base("k").map(|b| b.pos.seq);
        assert!(b0.is_some());
        assert!(b1.is_some());
        assert!(b2.is_none());
        assert_ne!(b0, b1);

        let mut b = Leader::recover("k", 2, reps).unwrap();
        assert_eq!(
            materialize_leader(&mut b),
            materialize(&expected_entries).unwrap()
        );
    }

    #[test]
    fn lagging_replica_catches_up_via_install_and_leader_memory_is_bounded() {
        let (mem, reps) = cluster_with_compaction(3, 4, 0);
        let mut a = Leader::recover("k", 1, reps.clone())
            .unwrap()
            .with_retain_window(8);

        let mut expected_entries = vec![Entry {
            seq: 1,
            epoch: 1,
            payload: Payload::EpochStart,
        }];
        // Partition replica 2 from the very beginning after EpochStart.
        mem[2].set_down(true);
        for i in 1..=30u32 {
            let p = turn_page((i % 4) + 1, 4, i as u8, Some(i as i64 * 5));
            let pos = a.append(p.clone()).unwrap();
            expected_entries.push(Entry {
                seq: pos.seq,
                epoch: pos.epoch,
                payload: p,
            });
            assert!(
                a.log().len() <= 8,
                "leader tail exceeded retain window: {}",
                a.log().len()
            );
        }
        assert!(a.base().unwrap().0.seq >= 23);
        assert!(a.take_base_image().is_none());

        // Bring replica 2 back and take replica 0 down so replica 2 MUST catch
        // up via `install` + tail for quorum to succeed!
        mem[2].set_down(false);
        mem[0].set_down(true);
        let p = turn_page(2, 4, 0xAA, Some(5000));
        let pos = a.append(p.clone()).unwrap();
        expected_entries.push(Entry {
            seq: pos.seq,
            epoch: pos.epoch,
            payload: p,
        });
        assert!(
            mem[2].stored_base("k").is_some(),
            "lagging replica should have installed a base"
        );

        // Recover with replica 2 and replica 1 (replica 0 still down) and verify
        // materialized image matches every turn ever committed.
        let mut b = Leader::recover("k", 2, reps).unwrap();
        assert_eq!(
            materialize_leader(&mut b),
            materialize(&expected_entries).unwrap()
        );
    }

    #[test]
    fn long_run_2000_appends_compacts_repeatedly_and_recovers_exact_image() {
        let (mem, reps) = cluster_with_compaction(3, 17, 0);
        let mut leader = Leader::recover("k", 1, reps.clone())
            .unwrap()
            .with_retain_window(64);
        let mut expected_entries = vec![Entry {
            seq: 1,
            epoch: 1,
            payload: Payload::EpochStart,
        }];
        let mut expected_image = Vec::new();

        for i in 1..=2000u32 {
            let db_pages = if i % 250 == 0 { 3 } else { 6 };
            let pgno = (i % db_pages) + 1;
            let fill = ((i.wrapping_mul(37)) & 0xFF) as u8;
            let due = if i % 11 == 0 {
                None
            } else {
                Some(i as i64 * 100)
            };
            let payload = turn_page(pgno, db_pages, fill, due);
            if let Payload::Turn { delta, .. } = &payload {
                apply_delta(&mut expected_image, delta).unwrap();
            }
            let pos = leader.append(payload.clone()).unwrap();
            expected_entries.push(Entry {
                seq: pos.seq,
                epoch: pos.epoch,
                payload,
            });
            assert!(leader.log().len() <= 64);
        }

        // Verify all replicas compacted (keeping small tails).
        for r in &mem {
            let b = r.stored_base("k").expect("replica compacted");
            assert!(b.pos.seq > 1900, "base seq too low: {}", b.pos.seq);
            assert!(r.entries("k").len() < 64);
        }

        let mut recovered = Leader::recover("k", 2, reps).unwrap();
        let (bpos, bturns, bdue) = recovered.base().expect("recovered from base");
        assert!(bpos.seq > 1900);
        let total_turns_in_tail = recovered
            .log()
            .iter()
            .filter(|s| matches!(s.entry.payload, Payload::Turn { .. }))
            .count() as u64;
        assert_eq!(bturns + total_turns_in_tail, 2000);
        let final_due = crate::replica::last_turn_due_with_base(recovered.log(), bdue);
        assert_eq!(final_due, Some(2000 * 100));

        let recovered_image = materialize_leader(&mut recovered);
        assert_eq!(recovered_image, expected_image);
        assert_eq!(recovered_image, materialize(&expected_entries).unwrap());
    }

    #[test]
    fn no_suitable_base_reports_replica_unavailable_and_quorum_still_succeeds() {
        // Replicas have compaction disabled so no replica has a base, while the
        // leader trims its own tail to a small window.
        let (mem, reps) = cluster_with_compaction(3, 0, 0);
        let mut a = Leader::recover("k", 1, reps.clone())
            .unwrap()
            .with_retain_window(4);
        mem[2].set_down(true);
        for i in 1..=10u8 {
            a.append(turn(i)).unwrap();
        }
        assert!(a.base().is_some(), "leader trimmed tail");
        assert!(mem[0].stored_base("k").is_none());
        assert!(mem[1].stored_base("k").is_none());

        // Bring replica 2 back (empty log, behind leader's base). No other
        // replica has a base, so replica 2 cannot be installed this round,
        // yet quorum across replicas 0 and 1 still succeeds.
        mem[2].set_down(false);
        a.append(turn(11)).unwrap();

        // If replica 0 is also down, neither replica 0 nor replica 2 can
        // complete quorum, so the round fails with NoQuorum (not Corrupt).
        mem[0].set_down(true);
        assert!(matches!(a.append(turn(12)), Err(LeaderError::NoQuorum(_))));
    }

    #[test]
    fn recover_rejects_corrupt_base_digest() {
        struct BadBase {
            inner: MemReplica,
        }
        impl Replica for BadBase {
            fn seal(&self, k: &str, e: Epoch) -> Result<SealReply, ReplicaError> {
                self.inner.seal(k, e)
            }
            fn append(&self, k: &str, r: &AppendRequest) -> Result<AppendReply, ReplicaError> {
                self.inner.append(k, r)
            }
            fn read(&self, k: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
                self.inner.read(k, from, max)
            }
            fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
                self.inner.due(now, limit)
            }
            fn base(&self, k: &str) -> Result<Option<Base>, ReplicaError> {
                Ok(self.inner.base(k)?.map(|mut b| {
                    b.digest.0[0] ^= 0xFF;
                    b
                }))
            }
        }

        let bad = Arc::new(BadBase {
            inner: MemReplica::with_compaction(2, 0),
        });
        let reps: Vec<Arc<dyn Replica>> = vec![bad.clone()];
        let mut a = Leader::recover("k", 1, reps.clone()).unwrap();
        a.append(turn(1)).unwrap();
        a.append(turn(2)).unwrap();
        a.append(turn(3)).unwrap();
        assert!(bad.inner.stored_base("k").is_some());

        let err = Leader::recover("k", 2, reps).unwrap_err();
        assert!(matches!(err, LeaderError::Corrupt(m) if m.contains("digest")));
    }

    #[test]
    fn blackholed_replica_fails_fast_and_keeps_threads_bounded() {
        use std::sync::{Condvar, Mutex};

        struct Gate {
            open: Mutex<bool>,
            cvar: Condvar,
        }
        impl Gate {
            fn new() -> Arc<Self> {
                Arc::new(Self {
                    open: Mutex::new(false),
                    cvar: Condvar::new(),
                })
            }
            fn wait(&self) {
                let mut open = self.open.lock().unwrap();
                while !*open {
                    open = self.cvar.wait(open).unwrap();
                }
            }
            fn release(&self) {
                *self.open.lock().unwrap() = true;
                self.cvar.notify_all();
            }
        }
        struct ReleaseOnDrop(Arc<Gate>);
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                self.0.release();
            }
        }

        struct Blackhole {
            gate: Arc<Gate>,
        }
        impl Replica for Blackhole {
            fn seal(&self, _: &str, _: Epoch) -> Result<SealReply, ReplicaError> {
                self.gate.wait();
                Err(ReplicaError::Unavailable("released".into()))
            }
            fn append(&self, _: &str, _: &AppendRequest) -> Result<AppendReply, ReplicaError> {
                self.gate.wait();
                Err(ReplicaError::Unavailable("released".into()))
            }
            fn read(&self, _: &str, _: Seq, _: usize) -> Result<Vec<Stored>, ReplicaError> {
                self.gate.wait();
                Err(ReplicaError::Unavailable("released".into()))
            }
            fn due(&self, _: i64, _: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
                self.gate.wait();
                Err(ReplicaError::Unavailable("released".into()))
            }
        }

        let gate = Gate::new();
        let _guard = ReleaseOnDrop(Arc::clone(&gate));
        let cap = 8usize;
        let max_threads = 32usize;
        let dispatcher = Arc::new(Dispatcher::with_limits(cap, max_threads));

        let healthy0 = Arc::new(MemReplica::new());
        let healthy1 = Arc::new(MemReplica::new());
        let hung: Arc<dyn Replica> = Arc::new(Blackhole {
            gate: Arc::clone(&gate),
        });
        let reps: Vec<Arc<dyn Replica>> = vec![
            Arc::clone(&healthy0) as Arc<dyn Replica>,
            Arc::clone(&healthy1) as Arc<dyn Replica>,
            Arc::clone(&hung),
        ];

        let mut leader = Leader::recover_with_dispatcher(
            "hot",
            1,
            reps.clone(),
            Duration::from_secs(2),
            Arc::clone(&dispatcher),
        )
        .unwrap();

        let appends = 2_500usize;
        let start = Instant::now();
        for i in 0..appends {
            leader.append(turn((i & 0xFF) as u8)).unwrap();
        }
        let elapsed = start.elapsed();

        // Throughput holds: 2,500 in-memory quorum appends complete quickly
        // without waiting on the blackholed replica.
        assert!(
            elapsed < Duration::from_secs(5),
            "2500 appends took {elapsed:?} with one blackholed replica"
        );
        assert_eq!(leader.commit(), appends as u64 + 1);

        // Worker count stays strictly bounded and threads are reused.
        let stats = dispatcher.stats();
        assert!(
            stats.live_workers <= cap + 6,
            "live_workers={} exceeded expected bound {}",
            stats.live_workers,
            cap + 6
        );
        assert!(
            stats.peak_workers <= max_threads,
            "peak_workers={} exceeded max_threads={max_threads}",
            stats.peak_workers
        );
        assert!(
            stats.total_spawned <= (cap + 6) as u64,
            "expected worker reuse, spawned {} threads for {appends} appends",
            stats.total_spawned
        );

        // The blackholed replica is saturated at its cap and excess calls fail
        // fast with "replica busy".
        assert_eq!(dispatcher.in_flight(&hung), cap);
        assert!(
            stats.rejected_busy >= (appends - cap) as u64,
            "expected at least {} fast busy rejections, got {}",
            appends - cap,
            stats.rejected_busy
        );
        let (tx, rx) = mpsc::channel();
        let fast_start = Instant::now();
        dispatcher.submit(&hung, 0, &tx, |r| r.seal("hot", 2));
        let (_, res) = rx.recv_timeout(Duration::from_millis(100)).unwrap();
        assert_eq!(res, Err(ReplicaError::Unavailable("replica busy".into())));
        assert!(fast_start.elapsed() < Duration::from_millis(50));

        // Healthy replicas are unaffected by the saturated hung replica.
        assert!(!committed_empty_with_dispatcher(
            "hot",
            &reps,
            Duration::from_millis(200),
            &dispatcher
        )
        .unwrap());

        // Release blocked threads and verify in-flight count drains cleanly.
        gate.release();
        let deadline = Instant::now() + Duration::from_secs(2);
        while dispatcher.in_flight(&hung) > 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(dispatcher.in_flight(&hung), 0);
    }

    #[test]
    fn many_leaders_sharing_blackholed_replica_stay_within_cap() {
        use std::sync::{Condvar, Mutex};

        struct Gate {
            open: Mutex<bool>,
            cvar: Condvar,
        }
        impl Gate {
            fn new() -> Arc<Self> {
                Arc::new(Self {
                    open: Mutex::new(false),
                    cvar: Condvar::new(),
                })
            }
            fn wait(&self) {
                let mut open = self.open.lock().unwrap();
                while !*open {
                    open = self.cvar.wait(open).unwrap();
                }
            }
            fn release(&self) {
                *self.open.lock().unwrap() = true;
                self.cvar.notify_all();
            }
        }
        struct ReleaseOnDrop(Arc<Gate>);
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                self.0.release();
            }
        }
        struct Blackhole(Arc<Gate>);
        impl Replica for Blackhole {
            fn seal(&self, _: &str, _: Epoch) -> Result<SealReply, ReplicaError> {
                self.0.wait();
                Err(ReplicaError::Unavailable("released".into()))
            }
            fn append(&self, _: &str, _: &AppendRequest) -> Result<AppendReply, ReplicaError> {
                self.0.wait();
                Err(ReplicaError::Unavailable("released".into()))
            }
            fn read(&self, _: &str, _: Seq, _: usize) -> Result<Vec<Stored>, ReplicaError> {
                self.0.wait();
                Err(ReplicaError::Unavailable("released".into()))
            }
            fn due(&self, _: i64, _: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
                self.0.wait();
                Err(ReplicaError::Unavailable("released".into()))
            }
        }

        let gate = Gate::new();
        let _guard = ReleaseOnDrop(Arc::clone(&gate));
        let cap = 8usize;
        let max_threads = 32usize;
        let dispatcher = Arc::new(Dispatcher::with_limits(cap, max_threads));
        let hung: Arc<dyn Replica> = Arc::new(Blackhole(Arc::clone(&gate)));
        let reps: Vec<Arc<dyn Replica>> = vec![
            Arc::new(MemReplica::new()),
            Arc::new(MemReplica::new()),
            Arc::clone(&hung),
        ];

        let mut leaders = Vec::new();
        for k in 0..20 {
            leaders.push(
                Leader::recover_with_dispatcher(
                    &format!("key-{k}"),
                    1,
                    reps.clone(),
                    Duration::from_secs(2),
                    Arc::clone(&dispatcher),
                )
                .unwrap(),
            );
        }
        for round in 0..100u8 {
            for leader in &mut leaders {
                leader.append(turn(round)).unwrap();
            }
        }

        let stats = dispatcher.stats();
        assert_eq!(dispatcher.in_flight(&hung), cap);
        assert!(stats.live_workers <= cap + 8);
        assert!(stats.peak_workers <= max_threads);
        assert!(stats.rejected_busy >= (20 * 100 - cap) as u64);

        gate.release();
        let deadline = Instant::now() + Duration::from_secs(2);
        while dispatcher.in_flight(&hung) > 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(dispatcher.in_flight(&hung), 0);
    }
}
