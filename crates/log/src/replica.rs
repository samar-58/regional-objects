//! Replica-side rules. `plan_seal`, `plan_append`, and `plan_install` are pure:
//! a durable store loads `KeyMeta` for the key, applies the returned plan
//! atomically and durably, and only then sends the reply. `MemReplica` applies
//! the same plans in memory for tests and simulation.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use crate::entry::{chain, Base, Entry, Epoch, Hash, LogPos, Payload, Seq, Stored};
use crate::pages::fold_base;

/// Default number of compactable tail entries that triggers replica compaction.
pub const DEFAULT_COMPACT_ENTRIES: u64 = 256;
/// Default delta byte volume of compactable tail entries that triggers replica compaction (4 MiB).
pub const DEFAULT_COMPACT_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppendRequest {
    /// Epoch of the sending owner. Fences every older owner on this replica.
    pub leader_epoch: Epoch,
    /// Seq of the entry preceding `entries` (0 for the empty log).
    pub prev_seq: Seq,
    /// Chain hash at `prev_seq` (`Hash::GENESIS` when `prev_seq` is 0).
    pub prev_hash: Hash,
    /// Contiguous entries starting at `prev_seq + 1`. May be empty.
    pub entries: Vec<Entry>,
    /// Highest seq the leader knows is committed (0 if unknown).
    pub commit: Seq,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppendReply {
    /// The replica's log now matches the sender's through `matched`
    /// (`prev_seq + entries.len()`), durably.
    Ok { matched: Seq },
    /// A newer owner has sealed this replica. The sender must stop.
    Fenced { promised: Epoch },
    /// No entry with `prev_hash` at `prev_seq`. `last` is the replica's last
    /// entry (or base position if the tail is empty) so the sender can choose
    /// an earlier starting point.
    Mismatch { last: Option<LogPos> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SealReply {
    /// The replica promised to reject every epoch below `promised` and
    /// reports its last entry (or base) and optional base position.
    Sealed {
        promised: Epoch,
        last: Option<LogPos>,
        base: Option<LogPos>,
    },
    Fenced {
        promised: Epoch,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallRequest {
    /// Epoch of the sending owner. Fences every older owner on this replica.
    pub leader_epoch: Epoch,
    /// Verified base snapshot to install.
    pub base: Base,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstallReply {
    /// The replica's log now includes at least through `matched` (`base.pos.seq`), durably.
    Ok { matched: Seq },
    /// A newer owner has sealed this replica. The sender must stop.
    Fenced { promised: Epoch },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplicaError {
    /// The request is malformed. Retrying it unchanged fails again.
    Invalid(String),
    /// The replica could not be reached or failed before replying. The
    /// request may or may not have been applied.
    Unavailable(String),
}

impl fmt::Display for ReplicaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReplicaError::Invalid(m) => write!(f, "invalid: {m}"),
            ReplicaError::Unavailable(m) => write!(f, "unavailable: {m}"),
        }
    }
}

impl std::error::Error for ReplicaError {}

/// Network-facing replica contract. Every successful reply describes state
/// already made durable. Implementations serialize requests per key.
pub trait Replica: Send + Sync {
    fn seal(&self, key: &str, epoch: Epoch) -> Result<SealReply, ReplicaError>;
    fn append(&self, key: &str, req: &AppendRequest) -> Result<AppendReply, ReplicaError>;
    /// Up to `max` contiguous stored entries starting at `from` (>= 1). An
    /// empty result means the replica has no entry at `from`. Returns
    /// `Invalid("compacted")` if `from` is at or below the replica's base seq.
    fn read(&self, key: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError>;
    /// Keys whose last stored turn set a due time `<= now`, ordered by
    /// `(due, key)`. A hint only: the entry may be uncommitted or superseded.
    fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError>;
    /// Install a compacted base snapshot (Raft InstallSnapshot).
    fn install(&self, _key: &str, _req: &InstallRequest) -> Result<InstallReply, ReplicaError> {
        Err(ReplicaError::Invalid("install unsupported".into()))
    }
    /// Fetch the replica's compacted base snapshot for `key`, if any.
    fn base(&self, _key: &str) -> Result<Option<Base>, ReplicaError> {
        Ok(None)
    }
    /// For each key, in order, the replica's last stored entry (or base
    /// position) and the due time of its last stored turn (`None` for a key
    /// with neither base nor entries). An owner-less reader uses the freshest
    /// position across a majority to resolve one hint per key. The default
    /// reads whole logs; durable replicas should override it.
    fn hints(&self, keys: &[String]) -> Result<Vec<Option<KeyHint>>, ReplicaError> {
        keys.iter()
            .map(|key| {
                let base = self.base(key)?;
                let from = base.as_ref().map_or(1, |b| b.pos.seq + 1);
                let entries = self.read(key, from, usize::MAX)?;
                let last = entries
                    .last()
                    .map(Stored::pos)
                    .or_else(|| base.as_ref().map(|b| b.pos));
                let Some(last) = last else {
                    return Ok(None);
                };
                let due = last_turn_due_with_base(&entries, base.as_ref().and_then(|b| b.due));
                Ok(Some(KeyHint { last, due }))
            })
            .collect()
    }
}

/// A replica's latest view of one key. See [`Replica::hints`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyHint {
    pub last: LogPos,
    pub due: Option<i64>,
}

/// Due time set by the last turn entry, if any. `EpochStart` entries do not
/// change the object, so they keep the previous turn's due time.
pub fn last_turn_due(entries: &[Stored]) -> Option<i64> {
    last_turn_due_with_base(entries, None)
}

/// Due time of the last turn in `entries`, falling back to `base_due` when
/// `entries` contains no turn entries.
pub fn last_turn_due_with_base(entries: &[Stored], base_due: Option<i64>) -> Option<i64> {
    match entries.iter().rev().find_map(|s| s.entry.payload.due_opt()) {
        Some(due) => due,
        None => base_due,
    }
}

/// Page delta content bytes carried by one stored entry (`0` for `EpochStart`).
pub fn stored_delta_bytes(stored: &Stored) -> usize {
    stored
        .entry
        .payload
        .delta()
        .map_or(0, |d| d.content_bytes())
}

/// What a replica must know about one key to plan a request: its promise,
/// optional compacted base position, and the position of every tail entry
/// (`tail[i]` has seq `base_seq + 1 + i`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyMeta {
    pub promised: Epoch,
    pub base: Option<LogPos>,
    pub tail: Vec<LogPos>,
}

impl KeyMeta {
    pub fn base_seq(&self) -> Seq {
        self.base.map_or(0, |b| b.seq)
    }

    pub fn last(&self) -> Option<LogPos> {
        self.tail.last().copied().or(self.base)
    }

    pub fn at(&self, seq: Seq) -> Option<&LogPos> {
        if seq == 0 {
            return None;
        }
        if let Some(b) = &self.base {
            if seq < b.seq {
                return None;
            }
            if seq == b.seq {
                return Some(b);
            }
            return usize::try_from(seq - b.seq - 1)
                .ok()
                .and_then(|i| self.tail.get(i));
        }
        usize::try_from(seq - 1).ok().and_then(|i| self.tail.get(i))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealPlan {
    /// New promise to persist before replying, if it changed.
    pub promised: Option<Epoch>,
    pub reply: SealReply,
}

pub fn plan_seal(meta: &KeyMeta, epoch: Epoch) -> Result<SealPlan, ReplicaError> {
    if epoch == 0 {
        return Err(ReplicaError::Invalid("epoch starts at 1".into()));
    }
    if epoch < meta.promised {
        return Ok(SealPlan {
            promised: None,
            reply: SealReply::Fenced {
                promised: meta.promised,
            },
        });
    }
    Ok(SealPlan {
        promised: (epoch > meta.promised).then_some(epoch),
        reply: SealReply::Sealed {
            promised: epoch,
            last: meta.last(),
            base: meta.base,
        },
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppendPlan {
    /// New promise to persist, if it changed. Persisted even on `Mismatch`.
    pub promised: Option<Epoch>,
    /// Delete every stored entry with seq >= this before appending.
    pub truncate_from: Option<Seq>,
    /// Entries to store, contiguous, with replica-computed chain hashes.
    pub append: Vec<Stored>,
    /// Highest seq this replica may fold into its base (`min(req.commit, matched)`
    /// when `> base_seq` on `Ok`, otherwise `0`).
    pub compactable: Seq,
    pub reply: AppendReply,
}

/// Raft AppendEntries over a hash chain, with an optional compacted base.
///
/// * An epoch below the promise is fenced and changes nothing.
/// * If `prev_seq < base.seq`: the request overlaps the compacted prefix.
///   Every entry `<= base.seq` is committed and any non-fenced leader holds
///   the same committed entries, so entries `<= base.seq` are skipped and the
///   remaining entries are chained from `base.pos`.
/// * If `prev_seq == base.seq`: `prev_hash` must equal `base.pos.hash`,
///   otherwise `Mismatch`.
/// * If `prev_seq > base.seq`: the predecessor in the tail must match by seq
///   and chain hash, otherwise `Mismatch`.
/// * Entries already present with the same chain hash are skipped. The first
///   conflicting entry truncates the stored tail from its seq. Entries beyond
///   the request are kept when everything in the request matched, so a
///   delayed or duplicated request never removes newer entries.
/// * Hashes are recomputed here. The sender's view is never trusted.
pub fn plan_append(meta: &KeyMeta, req: &AppendRequest) -> Result<AppendPlan, ReplicaError> {
    let invalid = |m: String| Err(ReplicaError::Invalid(m));
    if req.leader_epoch == 0 {
        return invalid("epoch starts at 1".into());
    }
    if req.leader_epoch < meta.promised {
        return Ok(AppendPlan {
            promised: None,
            truncate_from: None,
            append: Vec::new(),
            compactable: 0,
            reply: AppendReply::Fenced {
                promised: meta.promised,
            },
        });
    }
    if req.prev_seq == 0 && req.prev_hash != Hash::GENESIS {
        return invalid("prev_seq 0 requires the genesis hash".into());
    }
    let mut prev_epoch = 0;
    for (i, e) in req.entries.iter().enumerate() {
        let expected = req.prev_seq.checked_add(1 + i as u64);
        if Some(e.seq) != expected {
            return invalid(format!("entry {i} has seq {}, not contiguous", e.seq));
        }
        if let Payload::TurnBatch { turns, .. } = &e.payload {
            if *turns < 2 {
                return invalid(format!(
                    "entry seq {} has turn batch count {turns} < 2",
                    e.seq
                ));
            }
        }
        if let Some(delta) = e.payload.delta() {
            delta
                .validate()
                .map_err(|err| ReplicaError::Invalid(format!("entry seq {}: {err}", e.seq)))?;
        }
        if e.epoch == 0 || e.epoch > req.leader_epoch {
            return invalid(format!(
                "entry seq {} has epoch {} above sender",
                e.seq, e.epoch
            ));
        }
        if e.epoch < prev_epoch {
            return invalid(format!("entry seq {} lowers the epoch", e.seq));
        }
        prev_epoch = e.epoch;
    }
    let promised = (req.leader_epoch > meta.promised).then_some(req.leader_epoch);
    let base_seq = meta.base_seq();

    let (hash_at_prev, epoch_at_prev, remaining): (Hash, Epoch, &[Entry]) =
        if let Some(base) = meta.base.filter(|b| req.prev_seq < b.seq) {
            let skip = usize::try_from(base.seq - req.prev_seq).unwrap_or(usize::MAX);
            let rest = if skip >= req.entries.len() {
                &[]
            } else {
                &req.entries[skip..]
            };
            (base.hash, base.epoch, rest)
        } else {
            let prev = match req.prev_seq {
                0 => Some((Hash::GENESIS, 0)),
                s => meta.at(s).map(|p| (p.hash, p.epoch)),
            };
            let Some((h, ep)) = prev.filter(|(h, _)| *h == req.prev_hash) else {
                return Ok(AppendPlan {
                    promised,
                    truncate_from: None,
                    append: Vec::new(),
                    compactable: 0,
                    reply: AppendReply::Mismatch { last: meta.last() },
                });
            };
            (h, ep, &req.entries)
        };

    if remaining.first().is_some_and(|e| e.epoch < epoch_at_prev) {
        return invalid("first entry lowers the epoch of its predecessor".into());
    }
    let mut hash = hash_at_prev;
    let mut truncate_from = None;
    let mut append = Vec::new();
    for e in remaining {
        let h = chain(&hash, e);
        hash = h;
        if append.is_empty() {
            match meta.at(e.seq) {
                Some(p) if p.hash == h => continue,
                Some(_) => truncate_from = Some(e.seq),
                None => {}
            }
        }
        append.push(Stored {
            entry: e.clone(),
            hash: h,
        });
    }
    let matched = req.prev_seq + req.entries.len() as u64;
    let raw_compact = req.commit.min(matched);
    let compactable = if raw_compact > base_seq {
        raw_compact
    } else {
        0
    };
    Ok(AppendPlan {
        promised,
        truncate_from,
        append,
        compactable,
        reply: AppendReply::Ok { matched },
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstallAction {
    /// Leave the existing base and tail untouched (only persist `promised` if set).
    Noop,
    /// Store `req.base` and drop tail entries with `seq <= req.base.pos.seq`,
    /// keeping every tail entry with `seq > req.base.pos.seq`.
    AdvanceBase,
    /// Store `req.base` and remove all tail entries.
    ReplaceAll,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallPlan {
    /// New promise to persist before replying, if it changed.
    pub promised: Option<Epoch>,
    pub action: InstallAction,
    pub reply: InstallReply,
}

/// Raft InstallSnapshot over a hash-chained log.
///
/// * An epoch below the promise is fenced and changes nothing.
/// * The base's digest and bounds are verified (`Invalid` on mismatch).
/// * If the replica already has an entry or base at `base.pos.seq` with the
///   same hash, fold its log up to that point, keeping later tail entries.
/// * Otherwise, if the replica's base is already at or beyond `base.pos.seq`,
///   change nothing.
/// * Otherwise, replace the whole log with the base.
pub fn plan_install(meta: &KeyMeta, req: &InstallRequest) -> Result<InstallPlan, ReplicaError> {
    if req.leader_epoch == 0 {
        return Err(ReplicaError::Invalid("epoch starts at 1".into()));
    }
    if req.leader_epoch < meta.promised {
        return Ok(InstallPlan {
            promised: None,
            action: InstallAction::Noop,
            reply: InstallReply::Fenced {
                promised: meta.promised,
            },
        });
    }
    req.base
        .verify()
        .map_err(|e| ReplicaError::Invalid(e.to_string()))?;
    if req.base.pos.epoch > req.leader_epoch {
        return Err(ReplicaError::Invalid(format!(
            "base epoch {} exceeds sender epoch {}",
            req.base.pos.epoch, req.leader_epoch
        )));
    }
    let promised = (req.leader_epoch > meta.promised).then_some(req.leader_epoch);
    let base_seq = meta.base_seq();
    let target = req.base.pos;

    let action = if let Some(existing) = meta.at(target.seq).filter(|p| p.hash == target.hash) {
        if existing.epoch != target.epoch {
            return Err(ReplicaError::Invalid(format!(
                "base epoch {} disagrees with stored epoch {} at seq {}",
                target.epoch, existing.epoch, target.seq
            )));
        }
        if target.seq == base_seq {
            InstallAction::Noop
        } else {
            InstallAction::AdvanceBase
        }
    } else if base_seq >= target.seq {
        InstallAction::Noop
    } else {
        InstallAction::ReplaceAll
    };

    Ok(InstallPlan {
        promised,
        action,
        reply: InstallReply::Ok {
            matched: target.seq,
        },
    })
}

#[derive(Default)]
struct MemKey {
    promised: Epoch,
    base: Option<Base>,
    entries: Vec<Stored>,
}

impl MemKey {
    fn base_seq(&self) -> Seq {
        self.base.as_ref().map_or(0, |b| b.pos.seq)
    }

    fn meta(&self) -> KeyMeta {
        KeyMeta {
            promised: self.promised,
            base: self.base.as_ref().map(|b| b.pos),
            tail: self.entries.iter().map(Stored::pos).collect(),
        }
    }

    fn last(&self) -> Option<LogPos> {
        self.entries
            .last()
            .map(Stored::pos)
            .or_else(|| self.base.as_ref().map(|b| b.pos))
    }

    fn due(&self) -> Option<i64> {
        last_turn_due_with_base(&self.entries, self.base.as_ref().and_then(|b| b.due))
    }
}

/// In-memory replica for tests. `set_down(true)` makes every call fail with
/// `Unavailable` before touching state.
pub struct MemReplica {
    keys: Mutex<HashMap<String, MemKey>>,
    down: AtomicBool,
    compact_entries: u64,
    compact_bytes: usize,
}

impl Default for MemReplica {
    fn default() -> Self {
        Self::new()
    }
}

impl MemReplica {
    pub fn new() -> Self {
        Self::with_compaction(DEFAULT_COMPACT_ENTRIES, DEFAULT_COMPACT_BYTES)
    }

    /// Create an in-memory replica with custom compaction thresholds. Passing
    /// `0` for either threshold disables compaction on that axis.
    pub fn with_compaction(compact_entries: u64, compact_bytes: usize) -> Self {
        Self {
            keys: Mutex::new(HashMap::new()),
            down: AtomicBool::new(false),
            compact_entries,
            compact_bytes,
        }
    }

    pub fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    /// Stored tail entries for `key`, for assertions.
    pub fn entries(&self, key: &str) -> Vec<Stored> {
        let keys = self.keys.lock().unwrap();
        keys.get(key).map(|k| k.entries.clone()).unwrap_or_default()
    }

    /// Stored base for `key`, for assertions (ignores `down`).
    pub fn stored_base(&self, key: &str) -> Option<Base> {
        let keys = self.keys.lock().unwrap();
        keys.get(key).and_then(|k| k.base.clone())
    }

    /// Atomically snapshot `(base, tail)` for `key`, for assertions.
    pub fn snapshot(&self, key: &str) -> (Option<Base>, Vec<Stored>) {
        let keys = self.keys.lock().unwrap();
        keys.get(key)
            .map(|k| (k.base.clone(), k.entries.clone()))
            .unwrap_or_default()
    }

    pub fn promised(&self, key: &str) -> Epoch {
        let keys = self.keys.lock().unwrap();
        keys.get(key).map_or(0, |k| k.promised)
    }

    fn check_up(&self) -> Result<(), ReplicaError> {
        if self.down.load(Ordering::SeqCst) {
            Err(ReplicaError::Unavailable("replica down".into()))
        } else {
            Ok(())
        }
    }
}

impl Replica for MemReplica {
    fn seal(&self, key: &str, epoch: Epoch) -> Result<SealReply, ReplicaError> {
        self.check_up()?;
        let mut keys = self.keys.lock().unwrap();
        let k = keys.entry(key.to_string()).or_default();
        let plan = plan_seal(&k.meta(), epoch)?;
        if let Some(p) = plan.promised {
            k.promised = p;
        }
        Ok(plan.reply)
    }

    fn append(&self, key: &str, req: &AppendRequest) -> Result<AppendReply, ReplicaError> {
        self.check_up()?;
        let mut keys = self.keys.lock().unwrap();
        let k = keys.entry(key.to_string()).or_default();
        let plan = plan_append(&k.meta(), req)?;
        if let Some(p) = plan.promised {
            k.promised = p;
        }
        if let Some(from) = plan.truncate_from {
            let base_seq = k.base_seq();
            k.entries.truncate((from - base_seq - 1) as usize);
        }
        k.entries.extend(plan.append);

        let base_seq = k.base_seq();
        if plan.compactable > base_seq {
            let compact_count = ((plan.compactable - base_seq) as usize).min(k.entries.len());
            let delta_bytes: usize = k.entries[..compact_count]
                .iter()
                .map(stored_delta_bytes)
                .sum();
            let hit_entries =
                self.compact_entries > 0 && (compact_count as u64) >= self.compact_entries;
            let hit_bytes = self.compact_bytes > 0 && delta_bytes >= self.compact_bytes;
            if (hit_entries || hit_bytes) && compact_count > 0 {
                if let Ok(new_base) = fold_base(k.base.as_ref(), &k.entries[..compact_count]) {
                    k.base = Some(new_base);
                    k.entries.drain(..compact_count);
                }
            }
        }
        Ok(plan.reply)
    }

    fn read(&self, key: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
        self.check_up()?;
        if from == 0 {
            return Err(ReplicaError::Invalid("read starts at seq 1".into()));
        }
        let keys = self.keys.lock().unwrap();
        let Some(k) = keys.get(key) else {
            return Ok(Vec::new());
        };
        let base_seq = k.base_seq();
        if from <= base_seq {
            return Err(ReplicaError::Invalid("compacted".into()));
        }
        let skip = usize::try_from(from - base_seq - 1).unwrap_or(usize::MAX);
        Ok(k.entries.iter().skip(skip).take(max).cloned().collect())
    }

    fn install(&self, key: &str, req: &InstallRequest) -> Result<InstallReply, ReplicaError> {
        self.check_up()?;
        let mut keys = self.keys.lock().unwrap();
        let k = keys.entry(key.to_string()).or_default();
        let plan = plan_install(&k.meta(), req)?;
        if let Some(p) = plan.promised {
            k.promised = p;
        }
        match plan.action {
            InstallAction::Noop => {}
            InstallAction::AdvanceBase => {
                let drop_count = (req.base.pos.seq - k.base_seq()) as usize;
                k.entries.drain(..drop_count);
                k.base = Some(req.base.clone());
            }
            InstallAction::ReplaceAll => {
                k.entries.clear();
                k.base = Some(req.base.clone());
            }
        }
        Ok(plan.reply)
    }

    fn base(&self, key: &str) -> Result<Option<Base>, ReplicaError> {
        self.check_up()?;
        let keys = self.keys.lock().unwrap();
        Ok(keys.get(key).and_then(|k| k.base.clone()))
    }

    fn hints(&self, keys: &[String]) -> Result<Vec<Option<KeyHint>>, ReplicaError> {
        self.check_up()?;
        let map = self.keys.lock().unwrap();
        Ok(keys
            .iter()
            .map(|key| {
                let k = map.get(key)?;
                Some(KeyHint {
                    last: k.last()?,
                    due: k.due(),
                })
            })
            .collect())
    }

    fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
        self.check_up()?;
        let keys = self.keys.lock().unwrap();
        let mut due: Vec<(i64, String)> = keys
            .iter()
            .filter_map(|(key, k)| k.due().filter(|d| *d <= now).map(|d| (d, key.clone())))
            .collect();
        due.sort();
        Ok(due.into_iter().take(limit).map(|(d, k)| (k, d)).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entry::PageDelta;
    use crate::pages::materialize;

    fn start(seq: Seq, epoch: Epoch) -> Entry {
        Entry {
            seq,
            epoch,
            payload: Payload::EpochStart,
        }
    }

    fn turn(seq: Seq, epoch: Epoch, due: Option<i64>, pgno: u32, db_pages: u32, fill: u8) -> Entry {
        Entry {
            seq,
            epoch,
            payload: Payload::Turn {
                due,
                delta: PageDelta {
                    page_size: 512,
                    db_pages,
                    pages: vec![(pgno, vec![fill; 512])],
                },
            },
        }
    }

    fn req(leader: Epoch, prev: Option<&Stored>, entries: Vec<Entry>) -> AppendRequest {
        req_commit(leader, prev, entries, 0)
    }

    fn req_commit(
        leader: Epoch,
        prev: Option<&Stored>,
        entries: Vec<Entry>,
        commit: Seq,
    ) -> AppendRequest {
        AppendRequest {
            leader_epoch: leader,
            prev_seq: prev.map_or(0, |s| s.entry.seq),
            prev_hash: prev.map_or(Hash::GENESIS, |s| s.hash),
            entries,
            commit,
        }
    }

    fn build_chain(entries: &[Entry]) -> Vec<Stored> {
        let mut out = Vec::with_capacity(entries.len());
        let mut prev = Hash::GENESIS;
        for e in entries {
            let h = chain(&prev, e);
            prev = h;
            out.push(Stored {
                entry: e.clone(),
                hash: h,
            });
        }
        out
    }

    #[test]
    fn fenced_epoch_changes_nothing() {
        let r = MemReplica::new();
        assert!(matches!(r.seal("k", 5).unwrap(), SealReply::Sealed { .. }));
        assert_eq!(
            r.append("k", &req(4, None, vec![start(1, 4)])).unwrap(),
            AppendReply::Fenced { promised: 5 }
        );
        assert!(r.entries("k").is_empty());
        assert_eq!(r.seal("k", 4).unwrap(), SealReply::Fenced { promised: 5 });
    }

    #[test]
    fn duplicate_or_stale_request_never_truncates() {
        let r = MemReplica::new();
        let first = req(1, None, vec![start(1, 1)]);
        assert_eq!(
            r.append("k", &first).unwrap(),
            AppendReply::Ok { matched: 1 }
        );
        let one = r.entries("k")[0].clone();
        assert_eq!(
            r.append("k", &req(1, Some(&one), vec![start(2, 1)]))
                .unwrap(),
            AppendReply::Ok { matched: 2 }
        );
        // The first request arrives again after the second.
        assert_eq!(
            r.append("k", &first).unwrap(),
            AppendReply::Ok { matched: 1 }
        );
        assert_eq!(r.entries("k").len(), 2);
    }

    #[test]
    fn conflicting_suffix_is_replaced() {
        let r = MemReplica::new();
        r.append("k", &req(1, None, vec![start(1, 1), start(2, 1)]))
            .unwrap();
        let one = r.entries("k")[0].clone();
        assert_eq!(
            r.append("k", &req(2, Some(&one), vec![start(2, 2)]))
                .unwrap(),
            AppendReply::Ok { matched: 2 }
        );
        let entries = r.entries("k");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].entry.epoch, 2);
        assert_eq!(r.promised("k"), 2);
    }

    #[test]
    fn gap_reports_mismatch_and_keeps_promise() {
        let r = MemReplica::new();
        let ghost = Stored {
            entry: start(3, 1),
            hash: Hash([9; 32]),
        };
        let reply = r
            .append("k", &req(3, Some(&ghost), vec![start(4, 3)]))
            .unwrap();
        assert_eq!(reply, AppendReply::Mismatch { last: None });
        assert_eq!(r.promised("k"), 3);
    }

    #[test]
    fn rejects_malformed_requests() {
        let r = MemReplica::new();
        assert!(matches!(
            r.append("k", &req(1, None, vec![start(2, 1)])),
            Err(ReplicaError::Invalid(_))
        ));
        assert!(matches!(
            r.append("k", &req(1, None, vec![start(1, 2)])),
            Err(ReplicaError::Invalid(_))
        ));
        assert!(matches!(
            r.append("k", &req(2, None, vec![start(1, 2), start(2, 1)])),
            Err(ReplicaError::Invalid(_))
        ));
        let overflow = AppendRequest {
            leader_epoch: 1,
            prev_seq: u64::MAX,
            prev_hash: Hash([1; 32]),
            entries: vec![start(1, 1)],
            commit: 0,
        };
        assert!(matches!(
            r.append("k", &overflow),
            Err(ReplicaError::Invalid(_))
        ));
        let bad_delta = Entry {
            seq: 1,
            epoch: 1,
            payload: Payload::Turn {
                due: None,
                delta: PageDelta {
                    page_size: 512,
                    db_pages: 1,
                    pages: vec![(2, vec![0; 512])],
                },
            },
        };
        assert!(matches!(
            r.append("k", &req(1, None, vec![bad_delta])),
            Err(ReplicaError::Invalid(_))
        ));
    }

    #[test]
    fn plan_append_with_base_branches() {
        let entries = vec![
            start(1, 1),
            turn(2, 1, Some(10), 1, 1, 1),
            turn(3, 1, Some(20), 1, 2, 2),
            turn(4, 2, Some(30), 2, 2, 3),
            turn(5, 2, Some(40), 1, 2, 4),
        ];
        let chain_all = build_chain(&entries);
        // Compacted base at seq 3, tail has seq 4.
        let meta = KeyMeta {
            promised: 2,
            base: Some(chain_all[2].pos()),
            tail: vec![chain_all[3].pos()],
        };

        // 1. prev_seq < base.seq, all entries <= base.seq (delayed/overlapping request).
        let plan = plan_append(
            &meta,
            &AppendRequest {
                leader_epoch: 2,
                prev_seq: 1,
                prev_hash: chain_all[0].hash,
                entries: vec![entries[1].clone(), entries[2].clone()],
                commit: 5,
            },
        )
        .unwrap();
        assert_eq!(plan.reply, AppendReply::Ok { matched: 3 });
        assert!(plan.append.is_empty());
        assert_eq!(plan.truncate_from, None);
        assert_eq!(plan.compactable, 0);

        // 2. prev_seq < base.seq, entries span past base.seq, seq 4 matches, seq 5 appended.
        let plan = plan_append(
            &meta,
            &AppendRequest {
                leader_epoch: 2,
                prev_seq: 1,
                prev_hash: chain_all[0].hash,
                entries: entries[1..5].to_vec(),
                commit: 5,
            },
        )
        .unwrap();
        assert_eq!(plan.reply, AppendReply::Ok { matched: 5 });
        assert_eq!(plan.truncate_from, None);
        assert_eq!(plan.append, vec![chain_all[4].clone()]);
        assert_eq!(plan.compactable, 5);

        // 3. prev_seq < base.seq, entries span past base.seq and conflict at seq 4.
        let conflict_4 = turn(4, 3, Some(99), 2, 2, 9);
        let plan = plan_append(
            &meta,
            &AppendRequest {
                leader_epoch: 3,
                prev_seq: 2,
                prev_hash: chain_all[1].hash,
                entries: vec![entries[2].clone(), conflict_4.clone()],
                commit: 3,
            },
        )
        .unwrap();
        assert_eq!(plan.promised, Some(3));
        assert_eq!(plan.reply, AppendReply::Ok { matched: 4 });
        assert_eq!(plan.truncate_from, Some(4));
        assert_eq!(plan.append.len(), 1);
        assert_eq!(plan.append[0].entry, conflict_4);
        assert_eq!(plan.append[0].hash, chain(&chain_all[2].hash, &conflict_4));
        assert_eq!(plan.compactable, 0);

        // 4. prev_seq < base.seq, first entry after base lowers epoch -> Invalid.
        let meta_ep2 = KeyMeta {
            promised: 2,
            base: Some(chain_all[3].pos()), // seq 4, epoch 2
            tail: Vec::new(),
        };
        assert!(matches!(
            plan_append(
                &meta_ep2,
                &AppendRequest {
                    leader_epoch: 2,
                    prev_seq: 2,
                    prev_hash: chain_all[1].hash,
                    entries: vec![start(3, 1), start(4, 1), start(5, 1)],
                    commit: 0,
                }
            ),
            Err(ReplicaError::Invalid(_))
        ));

        // 5. prev_seq == base.seq with matching hash.
        let plan = plan_append(
            &meta,
            &AppendRequest {
                leader_epoch: 2,
                prev_seq: 3,
                prev_hash: chain_all[2].hash,
                entries: vec![entries[3].clone(), entries[4].clone()],
                commit: 4,
            },
        )
        .unwrap();
        assert_eq!(plan.reply, AppendReply::Ok { matched: 5 });
        assert_eq!(plan.truncate_from, None);
        assert_eq!(plan.append, vec![chain_all[4].clone()]);
        assert_eq!(plan.compactable, 4);

        // 6. prev_seq == base.seq with mismatched hash -> Mismatch, compactable = 0.
        let plan = plan_append(
            &meta,
            &AppendRequest {
                leader_epoch: 3,
                prev_seq: 3,
                prev_hash: Hash([0xFF; 32]),
                entries: vec![entries[3].clone()],
                commit: 5,
            },
        )
        .unwrap();
        assert_eq!(plan.promised, Some(3));
        assert_eq!(
            plan.reply,
            AppendReply::Mismatch {
                last: Some(chain_all[3].pos())
            }
        );
        assert_eq!(plan.compactable, 0);

        // 7. prev_seq > base.seq matching tail entry, commit > matched caps compactable at matched.
        let plan = plan_append(
            &meta,
            &AppendRequest {
                leader_epoch: 2,
                prev_seq: 4,
                prev_hash: chain_all[3].hash,
                entries: vec![entries[4].clone()],
                commit: 100,
            },
        )
        .unwrap();
        assert_eq!(plan.reply, AppendReply::Ok { matched: 5 });
        assert_eq!(plan.append, vec![chain_all[4].clone()]);
        assert_eq!(plan.compactable, 5);

        // 8. prev_seq > base.seq beyond tail -> Mismatch.
        let plan = plan_append(
            &meta,
            &AppendRequest {
                leader_epoch: 2,
                prev_seq: 5,
                prev_hash: chain_all[4].hash,
                entries: Vec::new(),
                commit: 5,
            },
        )
        .unwrap();
        assert_eq!(
            plan.reply,
            AppendReply::Mismatch {
                last: Some(chain_all[3].pos())
            }
        );
        assert_eq!(plan.compactable, 0);
    }

    #[test]
    fn plan_install_all_cases() {
        let entries = vec![
            start(1, 1),
            turn(2, 1, Some(10), 1, 1, 1),
            turn(3, 1, Some(20), 1, 2, 2),
            turn(4, 2, None, 2, 2, 3),
            start(5, 2),
        ];
        let chain_all = build_chain(&entries);
        let base3 = fold_base(None, &chain_all[..3]).unwrap();
        let base2 = fold_base(None, &chain_all[..2]).unwrap();

        // Fenced returns Fenced and changes nothing.
        let meta = KeyMeta {
            promised: 5,
            base: None,
            tail: Vec::new(),
        };
        let plan = plan_install(
            &meta,
            &InstallRequest {
                leader_epoch: 4,
                base: base3.clone(),
            },
        )
        .unwrap();
        assert_eq!(plan.promised, None);
        assert_eq!(plan.action, InstallAction::Noop);
        assert_eq!(plan.reply, InstallReply::Fenced { promised: 5 });

        // Bad digest returns Invalid.
        let mut bad_base = base3.clone();
        bad_base.digest.0[0] ^= 1;
        assert!(matches!(
            plan_install(
                &KeyMeta::default(),
                &InstallRequest {
                    leader_epoch: 2,
                    base: bad_base
                }
            ),
            Err(ReplicaError::Invalid(_))
        ));

        // Base epoch > leader_epoch returns Invalid.
        let base4 = fold_base(None, &chain_all[..4]).unwrap(); // epoch 2
        assert!(matches!(
            plan_install(
                &KeyMeta::default(),
                &InstallRequest {
                    leader_epoch: 1,
                    base: base4
                }
            ),
            Err(ReplicaError::Invalid(_))
        ));

        // Case 1a: replica has tail entry at base.pos.seq with matching hash -> AdvanceBase keeping later entries.
        let r = MemReplica::with_compaction(0, 0);
        r.append("k", &req(2, None, entries.clone())).unwrap();
        let reply = r
            .install(
                "k",
                &InstallRequest {
                    leader_epoch: 3,
                    base: base3.clone(),
                },
            )
            .unwrap();
        assert_eq!(reply, InstallReply::Ok { matched: 3 });
        assert_eq!(r.promised("k"), 3);
        assert_eq!(r.stored_base("k"), Some(base3.clone()));
        assert_eq!(r.entries("k"), chain_all[3..].to_vec());
        // Tail has Turn{due: None} at seq 4 then EpochStart at seq 5 -> due must be None!
        assert_eq!(
            r.hints(&["k".into()]).unwrap()[0].as_ref().unwrap().due,
            None
        );

        // Case 1b: replica already has exact same base -> Noop (keeps tail, updates promise).
        let reply = r
            .install(
                "k",
                &InstallRequest {
                    leader_epoch: 4,
                    base: base3.clone(),
                },
            )
            .unwrap();
        assert_eq!(reply, InstallReply::Ok { matched: 3 });
        assert_eq!(r.promised("k"), 4);
        assert_eq!(r.entries("k"), chain_all[3..].to_vec());

        // Case 2: replica's base is already beyond incoming base -> Noop (keeps base3 and tail).
        let reply = r
            .install(
                "k",
                &InstallRequest {
                    leader_epoch: 5,
                    base: base2,
                },
            )
            .unwrap();
        assert_eq!(reply, InstallReply::Ok { matched: 2 });
        assert_eq!(r.promised("k"), 5);
        assert_eq!(r.stored_base("k"), Some(base3.clone()));
        assert_eq!(r.entries("k"), chain_all[3..].to_vec());

        // Case 3: conflicting log (or empty log) -> ReplaceAll.
        let r2 = MemReplica::with_compaction(0, 0);
        r2.append(
            "k",
            &req(
                1,
                None,
                vec![start(1, 1), start(2, 1), start(3, 1), start(4, 1)],
            ),
        )
        .unwrap();
        let reply = r2
            .install(
                "k",
                &InstallRequest {
                    leader_epoch: 2,
                    base: base3.clone(),
                },
            )
            .unwrap();
        assert_eq!(reply, InstallReply::Ok { matched: 3 });
        assert_eq!(r2.stored_base("k"), Some(base3.clone()));
        assert!(r2.entries("k").is_empty());
        assert_eq!(r2.due(25, 10).unwrap(), vec![("k".into(), 20)]);
        assert_eq!(
            r2.hints(&["k".into()]).unwrap(),
            vec![Some(KeyHint {
                last: base3.pos,
                due: Some(20),
            })]
        );
    }

    #[test]
    fn compaction_folding_matches_materialize_and_tracks_turns_due() {
        let entries = vec![
            start(1, 1),
            turn(2, 1, Some(100), 1, 2, 0x11),
            turn(3, 1, Some(200), 2, 2, 0x22),
            start(4, 2),
            turn(5, 2, None, 1, 1, 0x33), // shrinks db_pages from 2 -> 1 and clears due
            start(6, 2),
        ];

        // Entry-threshold compaction at 4 entries.
        let r = MemReplica::with_compaction(4, 0);
        r.append("k", &req_commit(2, None, entries[..4].to_vec(), 4))
            .unwrap();
        let b1 = r.base("k").unwrap().expect("compacted at 4 entries");
        assert!(b1.verify().is_ok());
        assert_eq!(b1.pos.seq, 4);
        assert_eq!(b1.turns, 2);
        assert_eq!(b1.due, Some(200));
        assert_eq!(b1.image, materialize(&entries[..4]).unwrap());
        assert!(r.entries("k").is_empty());
        // Reading compacted seq returns Invalid("compacted").
        assert_eq!(
            r.read("k", 1, 10),
            Err(ReplicaError::Invalid("compacted".into()))
        );
        assert_eq!(
            r.read("k", 4, 10),
            Err(ReplicaError::Invalid("compacted".into()))
        );
        assert_eq!(r.read("k", 5, 10).unwrap(), Vec::new());

        // Seal reports base and last.
        assert_eq!(
            r.seal("k", 2).unwrap(),
            SealReply::Sealed {
                promised: 2,
                last: Some(b1.pos),
                base: Some(b1.pos),
            }
        );

        // Append remaining 2 entries with byte-threshold replica (512 bytes).
        let r_bytes = MemReplica::with_compaction(0, 512);
        r_bytes
            .append("k", &req_commit(2, None, entries.clone(), 6))
            .unwrap();
        let b2 = r_bytes.base("k").unwrap().expect("compacted by bytes");
        assert!(b2.verify().is_ok());
        assert_eq!(b2.pos.seq, 6);
        assert_eq!(b2.turns, 3);
        assert_eq!(b2.due, None);
        assert_eq!(b2.image, materialize(&entries).unwrap());
        assert!(r_bytes.due(i64::MAX, 10).unwrap().is_empty());

        // Incremental fold produces the exact same base as folding from genesis.
        let all_stored = build_chain(&entries);
        let inc = fold_base(Some(&b1), &all_stored[4..]).unwrap();
        assert_eq!(inc, b2);
    }
}
