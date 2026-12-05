//! Replica-side rules. `plan_seal` and `plan_append` are pure: a durable
//! store loads `KeyMeta` for the key, applies the returned plan atomically
//! and durably, and only then sends the reply. `MemReplica` applies the same
//! plans in memory for tests and simulation.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use crate::entry::{chain, Entry, Epoch, Hash, LogPos, Payload, Seq, Stored};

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
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppendReply {
    /// The replica's log now matches the sender's through `matched`
    /// (`prev_seq + entries.len()`), durably.
    Ok { matched: Seq },
    /// A newer owner has sealed this replica. The sender must stop.
    Fenced { promised: Epoch },
    /// No entry with `prev_hash` at `prev_seq`. `last` is the replica's last
    /// entry so the sender can choose an earlier starting point.
    Mismatch { last: Option<LogPos> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SealReply {
    /// The replica promised to reject every epoch below `promised` and
    /// reports its last entry.
    Sealed {
        promised: Epoch,
        last: Option<LogPos>,
    },
    Fenced {
        promised: Epoch,
    },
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
    /// empty result means the replica has no entry at `from`.
    fn read(&self, key: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError>;
    /// Keys whose last stored turn set a due time `<= now`, ordered by
    /// `(due, key)`. A hint only: the entry may be uncommitted or superseded.
    fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError>;
    /// For each key, in order, the replica's last stored entry and the due
    /// time of its last stored turn (`None` for a key with no entries). An
    /// owner-less reader uses the freshest position across a majority to
    /// resolve one hint per key. The default reads whole logs; durable
    /// replicas should override it.
    fn hints(&self, keys: &[String]) -> Result<Vec<Option<KeyHint>>, ReplicaError> {
        keys.iter()
            .map(|key| {
                let entries = self.read(key, 1, usize::MAX)?;
                Ok(entries.last().map(|last| KeyHint {
                    last: last.pos(),
                    due: last_turn_due(&entries),
                }))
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
    entries.iter().rev().find_map(|s| match &s.entry.payload {
        Payload::Turn { due, .. } => Some(*due),
        Payload::EpochStart => None,
    })?
}

/// What a replica must know about one key to plan a request: its promise and
/// the position of every stored entry (`tail[i]` has seq `i + 1`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyMeta {
    pub promised: Epoch,
    pub tail: Vec<LogPos>,
}

impl KeyMeta {
    pub fn last(&self) -> Option<LogPos> {
        self.tail.last().copied()
    }

    fn at(&self, seq: Seq) -> Option<&LogPos> {
        seq.checked_sub(1).and_then(|i| self.tail.get(i as usize))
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
    pub reply: AppendReply,
}

/// Raft AppendEntries over a hash chain.
///
/// * An epoch below the promise is fenced and changes nothing.
/// * The predecessor must match by seq and chain hash, otherwise `Mismatch`.
/// * Entries already present with the same chain hash are skipped. The first
///   conflicting entry truncates the stored log from its seq. Entries beyond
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
        if let Payload::Turn { delta, .. } = &e.payload {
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
    let prev = match req.prev_seq {
        0 => Some((Hash::GENESIS, 0)),
        s => meta.at(s).map(|p| (p.hash, p.epoch)),
    };
    let Some((hash_at_prev, epoch_at_prev)) = prev.filter(|(h, _)| *h == req.prev_hash) else {
        return Ok(AppendPlan {
            promised,
            truncate_from: None,
            append: Vec::new(),
            reply: AppendReply::Mismatch { last: meta.last() },
        });
    };
    if req.entries.first().is_some_and(|e| e.epoch < epoch_at_prev) {
        return invalid("first entry lowers the epoch of its predecessor".into());
    }
    let mut hash = hash_at_prev;
    let mut truncate_from = None;
    let mut append = Vec::new();
    for e in &req.entries {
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
    Ok(AppendPlan {
        promised,
        truncate_from,
        append,
        reply: AppendReply::Ok {
            matched: req.prev_seq + req.entries.len() as u64,
        },
    })
}

#[derive(Default)]
struct MemKey {
    promised: Epoch,
    entries: Vec<Stored>,
}

impl MemKey {
    fn meta(&self) -> KeyMeta {
        KeyMeta {
            promised: self.promised,
            tail: self.entries.iter().map(Stored::pos).collect(),
        }
    }

    fn due(&self) -> Option<i64> {
        last_turn_due(&self.entries)
    }
}

/// In-memory replica for tests. `set_down(true)` makes every call fail with
/// `Unavailable` before touching state.
#[derive(Default)]
pub struct MemReplica {
    keys: Mutex<HashMap<String, MemKey>>,
    down: AtomicBool,
}

impl MemReplica {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    /// Stored entries for `key`, for assertions.
    pub fn entries(&self, key: &str) -> Vec<Stored> {
        let keys = self.keys.lock().unwrap();
        keys.get(key).map(|k| k.entries.clone()).unwrap_or_default()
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
            k.entries.truncate((from - 1) as usize);
        }
        k.entries.extend(plan.append);
        Ok(plan.reply)
    }

    fn read(&self, key: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
        self.check_up()?;
        if from == 0 {
            return Err(ReplicaError::Invalid("read starts at seq 1".into()));
        }
        let keys = self.keys.lock().unwrap();
        Ok(keys
            .get(key)
            .map(|k| {
                k.entries
                    .iter()
                    .skip((from - 1) as usize)
                    .take(max)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default())
    }

    fn hints(&self, keys: &[String]) -> Result<Vec<Option<KeyHint>>, ReplicaError> {
        self.check_up()?;
        let map = self.keys.lock().unwrap();
        Ok(keys
            .iter()
            .map(|key| {
                let k = map.get(key)?;
                Some(KeyHint {
                    last: k.entries.last()?.pos(),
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

    fn start(seq: Seq, epoch: Epoch) -> Entry {
        Entry {
            seq,
            epoch,
            payload: Payload::EpochStart,
        }
    }

    fn req(leader: Epoch, prev: Option<&Stored>, entries: Vec<Entry>) -> AppendRequest {
        AppendRequest {
            leader_epoch: leader,
            prev_seq: prev.map_or(0, |s| s.entry.seq),
            prev_hash: prev.map_or(Hash::GENESIS, |s| s.hash),
            entries,
        }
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
                delta: crate::entry::PageDelta {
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
}
