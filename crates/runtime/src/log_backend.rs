//! [`Backend`] over the replicated object log (the v2 commit path).
//!
//! Ownership epochs still come from a conditional-write authority, but only
//! on takeover. Each publication becomes one log entry carrying the pages that
//! changed since the previous published image. It is acknowledged once a
//! majority of replicas have stored it. The owner answers head checks from
//! memory at the start of a turn: a stale owner may run a turn on old state,
//! but its append is fenced by the replicas, so it can never publish. Reads
//! pass a read barrier first, so they never observe a superseded owner's
//! state.
//!
//! Milestone 1 limits: every owned key keeps its image and full log in
//! memory, and a read of an existing key this process does not own takes
//! ownership.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use regional_log::{materialize, Leader, LeaderError, PageDelta, Payload, Replica};

use crate::backend::{Backend, BackendError, BackendResult, Head, HeadCheck};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_DUE_HINTS: usize = 4096;

struct Owned {
    leader: Leader,
    /// Published revisions: the number of turn entries in the committed log.
    revision: i64,
    image: Vec<u8>,
    due: Option<i64>,
}

impl Owned {
    fn head(&self) -> Option<Head> {
        (self.revision > 0).then(|| (self.revision, self.image.clone(), self.due))
    }
}

type Slot = Arc<Mutex<Option<Owned>>>;

pub struct LogBackend {
    epochs: Arc<dyn Backend>,
    replicas: Vec<Arc<dyn Replica>>,
    timeout: Duration,
    owned: Mutex<HashMap<String, Slot>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl LogBackend {
    /// `epochs` is used only for [`Backend::acquire`]; it must issue strictly
    /// increasing, never reused epochs per key.
    pub fn new(epochs: Arc<dyn Backend>, replicas: Vec<Arc<dyn Replica>>) -> Self {
        Self::with_timeout(epochs, replicas, DEFAULT_TIMEOUT)
    }

    pub fn with_timeout(
        epochs: Arc<dyn Backend>,
        replicas: Vec<Arc<dyn Replica>>,
        timeout: Duration,
    ) -> Self {
        Self {
            epochs,
            replicas,
            timeout,
            owned: Mutex::new(HashMap::new()),
        }
    }

    fn slot(&self, key: &str) -> Slot {
        Arc::clone(lock(&self.owned).entry(key.to_string()).or_default())
    }

    /// Take a fresh epoch and recover the key's committed log under it.
    fn take(&self, key: &str, guard: &mut Option<Owned>) -> BackendResult<i64> {
        *guard = None;
        let epoch = self.epochs.acquire(key)?;
        let e = u64::try_from(epoch)
            .ok()
            .filter(|e| *e > 0)
            .ok_or_else(|| BackendError::Invalid(format!("epoch source returned {epoch}")))?;
        let leader = Leader::recover_with(key, e, self.replicas.clone(), self.timeout)
            .map_err(leader_err)?;
        let turns: Vec<_> = leader.log().iter().map(|s| &s.entry).collect();
        let image = materialize(turns.iter().copied())
            .map_err(|e| BackendError::Invalid(format!("{key}: {e}")))?;
        let mut revision = 0;
        let mut due = None;
        for entry in &turns {
            if let Payload::Turn { due: d, .. } = &entry.payload {
                revision += 1;
                due = *d;
            }
        }
        *guard = Some(Owned {
            leader,
            revision,
            image,
            due,
        });
        Ok(epoch)
    }

    /// The live owned state for `key`, taking ownership if needed.
    fn owned<'a>(&self, key: &str, guard: &'a mut Option<Owned>) -> BackendResult<&'a Owned> {
        if guard.as_ref().is_none_or(|o| o.leader.poisoned().is_some()) {
            self.take(key, guard)?;
        }
        Ok(guard.as_ref().expect("owned after take"))
    }

    /// Committed head for a read. An owned key is confirmed with a read
    /// barrier; a fenced owner drops its state and recovers. An unowned key
    /// with no committed entries reads as absent without taking ownership.
    fn read_head(&self, key: &str) -> BackendResult<Option<Head>> {
        let slot = self.slot(key);
        let mut guard = lock(&slot);
        if let Some(owned) = guard.as_mut() {
            if owned.leader.confirm().is_ok() {
                return Ok(owned.head());
            }
            *guard = None;
        } else if regional_log::committed_empty(key, &self.replicas, self.timeout)
            .map_err(leader_err)?
        {
            return Ok(None);
        }
        self.take(key, &mut guard)?;
        Ok(guard.as_ref().and_then(Owned::head))
    }
}

fn leader_err(e: LeaderError) -> BackendError {
    match e {
        // A concurrent takeover won. The caller may retry with a newer epoch.
        LeaderError::Fenced { promised } => {
            BackendError::Busy(format!("fenced by epoch {promised}"))
        }
        LeaderError::NoQuorum(m) => BackendError::Unavailable(m),
        LeaderError::Corrupt(m) => BackendError::Invalid(m),
    }
}

/// Pages of `next` that differ from `prev`, as a delta. `next` must be a
/// SQLite database image.
pub(crate) fn diff_pages(prev: &[u8], next: &[u8]) -> BackendResult<PageDelta> {
    let bad = |m: &str| BackendError::Invalid(format!("snapshot: {m}"));
    if next.len() < 100 {
        return Err(bad("shorter than a SQLite header"));
    }
    let page_size = match u16::from_be_bytes([next[16], next[17]]) {
        1 => 65536u32,
        n => n as u32,
    };
    let size = page_size as usize;
    if !page_size.is_power_of_two() || !(512..=65536).contains(&page_size) {
        return Err(bad("invalid page size"));
    }
    if !next.len().is_multiple_of(size) || (!prev.is_empty() && !prev.len().is_multiple_of(size)) {
        return Err(bad("length is not a whole number of pages"));
    }
    let db_pages = u32::try_from(next.len() / size).map_err(|_| bad("too many pages"))?;
    let pages = next
        .chunks_exact(size)
        .enumerate()
        .filter(|(i, page)| prev.get(i * size..(i + 1) * size) != Some(*page))
        .map(|(i, page)| (i as u32 + 1, page.to_vec()))
        .collect();
    Ok(PageDelta {
        page_size,
        db_pages,
        pages,
    })
}

impl Backend for LogBackend {
    fn acquire(&self, key: &str) -> BackendResult<i64> {
        let slot = self.slot(key);
        let mut guard = lock(&slot);
        self.take(key, &mut guard)
    }

    fn load(&self, key: &str) -> BackendResult<Option<Head>> {
        self.read_head(key)
    }

    fn load_changed(&self, key: &str, cached: i64) -> BackendResult<HeadCheck> {
        Ok(HeadCheck::compare(self.read_head(key)?, cached))
    }

    fn turn_head(&self, key: &str, cached: i64) -> BackendResult<HeadCheck> {
        let slot = self.slot(key);
        let mut guard = lock(&slot);
        let owned = self.owned(key, &mut guard)?;
        if owned.revision == cached {
            Ok(HeadCheck::Unchanged)
        } else {
            Ok(HeadCheck::Changed(owned.head()))
        }
    }

    fn publish(
        &self,
        key: &str,
        epoch: i64,
        previous: i64,
        snapshot: &[u8],
        due: Option<i64>,
        _op_id: &str,
    ) -> BackendResult<bool> {
        let slot = self.slot(key);
        let mut guard = lock(&slot);
        let Some(owned) = guard.as_mut() else {
            return Ok(false);
        };
        if owned.leader.epoch() as i64 != epoch || owned.leader.poisoned().is_some() {
            return Ok(false);
        }
        // A retry of a publication this process already committed.
        if owned.revision == previous + 1 && owned.image == snapshot && owned.due == due {
            return Ok(true);
        }
        if owned.revision != previous {
            return Ok(false);
        }
        let delta = diff_pages(&owned.image, snapshot)?;
        match owned.leader.append(Payload::Turn { due, delta }) {
            Ok(_) => {
                owned.image = snapshot.to_vec();
                owned.revision += 1;
                owned.due = due;
                Ok(true)
            }
            Err(LeaderError::Fenced { .. }) => {
                *guard = None;
                Ok(false)
            }
            Err(LeaderError::NoQuorum(m)) => {
                // Outcome unknown. Drop ownership so the next read recovers
                // under a new epoch and observes whether the entry survived.
                *guard = None;
                Err(BackendError::Unavailable(m))
            }
            Err(LeaderError::Corrupt(m)) => {
                *guard = None;
                Err(BackendError::Invalid(m))
            }
        }
    }

    fn due_keys(&self, now: i64) -> BackendResult<Vec<String>> {
        let mut due: HashMap<String, i64> = HashMap::new();
        let mut answered = 0;
        for r in &self.replicas {
            if let Ok(hints) = r.due(now, MAX_DUE_HINTS) {
                answered += 1;
                for (key, d) in hints {
                    due.entry(key).and_modify(|v| *v = (*v).min(d)).or_insert(d);
                }
            }
        }
        if answered < regional_log::quorum(self.replicas.len()) {
            return Err(BackendError::Unavailable(format!(
                "due hints from {answered} of {} replicas",
                self.replicas.len()
            )));
        }
        // Replica hints can lag or lead the committed state. For keys this
        // process owns, the owner's committed due time replaces them.
        let slots: Vec<(String, Slot)> = lock(&self.owned)
            .iter()
            .map(|(k, s)| (k.clone(), Arc::clone(s)))
            .collect();
        for (key, slot) in slots {
            let Ok(guard) = slot.try_lock() else { continue };
            let Some(owned) = guard.as_ref().filter(|o| o.leader.poisoned().is_none()) else {
                continue;
            };
            match owned.due.filter(|d| *d <= now) {
                Some(d) => {
                    due.insert(key, d);
                }
                None => {
                    due.remove(&key);
                }
            }
        }
        let mut out: Vec<(i64, String)> = due.into_iter().map(|(k, d)| (d, k)).collect();
        out.sort();
        Ok(out.into_iter().map(|(_, k)| k).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn image(pages: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        for (i, tag) in pages.iter().enumerate() {
            let mut page = vec![*tag; 512];
            if i == 0 {
                page[16..18].copy_from_slice(&512u16.to_be_bytes());
            }
            out.extend(page);
        }
        out
    }

    #[test]
    fn diff_selects_changed_and_new_pages() {
        let a = image(&[1, 2, 3]);
        let b = image(&[1, 9, 3, 4]);
        let d = diff_pages(&a, &b).unwrap();
        assert_eq!(d.db_pages, 4);
        assert_eq!(
            d.pages.iter().map(|(p, _)| *p).collect::<Vec<_>>(),
            vec![2, 4]
        );
        let shrink = diff_pages(&b, &image(&[1, 9])).unwrap();
        assert_eq!(shrink.db_pages, 2);
        assert!(shrink.pages.is_empty());
        let mut rebuilt = b.clone();
        regional_log::apply_delta(&mut rebuilt, &shrink).unwrap();
        assert_eq!(rebuilt, image(&[1, 9]));
    }

    #[test]
    fn diff_rejects_non_databases() {
        assert!(diff_pages(&[], &[0; 50]).is_err());
        let mut odd = image(&[1, 2]);
        odd.push(0);
        assert!(diff_pages(&[], &odd).is_err());
    }
}
