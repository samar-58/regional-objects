//! [`Backend`] over the replicated object log (the v2 commit path).
//!
//! Ownership epochs still come from a conditional-write authority, but only
//! on takeover. Each publication becomes one log entry carrying the pages that
//! changed since the previous published image. It is acknowledged once a
//! majority of replicas have stored it.
//!
//! Turns check the head from the owner's memory ([`Backend::turn_head`]):
//! publication appends through the owner's leader, so a superseded owner is
//! fenced by the replicas and never publishes. Publication is a compare on
//! the committed revision, not on the runtime's epoch, because every epoch this
//! backend hands out belongs to the same process. Reads pass a read barrier,
//! and absent keys read without taking ownership. Wake hints resolve each key
//! to the freshest replica position across a majority.
//!
//! Milestone 1 limits: an owned key keeps its image and full log in memory
//! (bounded by evicting idle keys), and a read of an existing key this
//! process does not own takes ownership.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use regional_log::{
    apply_delta, committed_empty, quorum, KeyHint, Leader, LeaderError, PageDelta, Payload,
    Replica, ReplicaError,
};

use crate::backend::{
    Backend, BackendError, BackendResult, DeltaBackend, Head, HeadCheck, TurnDelta,
};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_DUE_HINTS: usize = 4096;
/// Owned keys kept before idle ones are evicted. Eviction drops in-memory
/// state only; the next access recovers it from the replicas.
const MAX_SLOTS: usize = 4096;
/// After a majority has answered a hint scan, how long to wait for the rest.
const HINT_GRACE: Duration = Duration::from_millis(20);

struct Owned {
    leader: Leader,
    /// Published revisions: the number of turn entries in the committed log,
    /// including those folded into a base.
    revision: i64,
    /// Head image, kept only until someone needs it. Delta publication drops
    /// it, because the runtime owns the open database; a later reader that
    /// needs the image recovers it from the replicas.
    image: Option<Vec<u8>>,
    due: Option<i64>,
}

impl Owned {
    /// The head. Call only when `has_head_image`.
    fn head(&self) -> Option<Head> {
        (self.revision > 0).then(|| {
            let image = self.image.clone().expect("head image present");
            (self.revision, image, self.due)
        })
    }

    /// Whether `head` can be built without recovering.
    fn has_head_image(&self) -> bool {
        self.revision == 0 || self.image.is_some()
    }

    fn check(&self, cached: i64) -> HeadCheck {
        if self.revision == cached {
            HeadCheck::Unchanged
        } else {
            HeadCheck::Changed(self.head())
        }
    }

    fn usable(&self) -> bool {
        self.leader.poisoned().is_none()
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

    fn existing(&self, key: &str) -> Option<Slot> {
        lock(&self.owned).get(key).cloned()
    }

    fn slot(&self, key: &str) -> Slot {
        let mut map = lock(&self.owned);
        if let Some(slot) = map.get(key) {
            return Arc::clone(slot);
        }
        if map.len() >= MAX_SLOTS {
            evict(&mut map);
        }
        Arc::clone(map.entry(key.to_string()).or_default())
    }

    /// Take a fresh epoch and recover the key's committed log under it.
    /// `lazy` defers the takeover's `EpochStart` to the next append or
    /// barrier (see `Leader::recover_lazy`). Only turn paths may use it,
    /// because their state is exposed only after a publication through this
    /// leader. Every read path settles the leader with `confirm` first.
    fn take(&self, key: &str, guard: &mut Option<Owned>, lazy: bool) -> BackendResult<i64> {
        *guard = None;
        let epoch = self.epochs.acquire(key)?;
        let e = u64::try_from(epoch)
            .ok()
            .filter(|e| *e > 0)
            .ok_or_else(|| BackendError::Invalid(format!("epoch source returned {epoch}")))?;
        let mut leader = if lazy {
            Leader::recover_lazy(key, e, self.replicas.clone(), self.timeout)
        } else {
            Leader::recover_with(key, e, self.replicas.clone(), self.timeout)
        }
        .map_err(leader_err)?;
        // The committed state is the recovered base (if any) plus the tail.
        let corrupt = |m: String| BackendError::Invalid(format!("{key}: {m}"));
        let (mut revision, mut due, mut image) = match leader.base() {
            Some((_, turns, base_due)) => (
                i64::try_from(turns).map_err(|_| corrupt("base turn count overflows".into()))?,
                base_due,
                leader
                    .take_base_image()
                    .ok_or_else(|| corrupt("recovered base without its image".into()))?,
            ),
            None => (0, None, Vec::new()),
        };
        for stored in leader.log() {
            if let Payload::Turn { due: d, delta } = &stored.entry.payload {
                apply_delta(&mut image, delta).map_err(|e| corrupt(e.to_string()))?;
                revision += 1;
                due = *d;
            }
        }
        *guard = Some(Owned {
            leader,
            revision,
            image: Some(image),
            due,
        });
        Ok(epoch)
    }

    /// Usable owned state, recovering under a new epoch if there is none or
    /// the leader is poisoned (fenced, or an append left an unknown outcome).
    fn ensure<'a>(
        &self,
        key: &str,
        guard: &'a mut Option<Owned>,
        lazy: bool,
    ) -> BackendResult<&'a mut Owned> {
        if !guard.as_ref().is_some_and(Owned::usable) {
            self.take(key, guard, lazy)?;
        }
        Ok(guard.as_mut().expect("owned after take"))
    }

    /// Run `f` on the committed state for a linearizable read: an owned key
    /// passes a read barrier, anything else recovers. `None` means the key
    /// has no committed entries; that is decided without taking ownership.
    /// `need_image` says whether `f` will build the head from this state;
    /// if so and the image was dropped, the state is recovered first.
    fn read<T>(
        &self,
        key: &str,
        need_image: impl Fn(&Owned) -> bool,
        f: impl FnOnce(Option<&Owned>) -> T,
    ) -> BackendResult<T> {
        let slot = match self.existing(key) {
            Some(slot) => slot,
            None => {
                if committed_empty(key, &self.replicas, self.timeout).map_err(leader_err)? {
                    return Ok(f(None));
                }
                self.slot(key)
            }
        };
        let mut guard = lock(&slot);
        if let Some(owned) = guard.as_mut().filter(|o| o.usable()) {
            match owned.leader.confirm() {
                Ok(()) if owned.has_head_image() || !need_image(owned) => {
                    return Ok(f(Some(owned)))
                }
                // Recover the image below.
                Ok(()) => {}
                Err(LeaderError::NoQuorum(m)) => return Err(BackendError::Unavailable(m)),
                // Fenced or corrupt: recover below.
                Err(_) => {}
            }
        }
        *guard = None;
        if committed_empty(key, &self.replicas, self.timeout).map_err(leader_err)? {
            return Ok(f(None));
        }
        self.take(key, &mut guard, false)?;
        Ok(f(guard.as_ref()))
    }

    /// Run `f` on every replica through the shared dispatcher. Returns the
    /// successful answers once all have replied, or a majority has replied
    /// and a short grace period has passed, or the timeout expires.
    fn fan_out<T: Send + 'static>(
        &self,
        f: impl Fn(&dyn Replica) -> Result<T, ReplicaError> + Send + Sync + 'static,
    ) -> Vec<T> {
        let need = quorum(self.replicas.len());
        let deadline = Instant::now() + self.timeout;
        regional_log::fan_out_with_grace(&self.replicas, f, deadline, need, HINT_GRACE)
            .into_iter()
            .filter_map(|(_, result)| result.ok())
            .collect()
    }
}

/// Drop idle slots: unowned ones first, then owned ones nobody is using.
fn evict(map: &mut HashMap<String, Slot>) {
    map.retain(|_, slot| {
        Arc::strong_count(slot) > 1 || slot.try_lock().map_or(true, |g| g.is_some())
    });
    if map.len() >= MAX_SLOTS {
        let target = MAX_SLOTS / 2;
        let mut excess = map.len().saturating_sub(target);
        map.retain(|_, slot| {
            if excess > 0 && Arc::strong_count(slot) == 1 && slot.try_lock().is_ok() {
                excess -= 1;
                false
            } else {
                true
            }
        });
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
        match guard.as_ref().filter(|o| o.usable()) {
            Some(owned) => Ok(owned.leader.epoch() as i64),
            None => self.take(key, &mut guard, true),
        }
    }

    fn load(&self, key: &str) -> BackendResult<Option<Head>> {
        self.read(key, |_| true, |o| o.and_then(Owned::head))
    }

    fn load_changed(&self, key: &str, cached: i64) -> BackendResult<HeadCheck> {
        self.read(
            key,
            |o| o.revision != cached,
            |o| match o {
                Some(owned) => owned.check(cached),
                None if cached == 0 => HeadCheck::Unchanged,
                None => HeadCheck::Changed(None),
            },
        )
    }

    fn turn_head(&self, key: &str, cached: i64) -> BackendResult<HeadCheck> {
        let slot = self.slot(key);
        let mut guard = lock(&slot);
        let owned = self.ensure(key, &mut guard, true)?;
        if owned.revision != cached && !owned.has_head_image() {
            self.take(key, &mut guard, true)?;
        }
        Ok(guard.as_ref().expect("owned").check(cached))
    }

    fn turn_load(&self, key: &str) -> BackendResult<Option<Head>> {
        let slot = self.slot(key);
        let mut guard = lock(&slot);
        let owned = self.ensure(key, &mut guard, true)?;
        if !owned.has_head_image() {
            self.take(key, &mut guard, true)?;
        }
        Ok(guard.as_ref().expect("owned").head())
    }

    fn turn_head_is_linearizable(&self) -> bool {
        false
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
        // An earlier append with an unknown outcome, or lost ownership, is
        // resolved by recovering: the committed log then says whether this
        // exact publication already landed.
        let mut recovered = !guard.as_ref().is_some_and(Owned::usable);
        if !recovered && !guard.as_ref().is_some_and(Owned::has_head_image) {
            // Snapshot publication diffs against the head image.
            self.take(key, &mut guard, false)?;
            recovered = true;
        }
        // The landed check below compares against the recovered head, so it
        // must be committed: recover eagerly here.
        let owned = self.ensure(key, &mut guard, false)?;
        if epoch > owned.leader.epoch() as i64 {
            return Err(BackendError::Invalid(format!(
                "epoch {epoch} was not issued by this backend"
            )));
        }
        if recovered
            && owned.revision == previous + 1
            && owned.image.as_deref() == Some(snapshot)
            && owned.due == due
        {
            return Ok(true);
        }
        if owned.revision != previous {
            return Ok(false);
        }
        let delta = diff_pages(owned.image.as_deref().unwrap_or_default(), snapshot)?;
        match owned.leader.append(Payload::Turn { due, delta }) {
            Ok(_) => {
                owned.image = Some(snapshot.to_vec());
                owned.revision += 1;
                owned.due = due;
                Ok(true)
            }
            Err(LeaderError::Fenced { .. }) => {
                *guard = None;
                Ok(false)
            }
            // The poisoned leader stays, so a retry recovers and reports
            // whether the entry survived.
            Err(LeaderError::NoQuorum(m)) => Err(BackendError::Unavailable(m)),
            Err(LeaderError::Corrupt(m)) => {
                *guard = None;
                Err(BackendError::Invalid(m))
            }
        }
    }

    fn deltas(&self) -> Option<&dyn DeltaBackend> {
        Some(self)
    }

    fn due_keys(&self, now: i64) -> BackendResult<Vec<String>> {
        let need = quorum(self.replicas.len());
        let lists = self.fan_out(move |r: &dyn Replica| r.due(now, MAX_DUE_HINTS));
        if lists.len() < need {
            return Err(BackendError::Unavailable(format!(
                "due hints from {} of {} replicas",
                lists.len(),
                self.replicas.len()
            )));
        }
        let mut keys: Vec<String> = lists
            .into_iter()
            .flatten()
            .map(|(k, _)| k)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        keys.sort();
        // A lagging replica can report an old hint. Resolve each candidate to
        // the hint at the freshest position a majority can see, which is at
        // least the last committed entry.
        let keys = Arc::new(keys);
        let asked = Arc::clone(&keys);
        let answers: Vec<Vec<Option<KeyHint>>> = self
            .fan_out(move |r: &dyn Replica| r.hints(&asked))
            .into_iter()
            .filter(|a| a.len() == keys.len())
            .collect();
        if answers.len() < need {
            return Err(BackendError::Unavailable(format!(
                "key positions from {} of {} replicas",
                answers.len(),
                self.replicas.len()
            )));
        }
        let mut due: Vec<(i64, String)> = keys
            .iter()
            .enumerate()
            .filter_map(|(i, key)| {
                let freshest = answers
                    .iter()
                    .filter_map(|a| a[i].as_ref())
                    .max_by_key(|h| (h.last.epoch, h.last.seq))?;
                let d = freshest.due.filter(|d| *d <= now)?;
                Some((d, key.clone()))
            })
            .collect();
        due.sort();
        Ok(due.into_iter().map(|(_, k)| k).collect())
    }
}

impl DeltaBackend for LogBackend {
    fn publish_turns(
        &self,
        key: &str,
        epoch: i64,
        previous: i64,
        turns: &[TurnDelta],
    ) -> BackendResult<bool> {
        if turns.is_empty() {
            return Ok(true);
        }
        let slot = self.slot(key);
        let mut guard = lock(&slot);
        // Unlike snapshot publication there is no image to compare after a
        // recovery, so lost or poisoned ownership is reported as stale. The
        // caller reloads, and its event IDs settle any unknown outcome.
        let Some(owned) = guard.as_mut().filter(|o| o.usable()) else {
            *guard = None;
            return Ok(false);
        };
        if epoch > owned.leader.epoch() as i64 {
            return Err(BackendError::Invalid(format!(
                "epoch {epoch} was not issued by this backend"
            )));
        }
        if owned.revision != previous {
            return Ok(false);
        }
        let payloads = turns
            .iter()
            .map(|t| Payload::Turn {
                due: t.due,
                delta: t.delta.clone(),
            })
            .collect();
        match owned.leader.append_batch(payloads) {
            Ok(_) => {
                // The runtime holds the open database; keep no copy here.
                owned.image = None;
                owned.revision += turns.len() as i64;
                owned.due = turns.last().and_then(|t| t.due);
                Ok(true)
            }
            Err(LeaderError::Fenced { .. }) => {
                *guard = None;
                Ok(false)
            }
            Err(LeaderError::NoQuorum(m)) => Err(BackendError::Unavailable(m)),
            Err(LeaderError::Corrupt(m)) => {
                *guard = None;
                Err(BackendError::Invalid(m))
            }
        }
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
