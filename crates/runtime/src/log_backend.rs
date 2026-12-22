//! [`Backend`] over the replicated object log (the v2 commit path).
//!
//! Ownership epochs still come from a conditional-write authority, but only
//! on takeover. Each publication becomes one log entry carrying the pages that
//! changed since the previous published image. It is acknowledged once a
//! majority of replicas have stored it.
//!
//! Turns check the head from the owner's memory ([`Backend::turn_head`]):
//! publication appends through the owner's leader, so a superseded owner is
//! fenced by the replicas and never publishes. Publication succeeds only if
//! the caller's epoch is still the owner's epoch (a recovery inside the
//! backend takes a newer one, and the caller must re-acquire) and `previous`
//! is the committed revision. Reads pass a read barrier,
//! and absent keys read without taking ownership. Wake hints resolve each key
//! to the freshest replica position across a majority.
//!
//! Every head handed to a caller is committed: a lazy takeover is settled
//! before it returns a non-empty head. So a revision names one state, and a
//! revision compare cannot confuse a caller's state with another history's.
//!
//! An owned key keeps its leader (with a bounded tail of entries) but not
//! its database image: the runtime holds the open database. When a head
//! image is needed again it is rebuilt under the same epoch, from the
//! leader's memory or one replica read, instead of taking the key over
//! again. Idle keys are evicted past a slot limit, and a read of an existing
//! key this process does not own takes ownership.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use regional_log::{
    committed_empty, quorum, KeyHint, Leader, LeaderError, PageDelta, Payload, Replica,
    ReplicaError,
};

use crate::backend::{
    Backend, BackendError, BackendResult, DeltaBackend, Head, HeadCheck, TurnDelta,
};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);
/// First page of a hint scan. A full page means there may be more, so the
/// scan asks again for `DUE_GROWTH` times as many until none is cut off.
const DUE_PAGE: usize = 4096;
const DUE_GROWTH: usize = 8;
/// Keys per position request; the wire protocol admits 8,192.
const HINT_KEYS: usize = 4096;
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
    /// Head image, kept only until someone needs it. Loading hands it over,
    /// and delta publication drops it, because the runtime owns the open
    /// database. A later reader rebuilds it (see `LogBackend::ensure_image`).
    image: Option<Vec<u8>>,
    due: Option<i64>,
}

impl Owned {
    /// The head, handing the image over to the caller. Call only when
    /// `has_head_image`.
    fn take_head(&mut self) -> Option<Head> {
        (self.revision > 0).then(|| {
            let image = self.image.take().expect("head image present");
            (self.revision, image, self.due)
        })
    }

    /// Whether `head` can be built without recovering.
    fn has_head_image(&self) -> bool {
        self.revision == 0 || self.image.is_some()
    }

    /// Compare with the caller's revision. A change hands the image over:
    /// the caller reloads (and the backend keeps no copy).
    fn check(&mut self, cached: i64) -> HeadCheck {
        if self.revision == cached {
            HeadCheck::Unchanged
        } else {
            HeadCheck::Changed(self.take_head())
        }
    }

    fn usable(&self) -> bool {
        self.leader.poisoned().is_none()
    }

    /// Whether `epoch` is this owner's epoch. A recovery during the call
    /// (settling, rebuilding an image) takes a newer epoch, after which a
    /// caller holding the old one must re-acquire: it may have been
    /// superseded in between (`Backend` publishes only at the current epoch).
    fn issued(&self, epoch: i64) -> bool {
        i64::try_from(self.leader.epoch()) == Ok(epoch)
    }

    /// The revision after `turns` more, checked before anything is appended.
    fn next_revision(&self, turns: usize) -> BackendResult<i64> {
        i64::try_from(turns)
            .ok()
            .and_then(|n| self.revision.checked_add(n))
            .ok_or_else(|| BackendError::Invalid("revision overflows".into()))
    }

    /// Drop the base image a recovery left in the leader. It is kept only
    /// between a takeover and the load that follows it; once the caller holds
    /// the database (or has published past it) it is dead weight.
    fn release_base_image(&mut self) {
        drop(self.leader.take_base_image());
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
    /// barrier (see `Leader::recover_lazy`). Only turn paths may use it.
    /// Adopted state is never handed out unsettled: turn paths call `settle`
    /// before returning a non-empty head, read paths `confirm` first.
    ///
    /// The image is not built here: the leader keeps the recovered base image
    /// until `ensure_image` asks for it, so a takeover whose caller already
    /// holds the database copies nothing.
    fn take(&self, key: &str, guard: &mut Option<Owned>, lazy: bool) -> BackendResult<i64> {
        *guard = None;
        let epoch = self.epochs.acquire(key)?;
        let e = u64::try_from(epoch)
            .ok()
            .filter(|e| *e > 0)
            .ok_or_else(|| BackendError::Invalid(format!("epoch source returned {epoch}")))?;
        let leader = if lazy {
            Leader::recover_lazy(key, e, self.replicas.clone(), self.timeout)
        } else {
            Leader::recover_with(key, e, self.replicas.clone(), self.timeout)
        }
        .map_err(leader_err)?;
        // The committed state is the recovered base (if any) plus the tail.
        let revision = i64::try_from(leader.turns())
            .map_err(|_| BackendError::Invalid(format!("{key}: turn count overflows")))?;
        let mut due = leader.base().and_then(|(_, _, d)| d);
        for stored in leader.log() {
            if let Some(d) = stored.entry.payload.due_opt() {
                due = d;
            }
        }
        *guard = Some(Owned {
            leader,
            revision,
            image: None,
            due,
        });
        Ok(epoch)
    }

    /// Make sure the owned state holds its head image. It is rebuilt under
    /// the current epoch (`Leader::fetch_image`); if that fails, for example
    /// because a newer owner rewrote the replicas, the key is recovered
    /// eagerly (so settled) under a new epoch instead.
    ///
    /// The image has the leader's status: callers settle the leader before
    /// handing the image out (`settle`, or `confirm` on read paths).
    fn ensure_image(&self, key: &str, guard: &mut Option<Owned>) -> BackendResult<()> {
        let owned = guard.as_mut().expect("owned state");
        if owned.has_head_image() {
            return Ok(());
        }
        if let Ok(image) = owned.leader.fetch_image() {
            owned.image = Some(image);
            return Ok(());
        }
        self.take(key, guard, false)?;
        let owned = guard.as_mut().expect("owned after take");
        // A fresh recovery holds its base image, so this reads no replica.
        let image = owned.leader.fetch_image().map_err(leader_err)?;
        owned.image = Some(image);
        Ok(())
    }

    /// Settle a lazily recovered leader before its state is handed to a
    /// caller. Every head this backend hands out is then committed, and
    /// committed history is linear, so a revision identifies the caller's
    /// state: a later takeover cannot find a different state at a revision
    /// some caller holds. Without this, an adopted minority turn X handed out
    /// at revision r could be replaced by another owner's Y at r, and a
    /// revision-only head check or publication would mistake X for Y.
    ///
    /// An empty object needs nothing: its head is the empty image whatever
    /// the log adopted, so new objects keep the lazy takeover's saving
    /// (`EpochStart` rides on their first publication). A fenced or corrupt
    /// leader is replaced by an eager recovery, which is settled.
    fn settle(&self, key: &str, guard: &mut Option<Owned>) -> BackendResult<()> {
        let owned = guard.as_mut().expect("owned state");
        if owned.revision == 0 || owned.leader.is_settled() {
            return Ok(());
        }
        match owned.leader.confirm() {
            Ok(()) => Ok(()),
            // The poisoned leader stays; the next call recovers.
            Err(LeaderError::NoQuorum(m)) => Err(BackendError::Unavailable(m)),
            Err(_) => self.take(key, guard, false).map(|_| ()),
        }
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
        f: impl FnOnce(Option<&mut Owned>) -> T,
    ) -> BackendResult<T> {
        // Whether this call already learned that some replica holds entries.
        let mut probed = false;
        let slot = match self.existing(key) {
            Some(slot) => slot,
            None => {
                if committed_empty(key, &self.replicas, self.timeout).map_err(leader_err)? {
                    return Ok(f(None));
                }
                probed = true;
                self.slot(key)
            }
        };
        let mut guard = lock(&slot);
        let finish = |owned: Option<&mut Owned>| match owned {
            Some(owned) => {
                owned.release_base_image();
                owned.leader.trim();
                f(Some(owned))
            }
            None => f(None),
        };
        if let Some(owned) = guard.as_mut().filter(|o| o.usable()) {
            match owned.leader.confirm() {
                // The leader's state is the committed state as of the barrier.
                Ok(()) => {
                    if owned.has_head_image() || !need_image(owned) {
                        return Ok(finish(Some(owned)));
                    }
                    // Rebuild the image under this epoch; recover below if
                    // no replica can serve it.
                    if let Ok(image) = owned.leader.fetch_image() {
                        owned.image = Some(image);
                        return Ok(finish(Some(owned)));
                    }
                }
                Err(LeaderError::NoQuorum(m)) => return Err(BackendError::Unavailable(m)),
                // Fenced or corrupt: recover below.
                Err(_) => {}
            }
        }
        *guard = None;
        // A probe made by this call already found entries; recovery decides
        // whether they are committed.
        if !probed && committed_empty(key, &self.replicas, self.timeout).map_err(leader_err)? {
            return Ok(finish(None));
        }
        self.take(key, &mut guard, false)?;
        let owned = guard.as_mut().expect("owned after take");
        if need_image(owned) && !owned.has_head_image() {
            // A fresh recovery holds its base image, so this reads no replica.
            owned.image = Some(owned.leader.fetch_image().map_err(leader_err)?);
        }
        Ok(finish(Some(owned)))
    }

    /// `Backend::publish` with the key's slot locked.
    fn publish_locked(
        &self,
        key: &str,
        guard: &mut Option<Owned>,
        epoch: i64,
        previous: i64,
        snapshot: &[u8],
        due: Option<i64>,
    ) -> BackendResult<bool> {
        // An earlier append with an unknown outcome, or lost ownership, is
        // resolved by recovering: the committed log then has the head.
        self.ensure(key, guard, false)?;
        if epoch > guard.as_ref().expect("owned").leader.epoch() as i64 {
            return Err(BackendError::Invalid(format!(
                "epoch {epoch} was not issued by this backend"
            )));
        }
        // A revision mismatch is reported only on committed state: adopted
        // turns of a lazy takeover may vanish.
        if guard.as_ref().expect("owned").revision != previous {
            self.settle(key, guard)?;
            if guard.as_ref().is_none_or(|o| o.revision != previous) {
                return Ok(false);
            }
        }
        // A superseded caller is refused before any image is rebuilt.
        if !guard.as_ref().expect("owned").issued(epoch) {
            return Ok(false);
        }
        // Snapshot publication diffs against the head image. It is held
        // here only, so every return drops it: the caller holds the
        // snapshot, and the next publication rebuilds its own base.
        self.ensure_image(key, guard)?;
        let owned = guard.as_mut().expect("owned");
        let base = owned.image.take();
        owned.release_base_image();
        // Rebuilding may have recovered under a newer epoch.
        if owned.revision != previous || !owned.issued(epoch) {
            return Ok(false);
        }
        let next = owned.next_revision(1)?;
        let delta = diff_pages(base.as_deref().unwrap_or_default(), snapshot)?;
        drop(base);
        match owned.leader.append(Payload::Turn { due, delta }) {
            Ok(_) => {
                owned.revision = next;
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

    /// `DeltaBackend::publish_turns` with the key's slot locked.
    fn publish_turns_locked(
        &self,
        key: &str,
        guard: &mut Option<Owned>,
        epoch: i64,
        previous: i64,
        turns: &[TurnDelta],
    ) -> BackendResult<bool> {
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
            // Report a conflict only against committed state: the turns a
            // lazy takeover adopted may not survive.
            self.settle(key, guard)?;
            if guard.as_ref().is_none_or(|o| o.revision != previous) {
                return Ok(false);
            }
        }
        let owned = guard.as_mut().expect("owned");
        if !owned.issued(epoch) {
            return Ok(false);
        }
        // An empty group publishes nothing, but only for the current owner
        // at the head.
        if turns.is_empty() {
            // Only the replicas know whether another owner took over.
            return match owned.leader.confirm() {
                Ok(()) => Ok(true),
                Err(LeaderError::NoQuorum(m)) => Err(BackendError::Unavailable(m)),
                Err(LeaderError::Fenced { .. }) => {
                    *guard = None;
                    Ok(false)
                }
                Err(LeaderError::Corrupt(m)) => {
                    *guard = None;
                    Err(BackendError::Invalid(m))
                }
            };
        }
        let next = owned.next_revision(turns.len())?;
        let payload = if turns.len() == 1 {
            Payload::Turn {
                due: turns[0].due,
                delta: turns[0].delta.clone(),
            }
        } else {
            let delta = PageDelta::coalesce(turns.iter().map(|t| &t.delta))
                .map_err(|e| BackendError::Invalid(format!("coalesce turns: {e}")))?;
            let count = u32::try_from(turns.len())
                .map_err(|_| BackendError::Invalid("turn batch overflows u32".into()))?;
            Payload::TurnBatch {
                turns: count,
                due: turns.last().and_then(|t| t.due),
                delta,
            }
        };
        match owned.leader.append(payload) {
            Ok(_) => {
                // The runtime holds the open database; keep no copy here.
                owned.image = None;
                owned.release_base_image();
                owned.revision = next;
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
        match guard.as_mut().filter(|o| o.usable()) {
            Some(owned) => {
                owned.leader.trim();
                Ok(owned.leader.epoch() as i64)
            }
            None => self.take(key, &mut guard, true),
        }
    }

    fn load(&self, key: &str) -> BackendResult<Option<Head>> {
        // The caller takes the image; keeping a copy would only duplicate the
        // database the runtime is about to open.
        self.read(key, |_| true, |o| o.and_then(Owned::take_head))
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
        if owned.revision != cached {
            // The caller gets this head: settle it first.
            self.settle(key, &mut guard)?;
            self.ensure_image(key, &mut guard)?;
        }
        let owned = guard.as_mut().expect("owned");
        // The caller holds a database; it reloads through `turn_load` if not.
        owned.release_base_image();
        owned.leader.trim();
        Ok(owned.check(cached))
    }

    fn turn_load(&self, key: &str) -> BackendResult<Option<Head>> {
        let slot = self.slot(key);
        let mut guard = lock(&slot);
        let loaded = self
            .ensure(key, &mut guard, true)
            .map(|_| ())
            .and_then(|()| self.settle(key, &mut guard))
            .and_then(|()| self.ensure_image(key, &mut guard));
        let Some(owned) = guard.as_mut() else {
            return loaded.map(|()| None);
        };
        // The runtime opens the image as its database; keep no copy. On
        // failure (no quorum to settle, say) keep no recovery image either.
        let head = loaded.map(|()| owned.take_head());
        owned.release_base_image();
        owned.leader.trim();
        head
    }

    fn turn_head_is_linearizable(&self) -> bool {
        false
    }

    /// A compare-and-set on the committed revision, like `SqliteAuthority`.
    /// A retry of a publication that already landed returns `Ok(false)`, and
    /// the caller resolves it by reading the head (`Runtime::landed`), never
    /// as a fresh publication. Confirming by content here would let a second
    /// caller with identical bytes also see `Ok(true)` for one append.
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
        let result = self.publish_locked(key, &mut guard, epoch, previous, snapshot, due);
        // Whatever the outcome, keep no recovery image (see `settle`, `ensure`).
        if let Some(owned) = guard.as_mut() {
            owned.release_base_image();
        }
        result
    }

    fn needs_op_id(&self) -> bool {
        false
    }

    fn deltas(&self) -> Option<&dyn DeltaBackend> {
        Some(self)
    }

    /// Every key, not a page of them: hints of pending objects sort before
    /// all idle alarms, so a truncated scan would hide due alarms for as long
    /// as the backlog lasts.
    fn due_keys(&self, now: i64) -> BackendResult<Vec<String>> {
        let need = quorum(self.replicas.len());
        let mut limit = DUE_PAGE;
        let lists = loop {
            let lists = self.fan_out(move |r: &dyn Replica| r.due(now, limit));
            if lists.len() < need {
                return Err(BackendError::Unavailable(format!(
                    "due hints from {} of {} replicas",
                    lists.len(),
                    self.replicas.len()
                )));
            }
            if lists.iter().all(|l| l.len() < limit) {
                break lists;
            }
            limit = limit.saturating_mul(DUE_GROWTH);
        };
        // What each key's hint is, by replica. An answering replica that did
        // not list a key holds no hint due by `now` for it.
        let answered = lists.len();
        let mut reported: HashMap<String, Vec<i64>> = HashMap::new();
        for (key, d) in lists.into_iter().flatten() {
            reported.entry(key).or_default().push(d);
        }
        // Any quorum shares a replica with the majority that stores the last
        // committed entry, so a hint a whole quorum reports is that entry's
        // or a later one's. That settles nearly every key in one round.
        let mut due: Vec<(i64, String)> = Vec::new();
        let mut disputed: Vec<String> = Vec::new();
        for (key, hints) in reported {
            let agreed = |d: &&i64| hints.iter().filter(|h| h == d).count() >= need;
            if let Some(&d) = hints.iter().find(agreed) {
                due.push((d, key));
            } else if answered - hints.len() < need {
                disputed.push(key);
            }
        }
        // Resolve the rest to the hint at the freshest position a majority
        // can see, which is likewise at least the last committed entry.
        for chunk in disputed.chunks(HINT_KEYS) {
            let keys = Arc::new(chunk.to_vec());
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
            due.extend(keys.iter().enumerate().filter_map(|(i, key)| {
                let freshest = answers
                    .iter()
                    .filter_map(|a| a[i].as_ref())
                    .max_by_key(|h| (h.last.epoch, h.last.seq))?;
                let d = freshest.due.filter(|d| *d <= now)?;
                Some((d, key.clone()))
            }));
        }
        due.sort_unstable();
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
        let slot = self.slot(key);
        let mut guard = lock(&slot);
        let result = self.publish_turns_locked(key, &mut guard, epoch, previous, turns);
        // Whatever the outcome, keep no recovery image (see `settle`).
        if let Some(owned) = guard.as_mut() {
            owned.release_base_image();
        }
        result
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

#[cfg(test)]
mod retention_tests {
    //! What an owned key keeps in memory between uses.

    use super::*;
    use crate::backend::SqliteAuthority;
    use regional_log::MemReplica;

    fn backend(dir: &std::path::Path) -> LogBackend {
        let replicas = (0..3)
            .map(|_| Arc::new(MemReplica::new()) as Arc<dyn Replica>)
            .collect();
        let epochs = Arc::new(SqliteAuthority::open(&dir.join("epochs.sqlite"), 2).unwrap());
        LogBackend::with_timeout(epochs, replicas, Duration::from_millis(500))
    }

    fn turn(tag: u8, page_size: u32) -> TurnDelta {
        TurnDelta {
            delta: PageDelta {
                page_size,
                db_pages: 1,
                pages: vec![(1, vec![tag; page_size as usize])],
            },
            due: None,
        }
    }

    impl LogBackend {
        /// `(owned keys, bytes of retained images, bytes of leader tails)`.
        fn retained(&self) -> (usize, usize, usize) {
            let slots: Vec<Slot> = lock(&self.owned).values().cloned().collect();
            let mut out = (0, 0, 0);
            for slot in slots {
                let mut guard = lock(&slot);
                if let Some(owned) = guard.as_mut() {
                    out.0 += 1;
                    out.1 += owned.image.as_ref().map_or(0, Vec::len);
                    out.1 += owned.leader.take_base_image().map_or(0, |b| b.len());
                    out.2 += owned.leader.tail_bytes();
                }
            }
            out
        }
    }

    /// The soak's cold population: more keys than the runtime caches, each
    /// created once and then loaded again (for reads and for turns).
    #[test]
    fn cycling_cold_keys_retain_no_images() {
        let dir = tempfile::tempdir().unwrap();
        let b = backend(dir.path());
        let keys: Vec<String> = (0..1056)
            .map(|i| format!("approval/acme/cold-{i}"))
            .collect();
        for key in &keys {
            let epoch = b.acquire(key).unwrap();
            assert_eq!(b.turn_load(key).unwrap(), None);
            assert!(b.publish_turns(key, epoch, 0, &[turn(1, 4096)]).unwrap());
        }
        for round in 0..4 {
            for (i, key) in keys.iter().enumerate() {
                let head = match (i + round) % 4 {
                    0 => b.load(key).unwrap(),
                    1 => {
                        b.acquire(key).unwrap();
                        b.turn_load(key).unwrap()
                    }
                    // Head checks that report a change hand the image over.
                    2 => match b.load_changed(key, 0).unwrap() {
                        HeadCheck::Changed(head) => head,
                        HeadCheck::Unchanged => panic!("revision 1 is not 0"),
                    },
                    _ => match b.turn_head(key, 0).unwrap() {
                        HeadCheck::Changed(head) => head,
                        HeadCheck::Unchanged => panic!("revision 1 is not 0"),
                    },
                };
                assert_eq!(head.map(|h| h.0), Some(1));
            }
        }
        let (owned, images, tails) = b.retained();
        assert_eq!(owned, keys.len());
        assert_eq!(images, 0, "loads hand the image over and keep no copy");
        // Each leader keeps its two entries (EpochStart and the turn).
        assert!(
            tails <= keys.len() * (4096 + 512),
            "tails hold {tails} bytes"
        );
    }

    /// A long-lived hot key keeps a bounded tail, not its whole history.
    #[test]
    fn a_hot_key_keeps_a_bounded_tail() {
        let dir = tempfile::tempdir().unwrap();
        let b = backend(dir.path());
        let key = "approval/acme/long";
        let epoch = b.acquire(key).unwrap();
        b.turn_load(key).unwrap();
        for rev in 0..400 {
            assert!(b
                .publish_turns(key, epoch, rev, &[turn(rev as u8, 4096)])
                .unwrap());
        }
        let (_, images, tails) = b.retained();
        assert_eq!(images, 0);
        // 400 turns of 4 KiB would be 1.6 MiB; the floor is 256 KiB plus
        // whatever the slowest replica has not acknowledged yet.
        assert!(
            tails <= regional_log::DEFAULT_RETAIN_FLOOR_BYTES + 8 * 4608,
            "tail holds {tails} bytes"
        );
        let (rev, image, _) = b.turn_load(key).unwrap().unwrap();
        assert_eq!(rev, 400);
        assert_eq!(image, vec![143u8; 4096]);
    }

    fn snapshot_page(tag: u8) -> Vec<u8> {
        let mut page = vec![tag; 512];
        page[16..18].copy_from_slice(&512u16.to_be_bytes());
        page
    }

    /// Review finding: snapshot publication keeps no image either.
    #[test]
    fn snapshot_publication_retains_no_image() {
        let dir = tempfile::tempdir().unwrap();
        let b = backend(dir.path());
        let key = "counter/acme/snap";
        let epoch = b.acquire(key).unwrap();
        for rev in 0..3 {
            assert!(b
                .publish(key, epoch, rev, &snapshot_page(rev as u8 + 1), None, "op")
                .unwrap());
            assert_eq!(b.retained().1, 0, "no image after revision {}", rev + 1);
        }
        assert_eq!(b.load(key).unwrap(), Some((3, snapshot_page(3), None)));
    }

    /// Review finding: the revision is checked for overflow before an
    /// append, so nothing is committed that the owner cannot count.
    #[test]
    fn revision_overflow_is_refused_before_appending() {
        let dir = tempfile::tempdir().unwrap();
        let b = backend(dir.path());
        let key = "counter/acme/overflow";
        let epoch = b.acquire(key).unwrap();
        assert!(b.publish_turns(key, epoch, 0, &[turn(1, 512)]).unwrap());
        let slot = b.existing(key).unwrap();
        let last = |b: &LogBackend| {
            let slot = b.existing(key).unwrap();
            let guard = lock(&slot);
            guard.as_ref().unwrap().leader.last()
        };
        let before = last(&b);
        lock(&slot).as_mut().unwrap().revision = i64::MAX;
        drop(slot);
        assert!(matches!(
            b.publish_turns(key, epoch, i64::MAX, &[turn(2, 512)]),
            Err(BackendError::Invalid(_))
        ));
        assert!(matches!(
            b.publish(key, epoch, i64::MAX, &snapshot_page(2), None, "op"),
            Err(BackendError::Invalid(_))
        ));
        assert_eq!(last(&b), before, "nothing appended");
    }

    /// Replace the key's leader by a recovery under a newer epoch, as a
    /// settle or image rebuild inside another call would.
    fn recover_again(b: &LogBackend, key: &str) -> i64 {
        let slot = b.existing(key).unwrap();
        let mut guard = lock(&slot);
        b.take(key, &mut guard, false).unwrap()
    }

    /// Review finding: a superseded snapshot caller is refused without
    /// leaving a rebuilt image behind.
    #[test]
    fn a_fenced_snapshot_call_retains_no_image() {
        let dir = tempfile::tempdir().unwrap();
        let b = backend(dir.path());
        let key = "counter/acme/fenced";
        let old = b.acquire(key).unwrap();
        assert!(b
            .publish(key, old, 0, &snapshot_page(1), None, "op")
            .unwrap());
        let new = recover_again(&b, key);
        assert!(new > old);
        assert!(!b
            .publish(key, old, 1, &snapshot_page(2), None, "op")
            .unwrap());
        assert_eq!(b.retained().1, 0, "no image after a fenced call");
        assert!(b
            .publish(key, new, 1, &snapshot_page(2), None, "op")
            .unwrap());
        assert_eq!(b.retained().1, 0);
    }

    /// Review finding: an empty group is fenced and compared like any other.
    #[test]
    fn an_empty_group_is_fenced() {
        let dir = tempfile::tempdir().unwrap();
        let b = backend(dir.path());
        let key = "counter/acme/empty";
        let old = b.acquire(key).unwrap();
        assert!(b.publish_turns(key, old, 0, &[]).unwrap());
        assert!(b.publish_turns(key, old, 0, &[turn(1, 512)]).unwrap());
        assert!(
            !b.publish_turns(key, old, 0, &[]).unwrap(),
            "stale revision"
        );
        let new = recover_again(&b, key);
        assert!(!b.publish_turns(key, old, 1, &[]).unwrap(), "stale epoch");
        assert!(b.publish_turns(key, new, 1, &[]).unwrap());
    }

    /// Review finding: a superseded snapshot retry that recovers a compacted
    /// key (its slot was evicted) keeps no recovery image either.
    #[test]
    fn a_fenced_retry_on_a_compacted_key_retains_no_image() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = (0..3)
            .map(|_| Arc::new(MemReplica::with_compaction(4, 0)) as Arc<dyn Replica>)
            .collect();
        let epochs = Arc::new(SqliteAuthority::open(&dir.path().join("epochs.sqlite"), 2).unwrap());
        let b = LogBackend::with_timeout(epochs, replicas, Duration::from_millis(500));
        let key = "counter/acme/compacted";
        let old = b.acquire(key).unwrap();
        for rev in 0..12 {
            assert!(b
                .publish(key, old, rev, &snapshot_page(rev as u8 + 1), None, "op")
                .unwrap());
        }
        // Evict the slot: the next call recovers from the replicas' base.
        lock(&b.owned).remove(key);
        assert!(!b
            .publish(key, old, 12, &snapshot_page(99), None, "op")
            .unwrap());
        let slot = b.existing(key).unwrap();
        assert!(
            lock(&slot).as_ref().unwrap().leader.base().is_some(),
            "recovered from a compacted base"
        );
        drop(slot);
        assert_eq!(b.retained().1, 0, "no recovery image kept");
    }
}
