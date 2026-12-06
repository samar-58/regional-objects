//! Hot owner path for page-delta backends (v2 runtime, milestones 2 and 3).
//!
//! The owner keeps each active object's SQLite database open in WAL mode. A
//! turn stages on it, the pages the turn wrote are captured from the WAL, and
//! the turn joins a per-object commit queue. Whichever caller finds no commit
//! in flight becomes the committer. It publishes everything queued as one
//! group with [`DeltaBackend::publish_turns`], and keeps going while new turns
//! arrive. Other callers keep staging on the uncommitted local state
//! meanwhile. Every caller waits for its own turn's outcome before replying,
//! like Durable Objects' output gate, so no reply ever reports state that
//! could be lost.
//!
//! A group that is fenced or stale was not published. It and every turn
//! staged after it are discarded, and their callers retry on reloaded state.
//! A group with an unknown outcome reports its turns as unconfirmed, and the
//! turns behind it retry. Callers resolve unconfirmed turns by event ID.
//!
//! Reads see committed state only. They wait for the queue to drain, then run
//! on the open database after the backend's linearizable head check (a read
//! barrier for the replicated log).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use regional_log::{open_object_db, restore_object_db, WalCapture};
use rusqlite::{Connection, Transaction};

use crate::backend::{DeltaBackend, HeadCheck, TurnDelta};
use crate::commit_metrics::Stage;
use crate::error::{Error, Result};
use crate::handler::Handler;
use crate::key::ObjectKey;
use crate::runtime::{backoff, lock, Limits, Runtime, TurnOut};
use crate::store::{self, Staged, Turn};

/// WAL frames an open object accumulates before its capturer checkpoints
/// them into the database file (about 1 MiB at 4 KiB pages).
const CHECKPOINT_FRAMES: u32 = 256;

/// SQLite page cache per open object, in KiB.
const CACHE_KIB: i64 = 256;

/// Open objects owned by one worker.
pub(crate) struct Hot {
    dir: PathBuf,
    slots: Mutex<HashMap<String, Arc<HotSlot>>>,
    clock: AtomicU64,
}

struct HotSlot {
    state: Mutex<HotState>,
    /// Signalled whenever a commit group finishes or the object resets.
    changed: Condvar,
    path: PathBuf,
    used: AtomicU64,
    waiters: AtomicUsize,
}

impl Drop for HotSlot {
    fn drop(&mut self) {
        // Close the connection before deleting its files.
        discard(
            self.state
                .get_mut()
                .unwrap_or_else(|e| e.into_inner())
                .conn
                .take(),
        );
        store::remove(&self.path);
    }
}

/// Close a local copy that is about to be deleted. Closing the last WAL-mode
/// connection normally checkpoints the WAL into the database file, which is
/// wasted I/O here (up to the checkpoint threshold per object).
fn discard(conn: Option<Connection>) {
    if let Some(conn) = conn {
        let _ = conn.set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        );
    }
}

#[derive(Default)]
struct HotState {
    /// Epoch this worker owns the object under, if it has acquired it.
    epoch: Option<i64>,
    /// Open database. Its state is `committed` plus every queued or in-flight
    /// turn. `None` means the local copy must be loaded.
    conn: Option<Connection>,
    /// Incremental page capture for `conn`, opened and dropped with it.
    capture: Option<WalCapture>,
    /// Revision confirmed published.
    committed: i64,
    /// Revision of the local database.
    local: i64,
    /// Wake hint of the committed revision.
    due: Option<i64>,
    /// The local copy is known committed. A copy loaded for a turn may hold
    /// state the backend adopted but has not committed yet, which only that
    /// owner's next publication commits. Until then nothing is exposed from
    /// it without a linearizable check (`load_changed`).
    settled: bool,
    /// Staged turns not yet sent.
    queue: Vec<Queued>,
    /// A commit group is being published.
    inflight: bool,
    /// Incremented when the local copy is discarded. Outcomes are keyed by
    /// generation, because revisions repeat after a reset.
    generation: u64,
    outcomes: HashMap<(u64, i64), Outcome>,
}

struct Queued {
    revision: i64,
    turn: TurnDelta,
}

enum Outcome {
    /// Published.
    Committed,
    /// Not published. Stage again on reloaded state.
    Retry,
    /// Published or not; the outcome is unknown.
    Unknown(String),
}

impl Hot {
    pub(crate) fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            slots: Mutex::new(HashMap::new()),
            clock: AtomicU64::new(0),
        }
    }

    /// Slot for `key`. At capacity, evicts the least recently used objects
    /// nobody is using; evicting closes and deletes their local copies.
    fn slot(&self, key: &str, limits: &Limits) -> Result<Arc<HotSlot>> {
        let now = self.clock.fetch_add(1, Ordering::Relaxed);
        let mut evicted = Vec::new();
        let result = {
            let mut slots = lock(&self.slots);
            if let Some(s) = slots.get(key) {
                s.used.store(now, Ordering::Relaxed);
                return Ok(Arc::clone(s));
            }
            let cap = limits.max_cached_objects.max(1);
            if slots.len() >= cap {
                // Only the map holds an idle slot, and references are handed
                // out under this lock, so a count of one is stable here.
                let mut idle: Vec<(u64, String)> = slots
                    .iter()
                    .filter(|(_, s)| Arc::strong_count(s) == 1)
                    .map(|(k, s)| (s.used.load(Ordering::Relaxed), k.clone()))
                    .collect();
                idle.sort_unstable();
                let want = (slots.len() + 1 - cap.min(slots.len()))
                    .max(cap / 8)
                    .max(1)
                    .min(idle.len());
                for (_, k) in idle.into_iter().take(want) {
                    if let Some(s) = slots.remove(&k) {
                        evicted.push(s);
                    }
                }
            }
            if slots.len() >= cap {
                Err(Error::Overloaded("active object limit"))
            } else {
                let path = self.dir.join(format!(
                    "hot-{}-{now}.sqlite",
                    &store::hex(key.as_bytes())[..40]
                ));
                let s = Arc::new(HotSlot {
                    state: Mutex::new(HotState::default()),
                    changed: Condvar::new(),
                    path,
                    used: AtomicU64::new(now),
                    waiters: AtomicUsize::new(0),
                });
                slots.insert(key.to_owned(), Arc::clone(&s));
                Ok(s)
            }
        };
        // Closing and deleting evicted copies is file I/O. Keep it off the
        // request that happened to trigger eviction.
        if !evicted.is_empty() {
            let reaped = std::thread::Builder::new()
                .name("regional-hot-evict".into())
                .spawn(move || drop(evicted));
            // If no thread can be spawned, the copies are dropped here.
            drop(reaped);
        }
        result
    }
}

/// Close and delete the local copy without touching ownership or the queue.
fn unload(st: &mut HotState, path: &Path) {
    st.capture = None;
    discard(st.conn.take());
    store::remove(path);
    st.committed = 0;
    st.local = 0;
    st.due = None;
    st.settled = false;
}

/// Discard the local copy and everything staged on it. Queued turns are told
/// to retry; ownership is re-established on the next turn.
fn reset(st: &mut HotState, path: &Path) {
    let generation = st.generation;
    for q in std::mem::take(&mut st.queue) {
        st.outcomes.insert((generation, q.revision), Outcome::Retry);
    }
    unload(st, path);
    st.epoch = None;
    st.generation += 1;
}

struct WaiterGuard<'a>(&'a AtomicUsize);

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Runtime {
    fn hot_deltas(&self) -> &dyn DeltaBackend {
        self.worker
            .backend
            .deltas()
            .expect("hot path requires a delta backend")
    }

    /// Load the committed head into a fresh local copy. Returns `false`, and
    /// creates nothing, if the object has never been published and
    /// `create` is false.
    /// A turn (`for_turn`) loads through `turn_load`, which may skip the
    /// read barrier and return adopted state; a read loads the linearizable
    /// head and never creates an object.
    fn hot_load(
        &self,
        slot: &HotSlot,
        st: &mut HotState,
        key: &str,
        for_turn: bool,
    ) -> Result<bool> {
        unload(st, &slot.path);
        let create = for_turn;
        let head = if for_turn {
            self.call(|b| b.turn_load(key))?
        } else {
            self.call(|b| b.load(key))?
        };
        let conn = match head {
            None if !create => return Ok(false),
            None => open_object_db(&slot.path)?,
            Some((revision, image, due)) => {
                restore_object_db(&slot.path, &image)?;
                self.worker
                    .commit_metrics
                    .restored_bytes
                    .fetch_add(image.len() as u64, Ordering::Relaxed);
                let conn = open_object_db(&slot.path)?;
                st.committed = revision;
                st.local = revision;
                st.due = due;
                conn
            }
        };
        // Many objects stay open at once; keep each one's page cache small
        // so memory is bounded by max_cached_objects times this cache.
        conn.pragma_update(None, "cache_size", -CACHE_KIB)?;
        st.conn = Some(conn);
        st.capture = Some(WalCapture::new(&slot.path).with_checkpoint_frames(CHECKPOINT_FRAMES));
        st.settled = !for_turn;
        Ok(true)
    }

    /// Publish one group from the queue. Called with no group in flight and a
    /// non-empty queue; returns with the group's outcomes recorded.
    fn hot_commit<'a>(
        &self,
        slot: &'a HotSlot,
        mut st: MutexGuard<'a, HotState>,
        key: &str,
    ) -> MutexGuard<'a, HotState> {
        st.inflight = true;
        let generation = st.generation;
        let previous = st.committed;
        let epoch = st.epoch.unwrap_or_default();
        let (revisions, turns): (Vec<i64>, Vec<TurnDelta>) = std::mem::take(&mut st.queue)
            .into_iter()
            .map(|q| (q.revision, q.turn))
            .unzip();
        drop(st);
        let metrics = &self.worker.commit_metrics;
        let bytes: usize = turns.iter().map(|t| t.delta.content_bytes()).sum();
        metrics
            .publish_attempt_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        let deltas = self.hot_deltas();
        let result = metrics.time(Stage::Publish, || {
            self.call(|_| deltas.publish_turns(key, epoch, previous, &turns))
        });
        let mut st = lock(&slot.state);
        st.inflight = false;
        debug_assert_eq!(
            st.generation, generation,
            "reset while a group was in flight"
        );
        match result {
            Ok(true) => {
                st.committed = *revisions.last().expect("non-empty group");
                // The group committed through this owner, which also commits
                // anything it had adopted.
                st.settled = true;
                st.due = turns.last().and_then(|t| t.due);
                for r in revisions {
                    st.outcomes.insert((generation, r), Outcome::Committed);
                }
            }
            Ok(false) => {
                for r in revisions {
                    st.outcomes.insert((generation, r), Outcome::Retry);
                }
                reset(&mut st, &slot.path);
            }
            Err(e) => {
                let detail = e.to_string();
                for r in revisions {
                    st.outcomes
                        .insert((generation, r), Outcome::Unknown(detail.clone()));
                }
                reset(&mut st, &slot.path);
            }
        }
        slot.changed.notify_all();
        st
    }

    /// Wait until no turn is queued or in flight, committing queued turns
    /// if nobody else is.
    fn hot_drain<'a>(
        &self,
        slot: &'a HotSlot,
        mut st: MutexGuard<'a, HotState>,
        key: &str,
    ) -> MutexGuard<'a, HotState> {
        loop {
            if st.inflight {
                st = slot.changed.wait(st).unwrap_or_else(|e| e.into_inner());
            } else if !st.queue.is_empty() {
                st = self.hot_commit(slot, st, key);
            } else {
                return st;
            }
        }
    }

    /// Wait for the outcome of the turn queued as `(generation, revision)`,
    /// committing queued turns whenever no group is in flight.
    fn hot_outcome<'a>(
        &self,
        slot: &'a HotSlot,
        mut st: MutexGuard<'a, HotState>,
        key: &str,
        id: (u64, i64),
    ) -> (MutexGuard<'a, HotState>, Outcome) {
        loop {
            if let Some(outcome) = st.outcomes.remove(&id) {
                return (st, outcome);
            }
            if !st.inflight && !st.queue.is_empty() {
                st = self.hot_commit(slot, st, key);
            } else {
                st = slot.changed.wait(st).unwrap_or_else(|e| e.into_inner());
            }
        }
    }

    /// [`Runtime::run_turn`] for delta backends.
    pub(crate) fn hot_turn(
        &self,
        hot: &Hot,
        k: &ObjectKey,
        handler: &dyn Handler,
        event_id: &str,
        stage: &mut dyn FnMut(&mut Connection, &Turn<'_>) -> Result<Staged>,
    ) -> Result<TurnOut> {
        let key = k.as_str();
        let slot = hot.slot(key, &self.limits)?;
        let queued = slot.waiters.fetch_add(1, Ordering::AcqRel) + 1;
        let _waiter = WaiterGuard(&slot.waiters);
        if queued > self.limits.max_waiters_per_key {
            return Err(Error::Overloaded("per-object queue limit"));
        }
        let metrics = &self.worker.commit_metrics;
        let mut st = metrics.time(Stage::SlotWait, || lock(&slot.state));

        for attempt in 0..self.limits.max_publish_attempts.max(1) {
            if attempt > 0 {
                drop(st);
                backoff(attempt);
                st = lock(&slot.state);
            }
            // Establish ownership and a local copy of the committed head.
            if st.epoch.is_none() {
                // A copy loaded without ownership may predate the acquisition.
                st = self.hot_drain(&slot, st, key);
                let epoch = metrics.time(Stage::Acquire, || self.call(|b| b.acquire(key)))?;
                st.epoch = Some(epoch);
                if st.conn.is_some() {
                    let committed = st.committed;
                    if let HeadCheck::Changed(_) =
                        metrics.time(Stage::Head, || self.call(|b| b.turn_head(key, committed)))?
                    {
                        unload(&mut st, &slot.path);
                    }
                }
            } else if st.conn.is_some() && st.queue.is_empty() && !st.inflight {
                let committed = st.committed;
                if let HeadCheck::Changed(_) =
                    metrics.time(Stage::Head, || self.call(|b| b.turn_head(key, committed)))?
                {
                    unload(&mut st, &slot.path);
                }
            }
            if st.conn.is_none() {
                metrics.time(Stage::Head, || self.hot_load(&slot, &mut st, key, true))?;
            }

            let turn = Turn {
                key,
                prev: st.local,
                handler,
                limits: &self.limits,
                metrics,
            };
            let staged = metrics.time(Stage::LocalTransaction, || {
                stage(st.conn.as_mut().expect("loaded"), &turn)
            });
            match staged {
                // A failed stage rolled back its transaction.
                Err(e) => return Err(e),
                Ok(Staged::Idle) => {
                    // Nothing to publish means no publication will reveal a
                    // superseded owner. Confirm the head linearizably first.
                    st = self.hot_drain(&slot, st, key);
                    if st.conn.is_none() {
                        continue;
                    }
                    let committed = st.committed;
                    match self.call(|b| b.load_changed(key, committed))? {
                        HeadCheck::Unchanged => {
                            st.settled = true;
                            return Ok(TurnOut::Idle);
                        }
                        HeadCheck::Changed(_) => {
                            unload(&mut st, &slot.path);
                            continue;
                        }
                    }
                }
                Ok(Staged::Existing(receipt)) => {
                    if receipt.revision <= st.committed && !st.settled {
                        // The receipt may come from adopted state. Confirm it
                        // is committed before returning it.
                        st = self.hot_drain(&slot, st, key);
                        if st.conn.is_none() {
                            continue;
                        }
                        let committed = st.committed;
                        match self.call(|b| b.load_changed(key, committed))? {
                            HeadCheck::Unchanged => st.settled = true,
                            HeadCheck::Changed(_) => {
                                unload(&mut st, &slot.path);
                                continue;
                            }
                        }
                    }
                    if receipt.revision <= st.committed {
                        return Ok(TurnOut::Existing(receipt));
                    }
                    // The receipt belongs to a turn still in the pipeline.
                    let generation = st.generation;
                    st = self.hot_drain(&slot, st, key);
                    if st.generation == generation && st.committed >= receipt.revision {
                        return Ok(TurnOut::Existing(receipt));
                    }
                }
                Ok(Staged::Committed { receipt, hint }) => {
                    let captured = metrics.time(Stage::SnapshotRead, || {
                        let HotState { conn, capture, .. } = &mut *st;
                        capture
                            .as_mut()
                            .expect("capture opened with the database")
                            .capture(conn.as_ref().expect("loaded"))
                    });
                    let delta = match captured {
                        Ok(Some(delta)) => delta,
                        failure => {
                            // The local copy no longer matches what can be
                            // published. Let queued turns settle, then drop it.
                            st = self.hot_drain(&slot, st, key);
                            reset(&mut st, &slot.path);
                            slot.changed.notify_all();
                            return Err(match failure {
                                Err(e) => Error::Local(format!("page capture: {e}")),
                                _ => Error::Local("committed turn wrote no pages".into()),
                            });
                        }
                    };
                    metrics
                        .snapshot_read_bytes
                        .fetch_add(delta.content_bytes() as u64, Ordering::Relaxed);
                    debug_assert_eq!(receipt.revision, st.local + 1);
                    st.local = receipt.revision;
                    let id = (st.generation, receipt.revision);
                    st.queue.push(Queued {
                        revision: receipt.revision,
                        turn: TurnDelta { delta, due: hint },
                    });
                    let (next, outcome) = self.hot_outcome(&slot, st, key, id);
                    st = next;
                    match outcome {
                        Outcome::Committed => return Ok(TurnOut::Fresh(receipt)),
                        Outcome::Retry => {}
                        Outcome::Unknown(detail) => {
                            return Err(Error::Unconfirmed {
                                key: key.into(),
                                event_id: event_id.into(),
                                detail,
                            })
                        }
                    }
                }
            }
        }
        Err(Error::Contended { key: key.into() })
    }

    /// [`Runtime::read_published`] for delta backends: committed state only,
    /// read on the open database after a linearizable head check.
    pub(crate) fn hot_read<T>(
        &self,
        hot: &Hot,
        k: &ObjectKey,
        f: impl FnOnce(&Transaction<'_>, i64, Option<i64>) -> Result<T>,
    ) -> Result<Option<T>> {
        let key = k.as_str();
        let slot = hot.slot(key, &self.limits)?;
        let st = lock(&slot.state);
        let mut st = self.hot_drain(&slot, st, key);
        if st.conn.is_some() {
            let committed = st.committed;
            match self.call(|b| b.load_changed(key, committed))? {
                HeadCheck::Unchanged => st.settled = true,
                HeadCheck::Changed(_) => unload(&mut st, &slot.path),
            }
        }
        if st.conn.is_none() && !self.hot_load(&slot, &mut st, key, false)? {
            return Ok(None);
        }
        let (revision, due) = (st.committed, st.due);
        if revision == 0 {
            return Ok(None);
        }
        let conn = st.conn.as_mut().expect("loaded");
        let tx = conn.transaction()?;
        store::check_published(&tx, key, revision)?;
        f(&tx, revision, due).map(Some)
    }
}
