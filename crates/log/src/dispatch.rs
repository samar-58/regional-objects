//! Bounded, per-replica-isolated worker dispatcher for replica RPCs.
//!
//! Replica calls run on long-lived worker threads instead of spawning one OS
//! thread per RPC. Each replica (identified by its [`Arc`] data pointer) has an
//! in-flight call cap; once reached, new calls to that replica fail fast with
//! [`ReplicaError::Unavailable`] (`"replica busy"`) so a blackholed replica can
//! never consume workers needed by healthy replicas.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use crate::replica::{Replica, ReplicaError};

/// Default cap on concurrent in-flight calls to any single replica. Every
/// object with a commit group in flight holds one call per replica, so the
/// cap must exceed the objects a process commits concurrently. It still
/// bounds the threads a hung replica can hold until transport timeouts
/// release them.
pub const DEFAULT_MAX_INFLIGHT_PER_REPLICA: usize = 256;

/// Default global cap on worker threads in a dispatcher (room for three
/// replicas at their caps).
pub const DEFAULT_MAX_THREADS: usize = 1024;

/// Default idle duration after which a parked worker thread exits.
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Snapshot of a [`Dispatcher`]'s worker pool and admission counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DispatcherStats {
    /// Worker threads currently alive (executing a call or parked idle).
    pub live_workers: usize,
    /// Worker threads currently parked waiting for work.
    pub idle_workers: usize,
    /// Peak `live_workers` observed since this dispatcher was created.
    pub peak_workers: usize,
    /// Total worker threads spawned by this dispatcher.
    pub total_spawned: u64,
    /// Total calls rejected immediately because a replica hit its in-flight cap.
    pub rejected_busy: u64,
}

/// Runs the replica call and returns the step that delivers its result. The
/// worker releases the call's slot between the two, so a caller that has its
/// reply never finds its own finished call still counted against the cap.
type JobFn = Box<dyn FnOnce(&dyn Replica) -> Deliver + Send + 'static>;
type Deliver = Box<dyn FnOnce() + Send + 'static>;

struct Job {
    replica_id: usize,
    lane: Option<u64>,
    replica: Arc<dyn Replica>,
    run: JobFn,
}

struct State {
    queue: VecDeque<Job>,
    /// Per-(replica_id, lane_id) FIFO queues for ordered calls. Presence of a
    /// key means one job for that `(replica_id, lane_id)` is currently active
    /// (in `queue` or running on a worker); later jobs wait in its deque until
    /// the active one finishes so calls from one leader to one replica cannot
    /// overtake each other.
    lanes: HashMap<(usize, u64), VecDeque<Job>>,
    in_flight: HashMap<usize, usize>,
    live_workers: usize,
    idle_workers: usize,
    peak_workers: usize,
    rejected_busy: u64,
    closed: bool,
}

struct Inner {
    max_per_replica: usize,
    max_threads: usize,
    idle_timeout: Option<Duration>,
    next_lane: AtomicU64,
    total_spawned: AtomicU64,
    state: Mutex<State>,
    cvar: Condvar,
}

/// Bounded worker pool for replica RPCs with per-replica in-flight isolation.
///
/// Workers are spawned lazily up to `max_threads` and reused across calls.
/// Each distinct `Arc<dyn Replica>` is capped at `max_in_flight_per_replica`
/// concurrent calls; excess calls fail fast with
/// `ReplicaError::Unavailable("replica busy")` instead of queuing behind a
/// stalled replica.
///
/// Dropping a `Dispatcher` wakes all idle workers so they exit promptly without
/// blocking on workers still executing stalled replica calls.
pub struct Dispatcher {
    inner: Arc<Inner>,
}

impl fmt::Debug for Dispatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Dispatcher")
            .field("max_per_replica", &self.inner.max_per_replica)
            .field("max_threads", &self.inner.max_threads)
            .field("stats", &self.stats())
            .finish()
    }
}

impl Default for Dispatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Dispatcher {
    fn drop(&mut self) {
        self.inner.close();
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn replica_id(replica: &Arc<dyn Replica>) -> usize {
    Arc::as_ptr(replica) as *const () as usize
}

fn release_replica_locked(state: &mut State, id: usize) {
    if let Some(count) = state.in_flight.get_mut(&id) {
        *count -= 1;
        if *count == 0 {
            state.in_flight.remove(&id);
        }
    }
}

impl Dispatcher {
    /// Process-wide shared dispatcher used by [`crate::Leader::recover`],
    /// [`crate::Leader::recover_with`], [`crate::committed_empty`], and
    /// [`fan_out`].
    pub fn global() -> &'static Arc<Dispatcher> {
        static GLOBAL: OnceLock<Arc<Dispatcher>> = OnceLock::new();
        GLOBAL.get_or_init(|| Arc::new(Dispatcher::new()))
    }

    /// Create an isolated dispatcher with the default limits
    /// ([`DEFAULT_MAX_INFLIGHT_PER_REPLICA`], [`DEFAULT_MAX_THREADS`],
    /// [`DEFAULT_IDLE_TIMEOUT`]).
    pub fn new() -> Self {
        Self::with_config(
            DEFAULT_MAX_INFLIGHT_PER_REPLICA,
            DEFAULT_MAX_THREADS,
            Some(DEFAULT_IDLE_TIMEOUT),
        )
    }

    /// Create an isolated dispatcher with custom per-replica and global thread
    /// caps. Values of `0` are clamped to `1`.
    ///
    /// For per-replica isolation to hold under `f` blackholed replicas, set
    /// `max_threads` strictly greater than `f * max_in_flight_per_replica`.
    pub fn with_limits(max_in_flight_per_replica: usize, max_threads: usize) -> Self {
        Self::with_config(
            max_in_flight_per_replica,
            max_threads,
            Some(DEFAULT_IDLE_TIMEOUT),
        )
    }

    /// Create an isolated dispatcher with full configuration control.
    pub fn with_config(
        max_in_flight_per_replica: usize,
        max_threads: usize,
        idle_timeout: Option<Duration>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                max_per_replica: max_in_flight_per_replica.max(1),
                max_threads: max_threads.max(1),
                idle_timeout,
                next_lane: AtomicU64::new(1),
                total_spawned: AtomicU64::new(0),
                state: Mutex::new(State {
                    queue: VecDeque::new(),
                    lanes: HashMap::new(),
                    in_flight: HashMap::new(),
                    live_workers: 0,
                    idle_workers: 0,
                    peak_workers: 0,
                    rejected_busy: 0,
                    closed: false,
                }),
                cvar: Condvar::new(),
            }),
        }
    }

    /// Allocate a fresh lane identifier for ordered per-replica submission via
    /// [`Dispatcher::submit_ordered`]. Calls sharing a `(replica, lane)` pair
    /// execute strictly in FIFO submission order while calls on different lanes
    /// or different replicas still run concurrently.
    pub fn next_lane(&self) -> u64 {
        self.inner.next_lane.fetch_add(1, Ordering::Relaxed)
    }

    pub fn max_in_flight_per_replica(&self) -> usize {
        self.inner.max_per_replica
    }

    pub fn max_threads(&self) -> usize {
        self.inner.max_threads
    }

    /// Current number of in-flight calls targeting `replica`.
    pub fn in_flight(&self, replica: &Arc<dyn Replica>) -> usize {
        let id = replica_id(replica);
        lock(&self.inner.state)
            .in_flight
            .get(&id)
            .copied()
            .unwrap_or(0)
    }

    /// Snapshot of current worker and rejection counters.
    pub fn stats(&self) -> DispatcherStats {
        let state = lock(&self.inner.state);
        DispatcherStats {
            live_workers: state.live_workers,
            idle_workers: state.idle_workers,
            peak_workers: state.peak_workers,
            total_spawned: self.inner.total_spawned.load(Ordering::Relaxed),
            rejected_busy: state.rejected_busy,
        }
    }

    /// Submit one replica call and deliver `(index, result)` to `tx`.
    ///
    /// Fails fast with `ReplicaError::Unavailable("replica busy")` when
    /// `replica` is already at its per-replica in-flight cap, or
    /// `ReplicaError::Unavailable("cannot spawn thread")` if the OS refuses to
    /// spawn a needed worker thread.
    pub fn submit<T, F>(
        &self,
        replica: &Arc<dyn Replica>,
        index: usize,
        tx: &mpsc::Sender<(usize, Result<T, ReplicaError>)>,
        f: F,
    ) where
        T: Send + 'static,
        F: FnOnce(&dyn Replica) -> Result<T, ReplicaError> + Send + 'static,
    {
        self.submit_inner(replica, None, index, tx, f);
    }

    /// Submit one replica call ordered within `(replica, lane)`: at most one
    /// call for the same `(replica, lane)` runs at a time, in FIFO submission
    /// order. Still counts against `replica`'s per-replica in-flight cap and
    /// fails fast with `"replica busy"` once that cap is reached.
    pub fn submit_ordered<T, F>(
        &self,
        replica: &Arc<dyn Replica>,
        lane: u64,
        index: usize,
        tx: &mpsc::Sender<(usize, Result<T, ReplicaError>)>,
        f: F,
    ) where
        T: Send + 'static,
        F: FnOnce(&dyn Replica) -> Result<T, ReplicaError> + Send + 'static,
    {
        self.submit_inner(replica, Some(lane), index, tx, f);
    }

    fn submit_inner<T, F>(
        &self,
        replica: &Arc<dyn Replica>,
        lane: Option<u64>,
        index: usize,
        tx: &mpsc::Sender<(usize, Result<T, ReplicaError>)>,
        f: F,
    ) where
        T: Send + 'static,
        F: FnOnce(&dyn Replica) -> Result<T, ReplicaError> + Send + 'static,
    {
        let id = replica_id(replica);
        let sender = tx.clone();
        let job = Job {
            replica_id: id,
            lane,
            replica: Arc::clone(replica),
            run: Box::new(move |r: &dyn Replica| {
                let result = f(r);
                Box::new(move || {
                    let _ = sender.send((index, result));
                })
            }),
        };

        enum Action {
            Queued,
            Notify,
            Spawn(Job),
            Reject(&'static str),
        }

        let action = {
            let mut state = lock(&self.inner.state);
            if state.closed {
                Action::Reject("dispatcher closed")
            } else {
                let count = state.in_flight.get(&id).copied().unwrap_or(0);
                if count >= self.inner.max_per_replica {
                    state.rejected_busy += 1;
                    Action::Reject("replica busy")
                } else {
                    *state.in_flight.entry(id).or_insert(0) += 1;
                    if let Some(lane_id) = lane {
                        if let Some(pending) = state.lanes.get_mut(&(id, lane_id)) {
                            pending.push_back(job);
                            Action::Queued
                        } else {
                            state.lanes.insert((id, lane_id), VecDeque::new());
                            if state.idle_workers > state.queue.len() {
                                state.queue.push_back(job);
                                Action::Notify
                            } else if state.live_workers < self.inner.max_threads {
                                state.live_workers += 1;
                                state.peak_workers = state.peak_workers.max(state.live_workers);
                                Action::Spawn(job)
                            } else {
                                state.queue.push_back(job);
                                Action::Notify
                            }
                        }
                    } else if state.idle_workers > state.queue.len() {
                        state.queue.push_back(job);
                        Action::Notify
                    } else if state.live_workers < self.inner.max_threads {
                        state.live_workers += 1;
                        state.peak_workers = state.peak_workers.max(state.live_workers);
                        Action::Spawn(job)
                    } else {
                        state.queue.push_back(job);
                        Action::Notify
                    }
                }
            }
        };

        match action {
            Action::Queued => {}
            Action::Notify => {
                self.inner.cvar.notify_one();
            }
            Action::Spawn(job) => {
                let inner = Arc::clone(&self.inner);
                let spawned = thread::Builder::new()
                    .name("regional-log-rpc".into())
                    .spawn(move || worker_main(inner, job));
                match spawned {
                    Ok(_) => {
                        self.inner.total_spawned.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(_) => {
                        // `replica: &Arc<dyn Replica>` is still borrowed by this
                        // call, so `id` cannot be reused before we release it.
                        let notify = {
                            let mut state = lock(&self.inner.state);
                            state.live_workers -= 1;
                            release_replica_locked(&mut state, id);
                            if let Some(lane_id) = lane {
                                promote_lane_locked(&mut state, id, lane_id)
                                    && state.idle_workers > 0
                            } else {
                                false
                            }
                        };
                        if notify {
                            self.inner.cvar.notify_one();
                        }
                        let _ = tx.send((
                            index,
                            Err(ReplicaError::Unavailable("cannot spawn thread".into())),
                        ));
                    }
                }
            }
            Action::Reject(reason) => {
                let _ = tx.send((index, Err(ReplicaError::Unavailable(reason.into()))));
            }
        }
    }

    /// Run `f` across `replicas` in parallel, returning `(replica_index, result)`
    /// entries as soon as `need` replicas succeed, all replicas answer, or
    /// `deadline` expires.
    pub fn fan_out<T, F>(
        &self,
        replicas: &[Arc<dyn Replica>],
        f: F,
        deadline: Instant,
        need: usize,
    ) -> Vec<(usize, Result<T, ReplicaError>)>
    where
        T: Send + 'static,
        F: Fn(&dyn Replica) -> Result<T, ReplicaError> + Send + Sync + 'static,
    {
        self.fan_out_with_grace(replicas, f, deadline, need, Duration::ZERO)
    }

    /// Run `f` across `replicas` in parallel. Once `need` replicas succeed,
    /// wait up to `grace` (bounded by `deadline`) for remaining replicas to
    /// answer before returning.
    pub fn fan_out_with_grace<T, F>(
        &self,
        replicas: &[Arc<dyn Replica>],
        f: F,
        deadline: Instant,
        need: usize,
        grace: Duration,
    ) -> Vec<(usize, Result<T, ReplicaError>)>
    where
        T: Send + 'static,
        F: Fn(&dyn Replica) -> Result<T, ReplicaError> + Send + Sync + 'static,
    {
        let n = replicas.len();
        if n == 0 || (need == 0 && grace.is_zero()) {
            return Vec::new();
        }
        let f = Arc::new(f);
        let (tx, rx) = mpsc::channel();
        for (i, r) in replicas.iter().enumerate() {
            let f = Arc::clone(&f);
            self.submit(r, i, &tx, move |replica| f(replica));
        }
        drop(tx);

        let mut effective_deadline = if need == 0 {
            deadline.min(Instant::now() + grace)
        } else {
            deadline
        };
        let mut replies = Vec::with_capacity(n);
        let mut ok_count = 0;
        for _ in 0..n {
            let wait = effective_deadline.saturating_duration_since(Instant::now());
            let Ok((i, res)) = rx.recv_timeout(wait) else {
                break;
            };
            let is_ok = res.is_ok();
            replies.push((i, res));
            if is_ok {
                ok_count += 1;
                if ok_count == need {
                    if grace.is_zero() {
                        break;
                    }
                    effective_deadline = effective_deadline.min(Instant::now() + grace);
                }
            }
        }
        replies
    }
}

/// Run `f` across `replicas` in parallel through [`Dispatcher::global()`],
/// returning once `need` replicas succeed, all answer, or `deadline` expires.
pub fn fan_out<T, F>(
    replicas: &[Arc<dyn Replica>],
    f: F,
    deadline: Instant,
    need: usize,
) -> Vec<(usize, Result<T, ReplicaError>)>
where
    T: Send + 'static,
    F: Fn(&dyn Replica) -> Result<T, ReplicaError> + Send + Sync + 'static,
{
    Dispatcher::global().fan_out(replicas, f, deadline, need)
}

/// Run `f` across `replicas` in parallel through [`Dispatcher::global()`].
/// Once `need` replicas succeed, waits up to `grace` (bounded by `deadline`)
/// for remaining replicas to answer before returning.
pub fn fan_out_with_grace<T, F>(
    replicas: &[Arc<dyn Replica>],
    f: F,
    deadline: Instant,
    need: usize,
    grace: Duration,
) -> Vec<(usize, Result<T, ReplicaError>)>
where
    T: Send + 'static,
    F: Fn(&dyn Replica) -> Result<T, ReplicaError> + Send + Sync + 'static,
{
    Dispatcher::global().fan_out_with_grace(replicas, f, deadline, need, grace)
}

fn promote_lane_locked(state: &mut State, replica_id: usize, lane_id: u64) -> bool {
    if let Some(pending) = state.lanes.get_mut(&(replica_id, lane_id)) {
        if let Some(next_job) = pending.pop_front() {
            state.queue.push_back(next_job);
            return true;
        }
        state.lanes.remove(&(replica_id, lane_id));
    }
    false
}

impl Inner {
    fn close(&self) {
        let mut abandoned: Vec<Job> = Vec::new();
        {
            let mut state = lock(&self.state);
            state.closed = true;
            abandoned.extend(state.queue.drain(..));
            for pending in state.lanes.values_mut() {
                abandoned.extend(pending.drain(..));
            }
            state.lanes.clear();
            for job in &abandoned {
                release_replica_locked(&mut state, job.replica_id);
            }
        }
        self.cvar.notify_all();
        // Drop abandoned jobs outside the mutex so `Arc<dyn Replica>` drops
        // happen after `in_flight` was decremented and without holding the lock.
        drop(abandoned);
    }

    fn release_and_try_pop(&self, replica_id: usize, lane: Option<u64>) -> Option<Job> {
        let mut state = lock(&self.state);
        release_replica_locked(&mut state, replica_id);
        if let Some(lane_id) = lane {
            promote_lane_locked(&mut state, replica_id, lane_id);
        }
        state.queue.pop_front()
    }

    fn wait_for_job(&self) -> Option<Job> {
        let mut state = lock(&self.state);
        if let Some(job) = state.queue.pop_front() {
            return Some(job);
        }
        if state.closed {
            state.live_workers -= 1;
            return None;
        }
        state.idle_workers += 1;
        let deadline = self.idle_timeout.map(|d| Instant::now() + d);
        loop {
            if let Some(job) = state.queue.pop_front() {
                state.idle_workers -= 1;
                return Some(job);
            }
            if state.closed {
                state.idle_workers -= 1;
                state.live_workers -= 1;
                return None;
            }
            match deadline {
                Some(dl) => {
                    let rem = dl.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        state.idle_workers -= 1;
                        state.live_workers -= 1;
                        return None;
                    }
                    let (guard, timeout) = self
                        .cvar
                        .wait_timeout(state, rem)
                        .unwrap_or_else(|e| e.into_inner());
                    state = guard;
                    if timeout.timed_out() && state.queue.is_empty() {
                        state.idle_workers -= 1;
                        state.live_workers -= 1;
                        return None;
                    }
                }
                None => {
                    state = self.cvar.wait(state).unwrap_or_else(|e| e.into_inner());
                }
            }
        }
    }
}

struct WorkerPanicGuard<'a> {
    inner: &'a Arc<Inner>,
    replica_id: usize,
    lane: Option<u64>,
    active: bool,
}

impl Drop for WorkerPanicGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let replacement = {
            let mut state = lock(&self.inner.state);
            release_replica_locked(&mut state, self.replica_id);
            if let Some(lane_id) = self.lane {
                promote_lane_locked(&mut state, self.replica_id, lane_id);
            }
            state.live_workers -= 1;
            if !state.closed
                && !state.queue.is_empty()
                && state.idle_workers == 0
                && state.live_workers < self.inner.max_threads
            {
                let job = state.queue.pop_front();
                if job.is_some() {
                    state.live_workers += 1;
                    state.peak_workers = state.peak_workers.max(state.live_workers);
                }
                job
            } else {
                None
            }
        };
        if let Some(job) = replacement {
            let inner = Arc::clone(self.inner);
            let backup_id = job.replica_id;
            let backup_lane = job.lane;
            let backup_replica = Arc::clone(&job.replica);
            match thread::Builder::new()
                .name("regional-log-rpc".into())
                .spawn(move || worker_main(inner, job))
            {
                Ok(_) => {
                    self.inner.total_spawned.fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => {
                    let mut state = lock(&self.inner.state);
                    state.live_workers -= 1;
                    release_replica_locked(&mut state, backup_id);
                    if let Some(lane_id) = backup_lane {
                        promote_lane_locked(&mut state, backup_id, lane_id);
                    }
                    drop(state);
                    drop(backup_replica);
                }
            }
        }
    }
}

fn worker_main(inner: Arc<Inner>, first_job: Job) {
    let mut next_job = Some(first_job);
    while let Some(job) = next_job {
        // Keep `replica` declared BEFORE `guard` so on panic `guard` drops
        // first (releasing `in_flight[replica_id]` while `replica` is still
        // alive) and `replica` drops second.
        let replica = job.replica;
        let replica_id = job.replica_id;
        let lane = job.lane;
        let mut guard = WorkerPanicGuard {
            inner: &inner,
            replica_id,
            lane,
            active: true,
        };
        let deliver = (job.run)(replica.as_ref());
        guard.active = false;
        // Release the per-replica slot while `replica` is still alive, and
        // before the reply is visible, then drop `replica` outside the lock so
        // idle workers never retain it.
        next_job = inner.release_and_try_pop(replica_id, lane);
        deliver();
        drop(replica);
        if next_job.is_none() {
            next_job = inner.wait_for_job();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entry::{Epoch, Seq, Stored};
    use crate::replica::{AppendReply, AppendRequest, MemReplica, SealReply};

    struct Gate {
        released: Mutex<bool>,
        cvar: Condvar,
    }

    impl Gate {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                released: Mutex::new(false),
                cvar: Condvar::new(),
            })
        }

        fn wait(&self) {
            let mut released = lock(&self.released);
            while !*released {
                released = self.cvar.wait(released).unwrap_or_else(|e| e.into_inner());
            }
        }

        fn release(&self) {
            *lock(&self.released) = true;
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

    /// A worker sends its reply before it parks. Wait until only `busy` workers
    /// are off the idle list, so the next call reuses one instead of spawning.
    fn wait_until_parked(d: &Dispatcher, busy: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let stats = d.stats();
            if stats.live_workers - stats.idle_workers == busy {
                return;
            }
            assert!(Instant::now() < deadline, "workers never parked: {stats:?}");
            thread::yield_now();
        }
    }

    #[test]
    fn reuses_workers_across_many_calls() {
        let d = Dispatcher::with_limits(8, 32);
        let reps: Vec<Arc<dyn Replica>> = (0..3)
            .map(|_| Arc::new(MemReplica::new()) as Arc<dyn Replica>)
            .collect();
        for _ in 0..500 {
            let replies = d.fan_out(
                &reps,
                |r| r.seal("k", 1),
                Instant::now() + Duration::from_secs(2),
                3,
            );
            assert_eq!(replies.len(), 3);
            assert!(replies.iter().all(|(_, res)| res.is_ok()));
            wait_until_parked(&d, 0);
        }
        let stats = d.stats();
        assert!(
            stats.total_spawned <= 6,
            "expected worker reuse across 1500 calls, spawned {}",
            stats.total_spawned
        );
        assert!(stats.peak_workers <= 6);
        assert_eq!(stats.rejected_busy, 0);
        for r in &reps {
            assert_eq!(d.in_flight(r), 0);
        }
    }

    #[test]
    fn per_replica_cap_fails_fast_and_isolates_healthy_replicas() {
        let gate = Gate::new();
        let _release = ReleaseOnDrop(Arc::clone(&gate));
        let d = Dispatcher::with_limits(4, 16);
        let hung: Arc<dyn Replica> = Arc::new(Blackhole {
            gate: Arc::clone(&gate),
        });
        let healthy: Arc<dyn Replica> = Arc::new(MemReplica::new());

        // Saturate the hung replica's cap of 4 in-flight calls.
        let (tx, rx) = mpsc::channel();
        for i in 0..4 {
            d.submit(&hung, i, &tx, |r| r.seal("k", 1));
        }
        assert_eq!(d.in_flight(&hung), 4);

        // Next call to the hung replica fails fast with "replica busy".
        let start = Instant::now();
        d.submit(&hung, 99, &tx, |r| r.seal("k", 1));
        let (idx, res) = rx.recv_timeout(Duration::from_millis(200)).unwrap();
        assert_eq!(idx, 99);
        assert_eq!(res, Err(ReplicaError::Unavailable("replica busy".into())));
        assert!(start.elapsed() < Duration::from_millis(100));
        assert_eq!(d.stats().rejected_busy, 1);

        // Meanwhile, the healthy replica executes immediately on its own worker.
        let (htx, hrx) = mpsc::channel();
        for i in 0..100 {
            d.submit(&healthy, i, &htx, |r| r.seal("k", 1));
            let (got, res) = hrx.recv_timeout(Duration::from_secs(1)).unwrap();
            assert_eq!(got, i);
            assert!(res.is_ok());
            // The four hung calls keep their workers.
            wait_until_parked(&d, 4);
        }
        let stats = d.stats();
        assert!(
            stats.live_workers <= 8,
            "live_workers={}",
            stats.live_workers
        );
        assert!(stats.total_spawned <= 8, "spawned={}", stats.total_spawned);

        // Release blocked workers and confirm in-flight drains back to zero.
        gate.release();
        for _ in 0..4 {
            let _ = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        }
        // Wait briefly for workers to release their permits after sending.
        let deadline = Instant::now() + Duration::from_secs(1);
        while d.in_flight(&hung) > 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(d.in_flight(&hung), 0);
    }

    #[test]
    fn zst_replicas_have_distinct_identities() {
        struct ZstHang;
        impl Replica for ZstHang {
            fn seal(&self, _: &str, _: Epoch) -> Result<SealReply, ReplicaError> {
                Ok(SealReply::Sealed {
                    promised: 1,
                    last: None,
                    base: None,
                })
            }
            fn append(&self, _: &str, _: &AppendRequest) -> Result<AppendReply, ReplicaError> {
                unreachable!()
            }
            fn read(&self, _: &str, _: Seq, _: usize) -> Result<Vec<Stored>, ReplicaError> {
                unreachable!()
            }
            fn due(&self, _: i64, _: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
                unreachable!()
            }
        }
        let a: Arc<dyn Replica> = Arc::new(ZstHang);
        let b: Arc<dyn Replica> = Arc::new(ZstHang);
        assert_ne!(replica_id(&a), replica_id(&b));
        assert_eq!(replica_id(&a), replica_id(&Arc::clone(&a)));
    }

    #[test]
    fn fan_out_with_grace_collects_slower_straggler() {
        struct Slow {
            inner: MemReplica,
            delay: Duration,
        }
        impl Replica for Slow {
            fn seal(&self, k: &str, e: Epoch) -> Result<SealReply, ReplicaError> {
                thread::sleep(self.delay);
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
        }

        let d = Dispatcher::with_limits(8, 16);
        let reps: Vec<Arc<dyn Replica>> = vec![
            Arc::new(MemReplica::new()),
            Arc::new(MemReplica::new()),
            Arc::new(Slow {
                inner: MemReplica::new(),
                delay: Duration::from_millis(15),
            }),
        ];
        // Without grace: stops at need=2 quickly.
        let fast = d.fan_out(
            &reps,
            |r| r.seal("k", 1),
            Instant::now() + Duration::from_secs(1),
            2,
        );
        assert_eq!(fast.len(), 2);

        // With 100ms grace: collects all 3.
        let all = d.fan_out_with_grace(
            &reps,
            |r| r.seal("k", 2),
            Instant::now() + Duration::from_secs(1),
            2,
            Duration::from_millis(100),
        );
        assert_eq!(all.len(), 3);
    }

    #[test]
    fn idle_workers_exit_after_idle_timeout() {
        let d = Dispatcher::with_config(4, 8, Some(Duration::from_millis(30)));
        let reps: Vec<Arc<dyn Replica>> = vec![Arc::new(MemReplica::new())];
        let res = d.fan_out(
            &reps,
            |r| r.seal("k", 1),
            Instant::now() + Duration::from_secs(1),
            1,
        );
        assert_eq!(res.len(), 1);
        assert!(d.stats().live_workers >= 1);

        let deadline = Instant::now() + Duration::from_secs(1);
        while d.stats().live_workers > 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(d.stats().live_workers, 0);
    }

    #[test]
    fn panicking_replica_does_not_leak_permit_or_worker_slot() {
        struct PanicOnce;
        impl Replica for PanicOnce {
            fn seal(&self, _: &str, _: Epoch) -> Result<SealReply, ReplicaError> {
                panic!("boom");
            }
            fn append(&self, _: &str, _: &AppendRequest) -> Result<AppendReply, ReplicaError> {
                unreachable!()
            }
            fn read(&self, _: &str, _: Seq, _: usize) -> Result<Vec<Stored>, ReplicaError> {
                unreachable!()
            }
            fn due(&self, _: i64, _: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
                unreachable!()
            }
        }

        let d = Dispatcher::with_limits(1, 2);
        let bad: Arc<dyn Replica> = Arc::new(PanicOnce);
        let good: Arc<dyn Replica> = Arc::new(MemReplica::new());
        let (tx, rx) = mpsc::channel();
        d.submit(&bad, 0, &tx, |r| r.seal("k", 1));
        drop(tx);
        // Channel closes when the panicking worker drops its sender.
        assert!(rx.recv_timeout(Duration::from_secs(2)).is_err());

        let deadline = Instant::now() + Duration::from_secs(1);
        while (d.in_flight(&bad) > 0 || d.stats().live_workers > 0) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(d.in_flight(&bad), 0);
        assert_eq!(d.stats().live_workers, 0);

        // Pool remains completely functional.
        let out = d.fan_out(
            &[good],
            |r| r.seal("k", 1),
            Instant::now() + Duration::from_secs(1),
            1,
        );
        assert_eq!(out.len(), 1);
        assert!(out[0].1.is_ok());
    }

    #[test]
    fn ordered_lane_preserves_fifo_and_different_lanes_run_concurrently() {
        use std::sync::Barrier;

        let d = Dispatcher::with_limits(64, 16);
        let rep: Arc<dyn Replica> = Arc::new(MemReplica::new());
        let lane = d.next_lane();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (tx, rx) = mpsc::channel();
        for seq in 0..32usize {
            let seen = Arc::clone(&seen);
            d.submit_ordered(&rep, lane, seq, &tx, move |_| {
                if seq == 0 {
                    thread::sleep(Duration::from_millis(15));
                }
                seen.lock().unwrap().push(seq);
                Ok(seq)
            });
        }
        for _ in 0..32 {
            rx.recv_timeout(Duration::from_secs(2)).unwrap().1.unwrap();
        }
        assert_eq!(*seen.lock().unwrap(), (0..32).collect::<Vec<_>>());

        // Two different lanes targeting the same replica execute concurrently.
        let lane_a = d.next_lane();
        let lane_b = d.next_lane();
        let barrier = Arc::new(Barrier::new(2));
        let (btx, brx) = mpsc::channel();
        for (idx, l) in [(0, lane_a), (1, lane_b)] {
            let barrier = Arc::clone(&barrier);
            d.submit_ordered(&rep, l, idx, &btx, move |_| {
                barrier.wait();
                Ok(())
            });
        }
        for _ in 0..2 {
            brx.recv_timeout(Duration::from_secs(2)).unwrap().1.unwrap();
        }
    }
}
