//! Authority-level tracing. The runtime calls its `Backend` synchronously on
//! the caller's thread, so a thread-local tag set around each runtime call
//! attributes every authority operation, its latency and its snapshot bytes
//! to the turn type that caused it.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use regional_runtime::{Backend, BackendError, BackendResult, Head, HeadCheck};

thread_local! {
    static TAG: Cell<&'static str> = const { Cell::new("untagged") };
}

pub fn set_tag(tag: &'static str) -> &'static str {
    TAG.with(|t| t.replace(tag))
}

pub fn tagged<T>(tag: &'static str, f: impl FnOnce() -> T) -> T {
    let old = set_tag(tag);
    let out = f();
    set_tag(old);
    out
}

#[derive(Default, Clone)]
pub struct OpStats {
    pub calls: u64,
    pub micros: Vec<u32>,
    /// Snapshot bytes uploaded (publish) or downloaded (load / changed head).
    pub bytes: u64,
    /// publish returned false (stale epoch or revision).
    pub rejected: u64,
    pub busy: u64,
    pub unavailable: u64,
    pub invalid: u64,
    /// load_changed answered Unchanged (no snapshot transfer).
    pub unchanged: u64,
}

/// (tag, method) -> stats.
pub type Trace = BTreeMap<(&'static str, &'static str), OpStats>;

pub struct Traced {
    inner: Arc<dyn Backend>,
    pub trace: Arc<Mutex<Trace>>,
}

impl Traced {
    pub fn new(inner: Arc<dyn Backend>, trace: Arc<Mutex<Trace>>) -> Self {
        Self { inner, trace }
    }

    fn rec<T>(
        &self,
        method: &'static str,
        start: Instant,
        bytes: u64,
        r: &BackendResult<T>,
        extra: impl FnOnce(&mut OpStats),
    ) {
        let tag = TAG.with(|t| t.get());
        let mut t = self.trace.lock().unwrap();
        let s = t.entry((tag, method)).or_default();
        s.calls += 1;
        s.micros
            .push(start.elapsed().as_micros().min(u32::MAX as u128) as u32);
        match r {
            Ok(_) => s.bytes += bytes,
            Err(BackendError::Busy(_)) => s.busy += 1,
            Err(BackendError::Unavailable(_)) => s.unavailable += 1,
            Err(BackendError::Invalid(_)) => s.invalid += 1,
        }
        extra(s);
    }
}

impl Backend for Traced {
    fn acquire(&self, key: &str) -> BackendResult<i64> {
        let start = Instant::now();
        let r = self.inner.acquire(key);
        self.rec("acquire", start, 0, &r, |_| ());
        r
    }
    fn load(&self, key: &str) -> BackendResult<Option<Head>> {
        let start = Instant::now();
        let r = self.inner.load(key);
        let bytes = match &r {
            Ok(Some(h)) => h.1.len() as u64,
            _ => 0,
        };
        self.rec("load", start, bytes, &r, |_| ());
        r
    }
    fn load_changed(&self, key: &str, cached: i64) -> BackendResult<HeadCheck> {
        let start = Instant::now();
        let r = self.inner.load_changed(key, cached);
        let (bytes, unchanged) = match &r {
            Ok(HeadCheck::Changed(Some(h))) => (h.1.len() as u64, false),
            Ok(HeadCheck::Unchanged) => (0, true),
            _ => (0, false),
        };
        self.rec("load_changed", start, bytes, &r, |s| {
            s.unchanged += unchanged as u64
        });
        r
    }
    fn publish(
        &self,
        key: &str,
        epoch: i64,
        previous: i64,
        snapshot: &[u8],
        due: Option<i64>,
        op_id: &str,
    ) -> BackendResult<bool> {
        let start = Instant::now();
        let r = self
            .inner
            .publish(key, epoch, previous, snapshot, due, op_id);
        let rejected = matches!(r, Ok(false));
        self.rec("publish", start, snapshot.len() as u64, &r, |s| {
            s.rejected += rejected as u64
        });
        r
    }
    fn due_keys(&self, now: i64) -> BackendResult<Vec<String>> {
        let start = Instant::now();
        let r = self.inner.due_keys(now);
        self.rec("due_keys", start, 0, &r, |_| ());
        r
    }
}
