//! Small results derived from one published snapshot. The slot owns the
//! lifetime and invalidates every entry together with the local revision.

use std::sync::{Arc, Weak};

use serde_json::Value;

use super::{Handler, Stored, Worker};

impl Worker {
    pub(super) fn remember<T>(&self, key: &str, rev: i64, query: &dyn CachedRead<T>, value: &T) {
        let slot = self
            .slots
            .try_lock()
            .ok()
            .and_then(|slots| slots.get(key).cloned());
        if let Some(slot) = slot {
            if let Ok(mut state) = slot.state.try_lock() {
                if state.rev == Some(rev) {
                    query.remember(&mut state.reads, value);
                }
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct ReadCache {
    inspection: Option<(Weak<dyn Handler>, Value)>,
    run: Option<(String, Value)>,
    receipt: Option<Stored>,
}

pub(crate) trait CachedRead<T> {
    fn lookup(&self, reads: &ReadCache) -> Option<T>;
    fn remember(&self, reads: &mut ReadCache, result: &T);
}

pub(super) struct Inspection<'a>(pub &'a Arc<dyn Handler>);

impl CachedRead<Value> for Inspection<'_> {
    fn lookup(&self, reads: &ReadCache) -> Option<Value> {
        // Runtime::open_with can share a worker across different registries.
        let (owner, value) = reads.inspection.as_ref()?;
        owner.ptr_eq(&Arc::downgrade(self.0)).then(|| value.clone())
    }

    fn remember(&self, reads: &mut ReadCache, value: &Value) {
        if remaining_budget(8 * 1024, value).is_some() {
            reads.inspection = Some((Arc::downgrade(self.0), value.clone()));
        }
    }
}

/// One agent run by ID. Clients poll this while a command executes.
pub(super) struct Run<'a>(pub &'a str);

impl CachedRead<Option<Value>> for Run<'_> {
    fn lookup(&self, reads: &ReadCache) -> Option<Option<Value>> {
        let (id, value) = reads.run.as_ref()?;
        (id == self.0).then(|| Some(value.clone()))
    }

    fn remember(&self, reads: &mut ReadCache, value: &Option<Value>) {
        if let Some(value) = value {
            if remaining_budget(8 * 1024, value).is_some() {
                reads.run = Some((self.0.to_owned(), value.clone()));
            }
        }
    }
}

pub(super) struct Receipt<'a>(pub &'a str);

impl CachedRead<Option<Stored>> for Receipt<'_> {
    fn lookup(&self, reads: &ReadCache) -> Option<Option<Stored>> {
        reads
            .receipt
            .as_ref()
            .filter(|r| r.event_id == self.0)
            .cloned()
            .map(Some)
    }

    fn remember(&self, reads: &mut ReadCache, receipt: &Option<Stored>) {
        if let Some(r) = receipt {
            if r.body.len() + r.event_id.len() + r.digest.len() + r.status.len() <= 4096 {
                reads.receipt = Some(r.clone());
            }
        }
    }
}

// Inspection results have no size limit. Charge strings and JSON nodes,
// including an allowance for each map's tree, before cloning. This also
// bounds the traversal of deep or very wide values on a miss.
fn remaining_budget(bytes: usize, value: &Value) -> Option<usize> {
    let bytes = bytes.checked_sub(size_of::<Value>())?;
    match value {
        Value::String(s) => bytes.checked_sub(s.len()),
        Value::Array(a) => a.iter().try_fold(bytes, remaining_budget),
        Value::Object(m) => m.iter().try_fold(bytes.checked_sub(512)?, |left, (k, v)| {
            remaining_budget(left.checked_sub(size_of::<String>() + k.len())?, v)
        }),
        _ => Some(bytes),
    }
}
