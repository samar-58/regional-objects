//! Agent-specific admission and dispatch rules for trusted object hosts.

use regional_handler::{AdmitFn, ApplyFn, Handler, InspectFn};
use rusqlite::Transaction;
use serde_json::{json, Value};
use std::collections::BTreeSet;

pub type CleanupFn = fn(&Transaction<'_>) -> Result<bool, String>;

/// Agent adapter: wraps agent `apply`/`inspect` functions and derives the
/// wake hint from the inspect view (`{"runs":[..], "calls":[..]}`).
///
/// An agent is *ready* when an active run has a `pending` call (claimable by
/// a driver) or the optional `cleanup` predicate reports outstanding sandbox
/// cleanup. `started` and `unknown` calls never make an agent ready: the
/// runtime does not re-dispatch in-flight work; they are listed in the hint
/// for operators.
#[derive(Clone, Copy)]
pub struct AgentHandler {
    pub apply: ApplyFn,
    pub inspect: InspectFn,
    pub cleanup: Option<CleanupFn>,
    pub admit_public: Option<AdmitFn>,
}

fn admit_regional_agent_public(command: &Value) -> Result<(), String> {
    if crate::is_internal(command)
        || command["tools"].as_array().is_some_and(|tools| {
            tools.iter().any(|t| {
                matches!(
                    t["op"].as_str(),
                    Some("import_archive" | "changes" | "read_blob" | "write_blob")
                )
            })
        })
    {
        return Err("internal command is not allowed on public ingress".into());
    }
    Ok(())
}

impl AgentHandler {
    pub fn new(apply: ApplyFn, inspect: InspectFn, cleanup: Option<CleanupFn>) -> Self {
        Self {
            apply,
            inspect,
            cleanup,
            admit_public: None,
        }
    }

    pub fn with_admit_public(mut self, admit_public: AdmitFn) -> Self {
        self.admit_public = Some(admit_public);
        self
    }

    pub fn regional() -> Self {
        Self::new(crate::apply, crate::inspect, None).with_admit_public(admit_regional_agent_public)
    }
}

/// Readiness summary from an agent inspect view; `None` when nothing is
/// claimable.
pub fn agent_readiness(view: &Value, cleanup: bool) -> Option<Value> {
    let mut active: BTreeSet<&str> = view["runs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|r| r["status"] == "active")
        .filter_map(|r| r["run_id"].as_str())
        .collect();
    let mut claimable = Vec::new();
    let mut started = Vec::new();
    let mut unknown = Vec::new();
    for c in view["calls"].as_array().into_iter().flatten() {
        let id = c["call_id"].clone();
        if c["status"] == "completed" {
            continue;
        }
        // Claims run in ledger order. An unresolved predecessor parks only its own run.
        let first = c["run_id"].as_str().is_some_and(|run| active.remove(run));
        match c["status"].as_str() {
            Some("pending") if first => claimable.push(id),
            Some("started") => started.push(id),
            Some("unknown") => unknown.push(id),
            _ => {}
        }
    }
    if claimable.is_empty() && !cleanup {
        return None;
    }
    Some(
        json!({"claimable": claimable, "cleanup": cleanup, "started": started, "unknown": unknown}),
    )
}

impl Handler for AgentHandler {
    fn admit_external(&self, command: &Value) -> Result<(), String> {
        if command["op"] == "offline_expire" || command["op"] == "expire_job" {
            return Err("only the scheduler can expire an offline attempt".into());
        }
        Ok(())
    }

    fn apply(&self, tx: &Transaction<'_>, command: &Value) -> Result<Value, String> {
        (self.apply)(tx, command)
    }
    fn inspect(&self, tx: &Transaction<'_>) -> Result<Value, String> {
        (self.inspect)(tx)
    }
    fn pending(&self, tx: &Transaction<'_>) -> Result<Option<Value>, String> {
        let cleanup = match self.cleanup {
            Some(f) => f(tx)?,
            None => false,
        };
        if std::ptr::fn_addr_eq(self.inspect, crate::inspect as InspectFn) {
            return crate::readiness(tx, cleanup);
        }
        let view = (self.inspect)(tx)?;
        Ok(agent_readiness(&view, cleanup))
    }
    fn admit_public(&self, command: &Value) -> Result<(), String> {
        match self.admit_public {
            Some(f) => f(command),
            None => Err("public ingress is not enabled for this agent handler".into()),
        }
    }
}
