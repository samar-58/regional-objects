//! Trusted handler SDK and type registry.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rusqlite::Transaction;
use serde_json::{json, Value};

use crate::error::{Error, Result};

/// A trusted, deterministic, synchronous object type.
///
/// Each call runs inside the object's private SQLite write transaction. The
/// runtime owns tables prefixed `rt_`; a handler owns every other table and
/// creates its schema lazily (`CREATE TABLE IF NOT EXISTS`). Handlers must not
/// read clocks, randomness, network or files: time and identifiers arrive in
/// the command. Schedule future work with [`crate::alarms`].
///
/// - `apply` returning `Ok(reply)` commits all writes with an `applied`
///   receipt. `Err(message)` rolls them back and commits a `rejected` receipt
///   carrying `message`. A panic commits nothing.
/// - `inspect` produces the read view returned by `Runtime::inspect`. Its
///   transaction is rolled back.
/// - `pending` reports whether the object awaits an external driver. `Some`
///   puts the key in the published wake index (see [`crate::hint`]); the value
///   is stored with the object for diagnostics.
pub trait Handler: Send + Sync + 'static {
    fn apply(&self, tx: &Transaction<'_>, command: &Value) -> Result<Value, String>;
    fn inspect(&self, tx: &Transaction<'_>) -> Result<Value, String>;
    fn pending(&self, _tx: &Transaction<'_>) -> Result<Option<Value>, String> {
        Ok(None)
    }
    /// Gate for commands arriving through `send` (not alarm deliveries).
    /// `Err` refuses the command with `InvalidCommand` before anything is
    /// recorded. Use it to keep alarm-only commands internal.
    fn admit_external(&self, _command: &Value) -> Result<(), String> {
        Ok(())
    }
    /// Gate for commands arriving on public tenant ingress (such as the HTTP
    /// `/v1/{kind}/{name}/events` route).
    ///
    /// Fails closed by default so custom types cannot accidentally expose
    /// internal, operator or alarm commands over HTTP. Override this to
    /// allowlist public commands explicitly. Every public command also passes
    /// [`Handler::admit_external`].
    fn admit_public(&self, _command: &Value) -> Result<(), String> {
        Err("public ingress is not enabled for this object kind".into())
    }
}

pub type ApplyFn = fn(&Transaction<'_>, &Value) -> Result<Value, String>;
pub type InspectFn = fn(&Transaction<'_>) -> Result<Value, String>;
pub type PendingFn = fn(&Transaction<'_>) -> Result<Option<Value>, String>;
pub type AdmitFn = fn(&Value) -> Result<(), String>;

/// Adapts free functions such as `regional_agent::apply` / `inspect`.
#[derive(Clone, Copy)]
pub struct FnHandler {
    pub apply: ApplyFn,
    pub inspect: InspectFn,
    pub pending: Option<PendingFn>,
    pub admit_external: Option<AdmitFn>,
    pub admit_public: Option<AdmitFn>,
}

impl FnHandler {
    pub fn new(apply: ApplyFn, inspect: InspectFn) -> Self {
        Self {
            apply,
            inspect,
            pending: None,
            admit_external: None,
            admit_public: None,
        }
    }
    pub fn with_pending(mut self, pending: PendingFn) -> Self {
        self.pending = Some(pending);
        self
    }
    pub fn with_admit_external(mut self, admit_external: AdmitFn) -> Self {
        self.admit_external = Some(admit_external);
        self
    }
    pub fn with_admit_public(mut self, admit_public: AdmitFn) -> Self {
        self.admit_public = Some(admit_public);
        self
    }
}

impl Handler for FnHandler {
    fn apply(&self, tx: &Transaction<'_>, command: &Value) -> Result<Value, String> {
        (self.apply)(tx, command)
    }
    fn inspect(&self, tx: &Transaction<'_>) -> Result<Value, String> {
        (self.inspect)(tx)
    }
    fn pending(&self, tx: &Transaction<'_>) -> Result<Option<Value>, String> {
        match self.pending {
            Some(f) => f(tx),
            None => Ok(None),
        }
    }
    fn admit_external(&self, command: &Value) -> Result<(), String> {
        match self.admit_external {
            Some(f) => f(command),
            None => Ok(()),
        }
    }
    fn admit_public(&self, command: &Value) -> Result<(), String> {
        match self.admit_public {
            Some(f) => {
                f(command)?;
                self.admit_external(command)
            }
            None => Err("public ingress is not enabled for this object kind".into()),
        }
    }
}

/// Maps the `<type>` segment of a key to its handler.
#[derive(Clone, Default)]
pub struct Registry {
    types: BTreeMap<String, Arc<dyn Handler>>,
}

impl Registry {
    /// No types registered.
    pub fn empty() -> Self {
        Self::default()
    }

    /// `approval`, and `agent` when the `agent` feature is enabled.
    pub fn builtin() -> Self {
        let mut r = Self::empty();
        r.register("approval", crate::approval::Approval)
            .expect("valid builtin");
        #[cfg(feature = "agent")]
        r.register("agent", AgentHandler::regional())
            .expect("valid builtin");
        r
    }

    /// Register or replace a type. Names follow key segment rules.
    pub fn register(&mut self, type_name: &str, handler: impl Handler) -> Result<&mut Self> {
        crate::key::ObjectKey::parse(&format!("{type_name}/t/n"))?;
        self.types.insert(type_name.to_owned(), Arc::new(handler));
        Ok(self)
    }

    pub fn register_fns(
        &mut self,
        type_name: &str,
        apply: ApplyFn,
        inspect: InspectFn,
    ) -> Result<&mut Self> {
        self.register(type_name, FnHandler::new(apply, inspect))
    }

    pub fn get(&self, type_name: &str) -> Option<&Arc<dyn Handler>> {
        self.types.get(type_name)
    }

    pub fn types(&self) -> impl Iterator<Item = &str> {
        self.types.keys().map(String::as_str)
    }
}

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

#[cfg(feature = "agent")]
fn admit_regional_agent_public(command: &Value) -> Result<(), String> {
    if regional_agent::is_internal(command)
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

    #[cfg(feature = "agent")]
    pub fn regional() -> Self {
        Self::new(
            regional_agent::apply,
            regional_agent::inspect,
            Some(regional_agent::has_pending_cleanup),
        )
        .with_admit_public(admit_regional_agent_public)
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
        if command["op"] == "offline_expire" {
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

pub(crate) fn unknown_type(kind: &str) -> Error {
    Error::UnknownType(kind.to_owned())
}
