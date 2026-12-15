//! Transactional interface for trusted object types.

pub mod alarms;

use rusqlite::Transaction;
use serde_json::Value;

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
///   transaction is rolled back. The runtime may reuse a successful view
///   for the same handler instance and published revision.
/// - `pending` reports whether the object awaits an external driver. `Some`
///   puts the key in the published wake index; the value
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

/// Adapts free functions to the handler interface.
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
