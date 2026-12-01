//! Typed errors with a stable HTTP mapping.

use serde_json::{json, Value};
use std::fmt;

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Every runtime failure. `status()` gives the HTTP status, `code()` a stable
/// machine-readable code and `retryable()` whether resending the *same*
/// `event_id` and command is safe and may succeed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Key is not `<type>/<tenant>/<name>` with valid segments. 400.
    InvalidKey(String),
    /// Key prefix names no registered handler. 404.
    UnknownType(String),
    /// Event ID empty, too long, bad characters or reserved `rt:` prefix. 400.
    InvalidEventId(String),
    /// Command is not a JSON object, or a runtime argument is out of range. 400.
    InvalidCommand(String),
    /// Command, reply or object state exceeds a configured bound. 413.
    TooLarge {
        what: &'static str,
        limit: usize,
        actual: usize,
    },
    /// The event ID already committed with a different command digest. 409.
    EventConflict { key: String, event_id: String },
    /// The handler rejected the command. The rejection is durably recorded as
    /// the receipt for this event ID, so retries return the same error. 422.
    Rejected { message: String, receipt: Value },
    /// Admission bound reached (in-flight turns or per-key queue). 429.
    Overloaded(&'static str),
    /// Ownership or publication lost repeatedly to other writers. 503, retryable.
    Contended { key: String },
    /// Publication outcome unknown. The command may or may not have committed;
    /// resend the same event ID to learn the outcome. 503, retryable.
    Unconfirmed {
        key: String,
        event_id: String,
        detail: String,
    },
    /// Authority unavailable or busy before anything was staged. 503.
    Backend { retryable: bool, detail: String },
    /// Handler panicked or produced an unusable result. Nothing committed. 500.
    Handler(String),
    /// Published object failed an integrity check. 500.
    Corrupt(String),
    /// Local SQLite or filesystem failure on this worker. Nothing published. 500.
    Local(String),
}

impl Error {
    pub fn status(&self) -> u16 {
        match self {
            Error::InvalidKey(_) | Error::InvalidEventId(_) | Error::InvalidCommand(_) => 400,
            Error::UnknownType(_) => 404,
            Error::EventConflict { .. } => 409,
            Error::TooLarge { .. } => 413,
            Error::Rejected { .. } => 422,
            Error::Overloaded(_) => 429,
            Error::Contended { .. } | Error::Unconfirmed { .. } => 503,
            Error::Backend { retryable, .. } => {
                if *retryable {
                    503
                } else {
                    502
                }
            }
            Error::Handler(_) | Error::Corrupt(_) | Error::Local(_) => 500,
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Error::InvalidKey(_) => "invalid_key",
            Error::UnknownType(_) => "unknown_type",
            Error::InvalidEventId(_) => "invalid_event_id",
            Error::InvalidCommand(_) => "invalid_command",
            Error::TooLarge { .. } => "too_large",
            Error::EventConflict { .. } => "event_conflict",
            Error::Rejected { .. } => "rejected",
            Error::Overloaded(_) => "overloaded",
            Error::Contended { .. } => "contended",
            Error::Unconfirmed { .. } => "unconfirmed",
            Error::Backend { .. } => "backend_unavailable",
            Error::Handler(_) => "handler_failed",
            Error::Corrupt(_) => "corrupt",
            Error::Local(_) => "local_storage",
        }
    }

    pub fn retryable(&self) -> bool {
        match self {
            Error::Overloaded(_)
            | Error::Contended { .. }
            | Error::Unconfirmed { .. }
            | Error::Local(_) => true,
            Error::Backend { retryable, .. } => *retryable,
            _ => false,
        }
    }

    /// `{"error": code, "message": text, "retryable": bool}` plus the durable
    /// receipt for `Rejected`.
    pub fn to_json(&self) -> Value {
        let mut v = json!({"error": self.code(), "message": self.to_string(), "retryable": self.retryable()});
        if let Error::Rejected { receipt, .. } = self {
            v["receipt"] = receipt.clone();
        }
        v
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::InvalidKey(m) => write!(f, "invalid key: {m}"),
            Error::UnknownType(t) => write!(f, "no handler registered for type {t:?}"),
            Error::InvalidEventId(m) => write!(f, "invalid event id: {m}"),
            Error::InvalidCommand(m) => write!(f, "invalid command: {m}"),
            Error::TooLarge {
                what,
                limit,
                actual,
            } => {
                write!(f, "{what} is {actual} bytes, limit {limit}")
            }
            Error::EventConflict { key, event_id } => write!(
                f,
                "event {event_id:?} on {key:?} already committed with a different command"
            ),
            Error::Rejected { message, .. } => write!(f, "rejected: {message}"),
            Error::Overloaded(what) => write!(f, "overloaded: {what}"),
            Error::Contended { key } => write!(f, "lost ownership of {key:?} repeatedly; retry"),
            Error::Unconfirmed {
                key,
                event_id,
                detail,
            } => write!(
                f,
                "outcome of {event_id:?} on {key:?} unknown ({detail}); resend the same event id"
            ),
            Error::Backend { detail, .. } => write!(f, "authority: {detail}"),
            Error::Handler(m) => write!(f, "handler failed: {m}"),
            Error::Corrupt(m) => write!(f, "corrupt object: {m}"),
            Error::Local(m) => write!(f, "local storage: {m}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        Error::Local(e.to_string())
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Local(e.to_string())
    }
}
