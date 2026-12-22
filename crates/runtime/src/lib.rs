//! Beta durable object engine.
//!
//! Each object (`<type>/<tenant>/<name>`) is a private SQLite database. A turn
//! restores the published head locally, runs one trusted handler call inside
//! a write transaction together with its receipt, alarm and wake-hint
//! changes, then publishes the whole file through a fenced conditional
//! update on a [`Backend`]. A result is returned only after publication, so
//! every acknowledged receipt survives worker loss; anything staged but not
//! published is discarded and re-executed on retry.
//!
//! See `README.md` for the exact ingress ABI.

pub mod alarms;
mod backend;
mod commit_metrics;
mod error;
mod handler;
pub mod hint;
#[cfg(feature = "replicated-log")]
mod hot;
mod key;
#[cfg(feature = "replicated-log")]
mod log_backend;
mod runtime;
mod store;
mod warm;

#[cfg(feature = "regional-store")]
pub use backend::RegionalStoreBackend;
pub use backend::{Backend, BackendError, BackendResult, Head, HeadCheck, SqliteAuthority};
#[cfg(feature = "replicated-log")]
pub use backend::{DeltaBackend, TurnDelta};
pub use commit_metrics::{CommitMetricsSnapshot, CommitStageMetrics, COMMIT_STAGE_BOUNDS_NS};
pub use error::{Error, Result};
pub use handler::Registry;
pub use key::{validate_event_id, ObjectKey, MAX_EVENT_ID, RESERVED_EVENT_PREFIX};
#[cfg(feature = "replicated-log")]
pub use log_backend::LogBackend;
#[cfg(feature = "agent")]
pub use regional_agent::handler::{agent_readiness, AgentHandler, CleanupFn};
#[cfg(feature = "approval")]
pub use regional_approval::Approval;
pub use regional_handler::{AdmitFn, ApplyFn, FnHandler, Handler, InspectFn, PendingFn};
pub use runtime::{Config, Limits, PublishedInspection, Runtime, TickReport};
pub use store::{OBJECT_FORMAT, RECEIPT_FORMAT};
