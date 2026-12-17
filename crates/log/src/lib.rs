//! Replicated per-object commit log.
//!
//! Each object owns an ordered log of entries. A turn's entry carries the
//! SQLite pages the turn changed. An entry is committed once a majority of
//! replicas have durably stored it with a matching hash chain, and only then
//! may the owner acknowledge the turn. Ownership is fenced by epoch: a new
//! owner seals a majority at a higher epoch, adopts the most up-to-date log it
//! finds there, and commits an `EpochStart` entry before serving. The rules
//! follow Raft's log replication with leader election replaced by an external
//! epoch source. See `README.md` for the full contract.

mod dispatch;
mod entry;
mod leader;
#[cfg(feature = "sqlite")]
mod mem_vfs;
mod pages;
mod replica;
#[cfg(feature = "sqlite")]
mod wal;

pub use dispatch::{
    fan_out, fan_out_with_grace, Dispatcher, DispatcherStats, DEFAULT_IDLE_TIMEOUT,
    DEFAULT_MAX_INFLIGHT_PER_REPLICA, DEFAULT_MAX_THREADS,
};
pub use entry::{
    base_digest, chain, chain_encoded, Base, CodecError, Entry, Epoch, Hash, LogPos, PageDelta,
    Payload, Seq, Stored,
};
pub use leader::{
    committed_empty, committed_empty_with_dispatcher, quorum, Leader, LeaderError,
    DEFAULT_RETAIN_FLOOR_BYTES, DEFAULT_RETAIN_WINDOW,
};
#[cfg(feature = "sqlite")]
pub use mem_vfs::{open_mem_object_db, MemCapture};
pub use pages::{apply_delta, apply_to_file, fold_base, materialize};
pub use replica::{
    last_turn_due, last_turn_due_with_base, plan_append, plan_install, plan_seal,
    stored_delta_bytes, AppendPlan, AppendReply, AppendRequest, InstallAction, InstallPlan,
    InstallReply, InstallRequest, KeyHint, KeyMeta, MemReplica, Replica, ReplicaError, SealPlan,
    SealReply, DEFAULT_COMPACT_BYTES, DEFAULT_COMPACT_ENTRIES,
};
#[cfg(feature = "sqlite")]
pub use wal::{capture, open_object_db, restore_object_db, CaptureError, WalCapture};
