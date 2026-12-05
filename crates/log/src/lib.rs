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

mod entry;
mod leader;
mod pages;
mod replica;
#[cfg(feature = "sqlite")]
mod wal;

pub use entry::{chain, CodecError, Entry, Epoch, Hash, LogPos, PageDelta, Payload, Seq, Stored};
pub use leader::{committed_empty, quorum, Leader, LeaderError};
pub use pages::{apply_delta, apply_to_file, materialize};
pub use replica::{
    last_turn_due, plan_append, plan_seal, AppendPlan, AppendReply, AppendRequest, KeyHint,
    KeyMeta, MemReplica, Replica, ReplicaError, SealPlan, SealReply,
};
#[cfg(feature = "sqlite")]
pub use wal::{capture, open_object_db, restore_object_db, CaptureError};
