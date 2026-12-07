//! Memory held per open object on the hot owner path. Alone in its binary
//! because it reads SQLite's process-wide heap counter.
#![cfg(feature = "replicated-log")]

mod common;

use std::sync::Arc;

use common::config;
use regional_log::{MemReplica, Replica};
use regional_runtime::{LogBackend, Runtime, SqliteAuthority};
use serde_json::json;
use tempfile::tempdir;

fn sqlite_heap() -> i64 {
    // SAFETY: reads a global counter.
    unsafe { rusqlite::ffi::sqlite3_memory_used() }
}

/// Objects that stay open and keep growing must not keep growing in memory:
/// each open object's page cache, lookaside and statement cache are capped.
/// With SQLite's default lookaside and the old 256 KiB cache cap these
/// objects held about 409 KiB each.
#[test]
fn open_objects_stay_within_a_fixed_footprint() {
    const OBJECTS: usize = 32;
    const TURNS: usize = 60;
    let dir = tempdir().unwrap();
    let epochs = Arc::new(SqliteAuthority::open(&dir.path().join("epochs.sqlite"), 2).unwrap());
    let replicas = (0..3)
        .map(|_| Arc::new(MemReplica::new()) as Arc<dyn Replica>)
        .collect();
    let backend = Arc::new(LogBackend::new(epochs, replicas));
    let rt = Runtime::open_with_backend(backend, dir.path(), config()).unwrap();
    // Warm the shared parts (authority connections, template) first.
    rt.send(
        "approval/acme/warm",
        "w",
        json!({"type": "Request", "request_id": "w", "expires_at": 4_000_000_000i64}),
    )
    .unwrap();
    let before = sqlite_heap();
    let pad = "x".repeat(3000);
    let mut opened = before;
    for turn in 0..TURNS {
        for o in 0..OBJECTS {
            let key = format!("approval/acme/o{o}");
            let cmd = if turn % 2 == 0 {
                json!({"type": "Request", "request_id": format!("r{turn}"), "expires_at": 4_000_000_000i64, "payload": {"pad": pad}})
            } else {
                json!({"type": "Approve", "request_id": format!("r{}", turn - 1)})
            };
            rt.send(&key, &format!("e{turn}"), cmd).unwrap();
        }
        if turn == 0 {
            opened = sqlite_heap();
        }
    }
    let kib = |bytes: i64| bytes / OBJECTS as i64 / 1024;
    let (open, grown) = (kib(opened - before), kib(sqlite_heap() - opened));
    eprintln!("per object: {open} KiB when opened, {grown} KiB more after {TURNS} turns");
    // Each object's database is now far larger than its page cache.
    // Measured: about 132 + 35 KiB, against 164 + 245 KiB with SQLite's
    // default lookaside and the old 256 KiB page cache cap.
    assert!(open + grown < 220, "{open} + {grown} KiB per open object");
    assert!(grown < 100, "{grown} KiB growth per open object");
}
