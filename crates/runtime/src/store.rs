//! Object-local SQLite: runtime schema, receipts and the staged turn.

use std::fs;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};

use ring::digest::{digest as sha256, SHA256};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};

use crate::alarms;
use crate::commit_metrics::{CommitMetrics, Stage};
use crate::error::{Error, Result};
use crate::handler::Handler;
use crate::hint;
use crate::Limits;

/// Object database format written into `rt_meta.format`.
pub const OBJECT_FORMAT: i64 = 1;
/// Receipt JSON format, reported as `receipt.format`.
pub const RECEIPT_FORMAT: i64 = 1;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS rt_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    format INTEGER NOT NULL,
    key TEXT NOT NULL,
    revision INTEGER NOT NULL,
    pending TEXT
) STRICT;
CREATE TABLE IF NOT EXISTS rt_receipts (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    digest TEXT NOT NULL,
    revision INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('applied', 'rejected')),
    body TEXT NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS rt_receipts_revision ON rt_receipts(revision);
CREATE TABLE IF NOT EXISTS rt_alarms (
    name TEXT PRIMARY KEY NOT NULL,
    due INTEGER NOT NULL,
    command TEXT NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS rt_alarms_due ON rt_alarms(due, name);
";

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub(crate) fn digest(command: &Value) -> String {
    // serde_json's default map is ordered, so this is canonical.
    hex(command.to_string().as_bytes())
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    encode_hex(sha256(&SHA256, bytes).as_ref())
}

/// Run one of the runtime's fixed statements through the connection's
/// prepared-statement cache. The hot owner path keeps each object's
/// connection open across turns, so the runtime's own SQL is parsed once per
/// connection instead of on every turn. On a per-turn connection (v1) the
/// cache simply dies with the connection.
fn exec<P: rusqlite::Params>(conn: &Connection, sql: &str, params: P) -> rusqlite::Result<usize> {
    conn.prepare_cached(sql)?.execute(params)
}

/// As [`exec`], for a statement returning one row.
fn row<T, P: rusqlite::Params>(
    conn: &Connection,
    sql: &str,
    params: P,
    f: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    conn.prepare_cached(sql)?.query_row(params, f)
}

/// SQLite page cache per open cached object, in KiB. Keeps each connection's
/// cache within SQLite's initial allocation block (~86 KiB at 4 KiB pages).
const CACHE_KIB: i64 = 80;
/// Lookaside allocator per open cached object: 12 x 1,200-byte slots (~14 KiB).
const LOOKASIDE_SLOT: i32 = 1200;
const LOOKASIDE_SLOTS: i32 = 12;

/// Per-connection memory settings for an open cached object. Neither affects
/// what a turn writes or publishes.
pub(crate) fn tune_memory(conn: &Connection) -> Result<()> {
    conn.pragma_update(None, "cache_size", -CACHE_KIB)?;
    // SAFETY: the connection is open and owned here. SQLITE_DBCONFIG_LOOKASIDE
    // takes (void *buffer, int slot_size, int slot_count); a null buffer has
    // SQLite allocate it. SQLite refuses (SQLITE_BUSY) while lookaside memory
    // is in use, in which case the default stays, which is only larger.
    let rc = unsafe {
        rusqlite::ffi::sqlite3_db_config(
            conn.handle(),
            rusqlite::ffi::SQLITE_DBCONFIG_LOOKASIDE,
            std::ptr::null_mut::<std::ffi::c_void>(),
            LOOKASIDE_SLOT as std::ffi::c_int,
            LOOKASIDE_SLOTS as std::ffi::c_int,
        )
    };
    debug_assert!(
        rc == rusqlite::ffi::SQLITE_OK || rc == rusqlite::ffi::SQLITE_BUSY,
        "lookaside config: {rc}"
    );
    Ok(())
}

pub(crate) fn open_local(path: &Path) -> Result<Connection> {
    let conn = Connection::open(path)?;
    // Rollback journal so a closed file is a complete snapshot. The local
    // copy is disposable: durability comes from publication, not fsync here.
    conn.pragma_update(None, "auto_vacuum", "FULL")?;
    conn.pragma_update(None, "journal_mode", "DELETE")?;
    conn.pragma_update(None, "synchronous", "OFF")?;
    Ok(conn)
}

/// Open a fresh empty in-memory object database with the same logical settings
/// as [`open_local`], keeping cached statements and pages entirely in RAM.
pub(crate) fn open_local_memory() -> Result<Connection> {
    let conn = Connection::open_in_memory()?;
    conn.pragma_update(None, "auto_vacuum", "FULL")?;
    conn.pragma_update(None, "synchronous", "OFF")?;
    tune_memory(&conn)?;
    Ok(conn)
}

/// Load a non-empty published snapshot into a writable in-memory database.
pub(crate) fn open_local_memory_from(bytes: &[u8]) -> Result<Connection> {
    let mut conn = Connection::open_in_memory()?;
    // If a snapshot came from a WAL-mode database (header bytes 18/19 == 2),
    // normalize to rollback format 1 so SQLite's memdb VFS can write to it.
    if bytes.len() >= 100 && (bytes[18] == 2 || bytes[19] == 2) {
        let mut copy = bytes.to_vec();
        copy[18] = 1;
        copy[19] = 1;
        conn.deserialize_read_exact(rusqlite::MAIN_DB, copy.as_slice(), copy.len(), false)?;
    } else {
        conn.deserialize_read_exact(rusqlite::MAIN_DB, bytes, bytes.len(), false)?;
    }
    conn.pragma_update(None, "synchronous", "OFF")?;
    tune_memory(&conn)?;
    Ok(conn)
}

fn remove_sidecars(path: &Path) {
    for suffix in ["-journal", "-wal", "-shm"] {
        let _ = fs::remove_file(format!("{}{suffix}", path.display()));
    }
}

/// Replace the local copy with `snapshot`, or delete it for a new object.
/// A stale hot journal is removed first so it can never roll back over the
/// restored head.
pub(crate) fn restore(path: &Path, snapshot: Option<&[u8]>) -> Result<()> {
    remove_sidecars(path);
    match snapshot {
        None => match fs::remove_file(path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        },
        Some(bytes) => {
            let tmp = PathBuf::from(format!("{}.tmp", path.display()));
            let written = fs::write(&tmp, bytes).and_then(|()| fs::rename(&tmp, path));
            if written.is_err() {
                // A partial copy on a full disk would only keep it full.
                let _ = fs::remove_file(&tmp);
            }
            Ok(written?)
        }
    }
}

pub(crate) fn remove(path: &Path) {
    remove_sidecars(path);
    let _ = fs::remove_file(path);
}

/// Verify a restored snapshot belongs to `key` at `revision`.
pub(crate) fn check_published(conn: &Connection, key: &str, revision: i64) -> Result<()> {
    let meta: Option<(i64, String, i64)> = row(
        conn,
        "SELECT format, key, revision FROM rt_meta WHERE id = 1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .optional()
    .map_err(|e| Error::Corrupt(format!("{key}: unreadable snapshot: {e}")))?;
    match meta {
        Some((OBJECT_FORMAT, k, rev)) if k == key && rev == revision => Ok(()),
        Some((f, k, rev)) => Err(Error::Corrupt(format!(
            "{key}: snapshot says format {f}, key {k:?}, revision {rev}; head revision {revision}"
        ))),
        None => Err(Error::Corrupt(format!("{key}: snapshot lacks rt_meta"))),
    }
}

/// Ensure schema and that the local copy is the head at `prev`.
fn begin<'db>(conn: &'db mut Connection, key: &str, prev: i64) -> Result<Transaction<'db>> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if prev == 0 {
        tx.execute_batch(SCHEMA)?;
        tx.execute(
            "INSERT INTO rt_meta (id, format, key, revision) VALUES (1, ?1, ?2, 0)
             ON CONFLICT(id) DO NOTHING",
            params![OBJECT_FORMAT, key],
        )?;
    }
    check_published(&tx, key, prev)?;
    Ok(tx)
}

#[derive(Debug, Clone)]
pub(crate) struct Stored {
    pub event_id: String,
    pub digest: String,
    pub revision: i64,
    pub status: String,
    pub body: String,
}

impl Stored {
    pub fn to_json(&self, key: &str) -> Value {
        let body: Value = serde_json::from_str(&self.body).unwrap_or(Value::Null);
        let mut v = json!({
            "format": RECEIPT_FORMAT,
            "key": key,
            "event_id": self.event_id,
            "revision": self.revision,
            "status": self.status,
            "digest": self.digest,
        });
        if self.status == "applied" {
            v["reply"] = body;
        } else {
            v["error"] = body;
        }
        v
    }

    pub fn into_result(self, key: &str) -> Result<Value> {
        let v = self.to_json(key);
        if self.status == "applied" {
            Ok(v)
        } else {
            Err(Error::Rejected {
                message: v["error"].as_str().unwrap_or_default().to_owned(),
                receipt: v,
            })
        }
    }
}

fn row_to_stored(r: &rusqlite::Row<'_>) -> rusqlite::Result<Stored> {
    Ok(Stored {
        event_id: r.get(0)?,
        digest: r.get(1)?,
        revision: r.get(2)?,
        status: r.get(3)?,
        body: r.get(4)?,
    })
}

pub(crate) fn find_receipt(conn: &Connection, event_id: &str) -> Result<Option<Stored>> {
    Ok(row(
        conn,
        "SELECT event_id, digest, revision, status, body FROM rt_receipts WHERE event_id = ?1",
        [event_id],
        row_to_stored,
    )
    .optional()?)
}

pub(crate) fn receipts_after(conn: &Connection, after: i64, limit: usize) -> Result<Vec<Stored>> {
    let mut stmt = conn.prepare(
        "SELECT event_id, digest, revision, status, body FROM rt_receipts
         WHERE revision > ?1 ORDER BY revision LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![after, limit as i64], row_to_stored)?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn pending_of(conn: &Connection) -> Result<Option<Value>> {
    let text: Option<String> =
        conn.query_row("SELECT pending FROM rt_meta WHERE id = 1", [], |r| r.get(0))?;
    Ok(text.and_then(|t| serde_json::from_str(&t).ok()))
}

pub(crate) enum Staged {
    /// Nothing to publish. Carries a receipt already in the published head.
    Existing(Stored),
    /// Nothing to publish (e.g. no alarm due).
    Idle,
    /// Locally committed; publish with `hint` to acknowledge.
    Committed { receipt: Stored, hint: Option<i64> },
}

pub(crate) struct Turn<'a> {
    pub key: &'a str,
    pub prev: i64,
    pub handler: &'a dyn Handler,
    pub limits: &'a Limits,
    pub metrics: &'a CommitMetrics,
}

fn guarded<T>(what: &str, f: impl FnOnce() -> T) -> Result<T> {
    catch_unwind(AssertUnwindSafe(f)).map_err(|p| {
        let msg = p
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "panic".into());
        Error::Handler(format!("{what} panicked: {msg}"))
    })
}

fn hard<T>(e: rusqlite::Error) -> std::result::Result<T, std::result::Result<String, Error>> {
    Err(Err(e.into()))
}

/// Record receipt, advance revision, compute hint, verify bounds, commit.
/// Returns `Err(Ok(message))` for a deterministic bound violation that should
/// be converted into a rejection, `Err(Err(e))` for a hard failure.
fn finalize(
    tx: Transaction<'_>,
    t: &Turn<'_>,
    event_id: &str,
    digest: &str,
    status: &str,
    body: &str,
    consume: Option<&str>,
) -> std::result::Result<Staged, std::result::Result<String, Error>> {
    let revision = t.prev + 1;
    if let Some(name) = consume {
        exec(&tx, "DELETE FROM rt_alarms WHERE name = ?1", [name]).or_else(hard)?;
    }
    let alarm_count = alarms::count(&tx).or_else(hard)?;
    if alarm_count as usize > t.limits.max_alarms_per_object {
        return Err(Ok(format!(
            "alarm limit exceeded: {alarm_count} > {}",
            t.limits.max_alarms_per_object
        )));
    }
    let out_of_range: bool = row(
        &tx,
        "SELECT EXISTS(SELECT 1 FROM rt_alarms WHERE due < 0 OR due > ?1)",
        [hint::MAX_TIME],
        |r| r.get(0),
    )
    .or_else(hard)?;
    if out_of_range {
        return Err(Ok("alarm time out of range".into()));
    }
    let pending = match t.metrics.time(Stage::Pending, || {
        guarded("pending", || t.handler.pending(&tx))
    }) {
        Ok(Ok(p)) => p,
        Ok(Err(m)) => return Err(Ok(format!("pending: {m}"))),
        Err(e) => return Err(Err(e)),
    };
    let pending_text = pending.as_ref().map(Value::to_string);
    exec(
        &tx,
        "UPDATE rt_meta SET revision = ?1, pending = ?2 WHERE id = 1",
        params![revision, pending_text],
    )
    .or_else(hard)?;
    exec(
        &tx,
        "INSERT INTO rt_receipts (event_id, digest, revision, status, body) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![event_id, digest, revision, status, body],
    )
    .or_else(hard)?;
    exec(
        &tx,
        "DELETE FROM rt_receipts WHERE seq <= (SELECT MAX(seq) FROM rt_receipts) - ?1",
        [t.limits.receipt_retention as i64],
    )
    .or_else(hard)?;
    let next: Option<i64> =
        row(&tx, "SELECT MIN(due) FROM rt_alarms", [], |r| r.get(0)).or_else(hard)?;
    let pages: i64 = row(&tx, "PRAGMA page_count", [], |r| r.get(0)).or_else(hard)?;
    let page_size: i64 = row(&tx, "PRAGMA page_size", [], |r| r.get(0)).or_else(hard)?;
    let size = (pages * page_size) as usize;
    if size > t.limits.max_state_bytes {
        return Err(Ok(format!(
            "object state {size} bytes exceeds {}",
            t.limits.max_state_bytes
        )));
    }
    t.metrics
        .time(Stage::SqliteCommit, || tx.commit())
        .or_else(hard)?;
    Ok(Staged::Committed {
        receipt: Stored {
            event_id: event_id.into(),
            digest: digest.into(),
            revision,
            status: status.into(),
            body: body.into(),
        },
        hint: hint::encode(pending.is_some(), next),
    })
}

/// Stage one event. `consume` names an alarm row deleted in the same commit.
pub(crate) fn stage_event(
    conn: &mut Connection,
    t: &Turn<'_>,
    event_id: &str,
    command: &Value,
    digest: &str,
    consume: Option<&str>,
) -> Result<Staged> {
    let rejection = {
        let tx = begin(conn, t.key, t.prev)?;
        if let Some(existing) = find_receipt(&tx, event_id)? {
            if existing.digest != digest {
                return Err(Error::EventConflict {
                    key: t.key.into(),
                    event_id: event_id.into(),
                });
            }
            if consume.is_none() {
                return Ok(Staged::Existing(existing));
            }
            // Alarm row survived its own delivery (should not happen); drop it.
            tx.execute("DELETE FROM rt_alarms WHERE name = ?1", [consume.unwrap()])?;
            let next = alarms::next_due(&tx)?;
            let pending = pending_of(&tx)?;
            tx.execute(
                "UPDATE rt_meta SET revision = revision + 1 WHERE id = 1",
                [],
            )?;
            t.metrics.time(Stage::SqliteCommit, || tx.commit())?;
            return Ok(Staged::Committed {
                receipt: existing,
                hint: hint::encode(pending.is_some(), next),
            });
        }
        match t.metrics.time(Stage::Apply, || {
            guarded("apply", || t.handler.apply(&tx, command))
        })? {
            Ok(reply) => {
                let body = reply.to_string();
                let limit_error = if body.len() > t.limits.max_reply_bytes {
                    format!(
                        "reply {} bytes exceeds {}",
                        body.len(),
                        t.limits.max_reply_bytes
                    )
                } else {
                    match finalize(tx, t, event_id, digest, "applied", &body, consume) {
                        Ok(s) => return Ok(s),
                        Err(Err(e)) => return Err(e),
                        Err(Ok(m)) => m,
                    }
                };
                // The handler accepted this alarm. If the runtime cannot commit its
                // result, keep the published alarm available for a later tick.
                if consume.is_some() {
                    return Err(Error::Handler(format!(
                        "cannot commit alarm: {limit_error}"
                    )));
                }
                limit_error
            }
            Err(message) => message,
        }
        // tx dropped here: handler writes roll back.
    };
    let mut message = rejection;
    message.truncate(message.floor_char_boundary(t.limits.max_reply_bytes.min(4096)));
    let body = Value::String(message).to_string();
    let tx = begin(conn, t.key, t.prev)?;
    match finalize(tx, t, event_id, digest, "rejected", &body, consume) {
        Ok(s) => Ok(s),
        Err(Err(e)) => Err(e),
        Err(Ok(m)) => Err(Error::Handler(format!("cannot record rejection: {m}"))),
    }
}

/// Deliver the earliest alarm due at or before `now`, if any.
pub(crate) fn stage_alarm(conn: &mut Connection, t: &Turn<'_>, now: i64) -> Result<Staged> {
    let due = {
        let tx = begin(conn, t.key, t.prev)?;
        alarms::first_due(&tx, now)?
    };
    let Some((name, text)) = due else {
        return Ok(Staged::Idle);
    };
    let event_id = format!("{}{name}", alarms::PREFIX);
    let command: Value =
        serde_json::from_str(&text).unwrap_or_else(|_| json!({"invalid_alarm": text}));
    let d = digest(&command);
    stage_event(conn, t, &event_id, &command, &d, Some(&name))
}
