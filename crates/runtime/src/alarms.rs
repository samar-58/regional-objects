//! Durable object-local alarms for handlers.
//!
//! An alarm is a named row in the object's own database holding a due time
//! and the command to deliver. It commits atomically with the handler's other
//! writes. The runtime publishes the earliest alarm time with the head, so a
//! scan of the authority rediscovers it after every worker has restarted.
//! When due, [`crate::Runtime::tick`] delivers `command` in its own turn with
//! event ID `rt:alarm:<name>`, deleting the row in the same commit. A name
//! fires at most once per object while its receipt is retained, so include a
//! generation in names you reuse.
//!
//! Handlers that do not depend on this crate may write the table directly:
//! `INSERT INTO rt_alarms(name, due, command) VALUES (?1, ?2, ?3)` with a
//! JSON object text command, `due` in `0..=hint::MAX_TIME`.

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use crate::hint::MAX_TIME;

pub(crate) const PREFIX: &str = "rt:alarm:";

fn name_ok(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
}

/// Create or replace alarm `name`.
pub fn schedule(tx: &Connection, name: &str, due: i64, command: &Value) -> Result<(), String> {
    if !name_ok(name) {
        return Err(format!("invalid alarm name {name:?}"));
    }
    if !(0..=MAX_TIME).contains(&due) {
        return Err(format!("alarm time {due} out of range"));
    }
    if !command.is_object() {
        return Err("alarm command must be a JSON object".into());
    }
    tx.execute(
        "INSERT INTO rt_alarms(name, due, command) VALUES (?1, ?2, ?3)
         ON CONFLICT(name) DO UPDATE SET due = excluded.due, command = excluded.command",
        params![name, due, command.to_string()],
    )
    .map_err(|e| e.to_string())?;
    Ok(())
}

/// Remove alarm `name`. Returns whether it was pending.
pub fn cancel(tx: &Connection, name: &str) -> Result<bool, String> {
    tx.execute("DELETE FROM rt_alarms WHERE name = ?1", [name])
        .map(|n| n == 1)
        .map_err(|e| e.to_string())
}

/// Pending alarms as `(name, due)`, earliest first.
pub fn list(tx: &Connection) -> Result<Vec<(String, i64)>, String> {
    let mut stmt = tx
        .prepare("SELECT name, due FROM rt_alarms ORDER BY due, name")
        .map_err(|e| e.to_string())?;
    let rows = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .map_err(|e| e.to_string())?;
    rows.collect::<Result<_, _>>().map_err(|e| e.to_string())
}

pub(crate) fn next_due(conn: &Connection) -> rusqlite::Result<Option<i64>> {
    conn.query_row("SELECT MIN(due) FROM rt_alarms", [], |r| r.get(0))
}

pub(crate) fn count(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row("SELECT COUNT(*) FROM rt_alarms", [], |r| r.get(0))
}

/// Earliest alarm due at or before `now`: `(name, command)`.
pub(crate) fn first_due(conn: &Connection, now: i64) -> rusqlite::Result<Option<(String, String)>> {
    conn.query_row(
        "SELECT name, command FROM rt_alarms WHERE due <= ?1 ORDER BY due, name LIMIT 1",
        [now],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
}
