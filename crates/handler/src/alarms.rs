//! Durable object-local alarms for handlers.
//!
//! An alarm is a named row in the object's own database holding a due time
//! and the command to deliver. It commits atomically with the handler's other
//! writes. The runtime publishes the earliest alarm time with the head, so a
//! scan of the authority rediscovers it after every worker has restarted.
//! When due, `Runtime::tick` delivers `command` in its own turn with
//! event ID `rt:alarm:<name>`, deleting the row in the same commit. A name
//! fires at most once per object while its receipt is retained, so include a
//! generation in names you reuse.
//!
//! Handlers that do not depend on this crate may write the table directly:
//! `INSERT INTO rt_alarms(name, due, command) VALUES (?1, ?2, ?3)` with a
//! JSON object text command, `due` in `0..=MAX_TIME`.

use rusqlite::{params, Connection};
use serde_json::Value;

/// Upper bound shared with the runtime wake index.
pub const MAX_TIME: i64 = i64::MAX / 4;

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
