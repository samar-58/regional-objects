//! Handler-facing alarms and private scheduler queries.

pub use regional_handler::alarms::*;
use rusqlite::{Connection, OptionalExtension};

pub(crate) const PREFIX: &str = "rt:alarm:";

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
