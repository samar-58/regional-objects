use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension, Result, TransactionBehavior};

pub struct ObjectDb {
    conn: Connection,
}

impl ObjectDb {
    pub fn open(path: &Path) -> Result<Self> {
        let mut conn = Connection::open(path)?;
        // Commit into the main file so a closed database is a portable snapshot.
        conn.pragma_update(None, "journal_mode", "DELETE")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                revision INTEGER NOT NULL,
                due INTEGER
             ) STRICT;
             INSERT INTO state VALUES (1, 0, NULL) ON CONFLICT(id) DO NOTHING;
             CREATE TABLE IF NOT EXISTS receipts (
                event_id TEXT PRIMARY KEY,
                due INTEGER NOT NULL,
                revision INTEGER NOT NULL
             ) STRICT;",
        )?;
        tx.commit()?;
        Ok(Self { conn })
    }

    pub fn schedule(&mut self, event_id: &str, due: i64) -> Result<i64> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let receipt = tx
            .query_row(
                "SELECT due, revision FROM receipts WHERE event_id = ?1",
                [event_id],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;
        if let Some((original_due, revision)) = receipt {
            if original_due != due {
                return Err(rusqlite::Error::InvalidParameterName(
                    "event_id already scheduled with a different due time".into(),
                ));
            }
            return Ok(revision);
        }
        let revision = tx.query_row(
            "UPDATE state SET due = ?1, revision = revision + 1 WHERE id = 1 RETURNING revision",
            [due],
            |row| row.get(0),
        )?;
        tx.execute(
            "INSERT INTO receipts(event_id, due, revision) VALUES (?1, ?2, ?3)",
            params![event_id, due, revision],
        )?;
        tx.commit()?;
        Ok(revision)
    }

    pub fn fire(&mut self, now: i64) -> Result<bool> {
        let changed = self.conn.execute(
            "UPDATE state SET due = NULL, revision = revision + 1 WHERE id = 1 AND due <= ?1",
            [now],
        )?;
        Ok(changed == 1)
    }

    pub fn revision(&self) -> Result<i64> {
        self.conn
            .query_row("SELECT revision FROM state WHERE id = 1", [], |row| {
                row.get(0)
            })
    }

    pub fn due(&self) -> Result<Option<i64>> {
        self.conn
            .query_row("SELECT due FROM state WHERE id = 1", [], |row| row.get(0))
    }
}
