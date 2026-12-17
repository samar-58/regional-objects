//! Local stand-in for the regional publication authority.
//!
//! One row per object key holds the owner epoch, the committed head revision,
//! the committed snapshot and the next alarm hint. Every mutation runs in a
//! `BEGIN IMMEDIATE` transaction, so the epoch/revision check and the write are
//! atomic with respect to every other connection to the same database file.
//!
//! Limitations (this is a test double, not a regional service):
//! - Durability and fencing are those of one SQLite file on one host. There is
//!   no replication, no multi-zone guarantee and no network partition handling.
//! - Fencing only covers writes made through this database. A deposed owner can
//!   still perform external I/O; the authority only rejects its publication.
//! - The snapshot is stored inline. The real design uploads a checksummed
//!   delta/snapshot to regional storage and publishes only a reference.
//! - `publish` returns `false` both for a stale epoch and for a stale revision;
//!   callers must inspect the committed receipt to resolve a lost reply. A
//!   later head alone cannot establish which event advanced the revision.
//! - `due_keys` uses the local due-time index. Regional storage uses shard hints.

use std::path::Path;
use std::time::Duration;

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS heads (
    key      TEXT PRIMARY KEY NOT NULL,
    epoch    INTEGER NOT NULL,
    rev      INTEGER NOT NULL,
    snapshot BLOB,
    due      INTEGER
) STRICT;
CREATE INDEX IF NOT EXISTS heads_due ON heads(due) WHERE due IS NOT NULL;
";

/// Committed head as `(revision, snapshot, due)`.
pub type Head = (i64, Vec<u8>, Option<i64>);

/// Connection to the authority database. Open one per worker to simulate
/// independent owners racing on the same file.
pub struct Authority {
    conn: Connection,
}

impl Authority {
    pub fn open(path: &Path) -> rusqlite::Result<Self> {
        let conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        // journal_mode returns a row, so it cannot go through execute_batch.
        let _: String = conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
        conn.execute_batch("PRAGMA synchronous = FULL; PRAGMA cache_size = -16384;")?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self { conn })
    }

    /// Start an immediate write transaction for executing multiple authority
    /// mutations atomically in one group commit.
    pub fn begin_immediate(&mut self) -> rusqlite::Result<Transaction<'_>> {
        self.conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
    }

    /// Execute [`Authority::acquire`] inside an existing immediate transaction.
    pub fn acquire_in_tx(tx: &Transaction<'_>, key: &str) -> rusqlite::Result<i64> {
        tx.prepare_cached(
            "INSERT INTO heads (key, epoch, rev, snapshot, due) VALUES (?1, 1, 0, NULL, NULL)
             ON CONFLICT(key) DO UPDATE SET epoch = epoch + 1
             RETURNING epoch",
        )?
        .query_row(params![key], |r| r.get(0))
    }

    /// Execute [`Authority::publish`] inside an existing immediate transaction.
    pub fn publish_in_tx(
        tx: &Transaction<'_>,
        key: &str,
        epoch: i64,
        previous: i64,
        snapshot: &[u8],
        due: Option<i64>,
    ) -> rusqlite::Result<bool> {
        let changed = tx
            .prepare_cached(
                "UPDATE heads SET rev = rev + 1, snapshot = ?4, due = ?5
                 WHERE key = ?1 AND epoch = ?2 AND rev = ?3",
            )?
            .execute(params![key, epoch, previous, snapshot, due])?;
        Ok(changed == 1)
    }

    /// Take ownership of `key` by incrementing its epoch. The committed head
    /// (revision, snapshot, alarm) is preserved. A missing key is created with
    /// epoch 1 and revision 0 (no committed head).
    pub fn acquire(&mut self, key: &str) -> rusqlite::Result<i64> {
        let tx = self.begin_immediate()?;
        let epoch = Self::acquire_in_tx(&tx, key)?;
        tx.commit()?;
        Ok(epoch)
    }

    /// Publish a new head if `epoch` is still current and `previous` is the
    /// committed revision. Increments the revision and replaces snapshot and
    /// alarm hint together. Returns `false` on any fencing mismatch or if the
    /// key was never acquired.
    pub fn publish(
        &mut self,
        key: &str,
        epoch: i64,
        previous: i64,
        snapshot: &[u8],
        due: Option<i64>,
    ) -> rusqlite::Result<bool> {
        let tx = self.begin_immediate()?;
        let ok = Self::publish_in_tx(&tx, key, epoch, previous, snapshot, due)?;
        tx.commit()?;
        Ok(ok)
    }

    /// Run `op` inside the same write transaction as a fence check. `op` runs
    /// and commits only if `epoch` and `previous` still match the authority;
    /// otherwise returns `Ok(None)` without calling it. If `op` errors the
    /// transaction rolls back. Use this to claim work recorded in caller-owned
    /// tables in this database (e.g. dispatch claims). It does not fence
    /// anything outside this database file.
    pub fn fenced<T>(
        &mut self,
        key: &str,
        epoch: i64,
        previous: i64,
        op: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<Option<T>> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = tx
            .prepare_cached("SELECT 1 FROM heads WHERE key = ?1 AND epoch = ?2 AND rev = ?3")?
            .query_row(params![key, epoch, previous], |_| Ok(()))
            .optional()?
            .is_some();
        if !current {
            return Ok(None); // dropping tx rolls back
        }
        let out = op(&tx)?;
        tx.commit()?;
        Ok(Some(out))
    }

    /// Committed head: `(revision, snapshot, due)`. `None` if the key is absent
    /// or was acquired but never published. Never creates or modifies a row.
    pub fn load(&self, key: &str) -> rusqlite::Result<Option<Head>> {
        self.conn
            .prepare_cached("SELECT rev, snapshot, due FROM heads WHERE key = ?1 AND rev > 0")?
            .query_row(params![key], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional()
    }

    /// As [`Authority::load`], but `Ok(None)` when the committed revision is
    /// still `cached` (an unpublished key counts as revision 0). That case
    /// reads only the revision column, never the snapshot. Otherwise
    /// `Ok(Some(head))` with the head read in the same statement.
    pub fn load_changed(&self, key: &str, cached: i64) -> rusqlite::Result<Option<Option<Head>>> {
        // `rev` precedes `snapshot` in the row, so the unchanged branch never
        // touches the snapshot's (possibly overflow) pages.
        let row: Option<(i64, Option<Vec<u8>>, Option<i64>)> = self
            .conn
            .prepare_cached(
                "SELECT rev,
                        CASE WHEN rev = ?2 THEN NULL ELSE snapshot END,
                        CASE WHEN rev = ?2 THEN NULL ELSE due END
                 FROM heads WHERE key = ?1 AND rev > 0",
            )?
            .query_row(params![key, cached], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .optional()?;
        Ok(match row {
            None if cached == 0 => None,
            None => Some(None),
            Some((rev, _, _)) if rev == cached => None,
            Some((rev, snapshot, due)) => {
                let snapshot = snapshot.ok_or_else(|| {
                    rusqlite::Error::InvalidColumnType(
                        1,
                        "snapshot".into(),
                        rusqlite::types::Type::Null,
                    )
                })?;
                Some(Some((rev, snapshot, due)))
            }
        })
    }

    /// Keys whose published alarm hint is at or before `now`, earliest first.
    pub fn due_keys(&self, now: i64) -> rusqlite::Result<Vec<String>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT key FROM heads WHERE due IS NOT NULL AND due <= ?1 ORDER BY due, key",
        )?;
        let rows = stmt.query_map(params![now], |r| r.get(0))?;
        rows.collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    struct TempDb(PathBuf);
    impl TempDb {
        fn new() -> Self {
            static N: AtomicU32 = AtomicU32::new(0);
            let p = std::env::temp_dir().join(format!(
                "authority-test-{}-{}.db",
                std::process::id(),
                N.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_file(&p);
            TempDb(p)
        }
    }
    impl Drop for TempDb {
        fn drop(&mut self) {
            for s in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{}", self.0.display(), s));
            }
        }
    }

    #[test]
    fn acquire_publish_load_roundtrip() {
        let db = TempDb::new();
        let mut a = Authority::open(&db.0).unwrap();
        assert_eq!(a.load("k").unwrap(), None);
        let e = a.acquire("k").unwrap();
        assert_eq!(e, 1);
        assert_eq!(
            a.load("k").unwrap(),
            None,
            "acquire alone publishes nothing"
        );
        assert!(a.publish("k", e, 0, b"s1", Some(10)).unwrap());
        assert_eq!(a.load("k").unwrap(), Some((1, b"s1".to_vec(), Some(10))));
        assert!(a.publish("k", e, 1, b"s2", None).unwrap());
        assert_eq!(a.load("k").unwrap(), Some((2, b"s2".to_vec(), None)));
    }

    #[test]
    fn load_of_missing_key_creates_nothing() {
        let db = TempDb::new();
        let a = Authority::open(&db.0).unwrap();
        assert_eq!(a.load("ghost").unwrap(), None);
        let n: i64 = a
            .conn
            .query_row("SELECT count(*) FROM heads", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 0);
    }

    #[test]
    fn load_changed_skips_snapshot_only_for_the_cached_revision() {
        let db = TempDb::new();
        let mut a = Authority::open(&db.0).unwrap();
        assert_eq!(
            a.load_changed("k", 0).unwrap(),
            None,
            "absent is revision 0"
        );
        assert_eq!(a.load_changed("k", 1).unwrap(), Some(None));
        let e = a.acquire("k").unwrap();
        assert_eq!(
            a.load_changed("k", 0).unwrap(),
            None,
            "acquired is revision 0"
        );
        assert!(a.publish("k", e, 0, b"s1", Some(7)).unwrap());
        assert_eq!(a.load_changed("k", 1).unwrap(), None);
        assert_eq!(
            a.load_changed("k", 0).unwrap(),
            Some(Some((1, b"s1".to_vec(), Some(7))))
        );
        assert!(a.publish("k", e, 1, b"s2", None).unwrap());
        assert_eq!(
            a.load_changed("k", 1).unwrap(),
            Some(Some((2, b"s2".to_vec(), None)))
        );
    }

    #[test]
    fn stale_revision_rejected() {
        let db = TempDb::new();
        let mut a = Authority::open(&db.0).unwrap();
        let e = a.acquire("k").unwrap();
        assert!(a.publish("k", e, 0, b"s1", None).unwrap());
        assert!(!a.publish("k", e, 0, b"dup", None).unwrap());
        assert_eq!(a.load("k").unwrap().unwrap().1, b"s1");
    }

    #[test]
    fn publish_without_acquire_rejected() {
        let db = TempDb::new();
        let mut a = Authority::open(&db.0).unwrap();
        assert!(!a.publish("k", 1, 0, b"x", None).unwrap());
        assert_eq!(a.load("k").unwrap(), None);
    }

    #[test]
    fn takeover_preserves_head_and_fences_old_owner() {
        let db = TempDb::new();
        let mut a = Authority::open(&db.0).unwrap();
        let mut b = Authority::open(&db.0).unwrap();
        let ea = a.acquire("k").unwrap();
        assert!(a.publish("k", ea, 0, b"a1", Some(5)).unwrap());

        let eb = b.acquire("k").unwrap();
        assert!(eb > ea);
        assert_eq!(b.load("k").unwrap(), Some((1, b"a1".to_vec(), Some(5))));

        // Stalled owner A resumes with a correct revision but stale epoch.
        assert!(!a.publish("k", ea, 1, b"a2", None).unwrap());
        assert!(b.publish("k", eb, 1, b"b2", None).unwrap());
        assert_eq!(a.load("k").unwrap(), Some((2, b"b2".to_vec(), None)));
    }

    #[test]
    fn concurrent_publishers_one_winner_per_revision() {
        let db = TempDb::new();
        let mut setup = Authority::open(&db.0).unwrap();
        let e = setup.acquire("k").unwrap();
        let path = db.0.clone();
        let wins: usize = (0..8)
            .map(|i| {
                let path = path.clone();
                std::thread::spawn(move || {
                    let mut w = Authority::open(&path).unwrap();
                    w.publish("k", e, 0, format!("w{i}").as_bytes(), None)
                        .unwrap() as usize
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| h.join().unwrap())
            .sum();
        assert_eq!(wins, 1);
        assert_eq!(setup.load("k").unwrap().unwrap().0, 1);
    }

    #[test]
    fn due_keys_uses_published_alarm() {
        let db = TempDb::new();
        let mut a = Authority::open(&db.0).unwrap();
        for (k, due) in [
            ("b", Some(20)),
            ("a", Some(10)),
            ("c", None),
            ("d", Some(30)),
        ] {
            let e = a.acquire(k).unwrap();
            assert!(a.publish(k, e, 0, b"", due).unwrap());
        }
        assert_eq!(a.due_keys(5).unwrap(), Vec::<String>::new());
        assert_eq!(a.due_keys(20).unwrap(), vec!["a", "b"]);
        // Consuming the alarm in a new turn clears it.
        let e = a.acquire("a").unwrap();
        assert!(a.publish("a", e, 1, b"", None).unwrap());
        assert_eq!(a.due_keys(100).unwrap(), vec!["b", "d"]);
        // Re-acquiring keeps the alarm (head is preserved).
        a.acquire("b").unwrap();
        assert_eq!(a.due_keys(100).unwrap(), vec!["b", "d"]);
    }

    #[test]
    fn fenced_claim_runs_only_for_current_owner() {
        let db = TempDb::new();
        let mut a = Authority::open(&db.0).unwrap();
        let mut b = Authority::open(&db.0).unwrap();
        a.conn
            .execute_batch("CREATE TABLE claims (effect TEXT PRIMARY KEY, epoch INTEGER NOT NULL)")
            .unwrap();
        let ea = a.acquire("k").unwrap();
        assert!(a.publish("k", ea, 0, b"s", None).unwrap());

        let claim = |tx: &Transaction<'_>, epoch: i64| {
            tx.execute("INSERT INTO claims VALUES ('e1', ?1)", params![epoch])
        };
        assert_eq!(a.fenced("k", ea, 1, |tx| claim(tx, ea)).unwrap(), Some(1));

        let eb = b.acquire("k").unwrap();
        // Deposed owner cannot claim new work; closure is never invoked.
        let r = a
            .fenced("k", ea, 1, |_| -> rusqlite::Result<()> {
                panic!("must not run")
            })
            .unwrap();
        assert_eq!(r, None);
        // Stale revision for the current epoch is also refused.
        assert_eq!(b.fenced("k", eb, 0, |_| Ok(())).unwrap(), None);

        // A failing op rolls back its writes.
        let err = b.fenced("k", eb, 1, |tx| {
            tx.execute("INSERT INTO claims VALUES ('e2', ?1)", params![eb])?;
            claim(tx, eb) // duplicate e1 -> constraint error
        });
        assert!(err.is_err());
        let n: i64 = b
            .conn
            .query_row("SELECT count(*) FROM claims", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 1);
    }

    #[test]
    fn state_survives_reopen() {
        let db = TempDb::new();
        {
            let mut a = Authority::open(&db.0).unwrap();
            let e = a.acquire("k").unwrap();
            assert!(a.publish("k", e, 0, b"durable", Some(7)).unwrap());
        }
        let mut a = Authority::open(&db.0).unwrap();
        assert_eq!(
            a.load("k").unwrap(),
            Some((1, b"durable".to_vec(), Some(7)))
        );
        assert_eq!(a.acquire("k").unwrap(), 2);
    }
}
