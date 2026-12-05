#![cfg(feature = "sqlite")]

use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;

use regional_log::{
    apply_delta, capture, open_object_db, restore_object_db, CaptureError, PageDelta,
};
use rusqlite::{params, Connection};
use tempfile::{tempdir, TempDir};

struct Object {
    dir: TempDir,
    path: PathBuf,
    conn: Connection,
    image: Vec<u8>,
}

impl Object {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        let path = dir.path().join("object.sqlite");
        let conn = open_object_db(&path).unwrap();
        Self {
            dir,
            path,
            conn,
            image: Vec::new(),
        }
    }

    fn verify_capture(&mut self, seed: u64, turn: usize) -> Option<PageDelta> {
        let delta = capture(&self.conn, &self.path).unwrap();
        if let Some(delta) = &delta {
            apply_delta(&mut self.image, delta).unwrap();
        }
        let live = fs::read(&self.path).unwrap();
        assert_eq!(live.len(), self.image.len(), "seed {seed}, turn {turn}");
        if live != self.image {
            let byte = live
                .iter()
                .zip(&self.image)
                .position(|(a, b)| a != b)
                .unwrap();
            panic!(
                "seed {seed}, turn {turn}: mismatch at page {}, offset {}",
                1 + byte / 4096,
                byte % 4096
            );
        }
        delta
    }

    fn schema(&mut self) -> PageDelta {
        self.conn
            .execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY, tag INTEGER, data BLOB)")
            .unwrap();
        self.verify_capture(0, 0).unwrap()
    }

    fn wal(&self) -> PathBuf {
        self.dir.path().join("object.sqlite-wal")
    }
}

fn pragma(conn: &Connection, name: &str) -> i64 {
    conn.pragma_query_value(None, name, |r| r.get(0)).unwrap()
}

#[test]
fn first_write_captures_page_one_and_empty_turns_have_no_delta() {
    let mut ob = Object::new();
    assert_eq!(pragma(&ob.conn, "page_size"), 4096);
    assert_eq!(pragma(&ob.conn, "auto_vacuum"), 1);
    assert_eq!(pragma(&ob.conn, "wal_autocheckpoint"), 0);
    assert_eq!(pragma(&ob.conn, "synchronous"), 0);
    let mode: String = ob
        .conn
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
    assert!(capture(&ob.conn, &ob.path).unwrap().is_none());
    let first = ob.schema();
    assert_eq!(first.pages[0].0, 1);
    assert_eq!(first.page_size, 4096);
    assert_eq!(fs::metadata(ob.wal()).unwrap().len(), 0);
    ob.conn
        .execute_batch("BEGIN; DELETE FROM items WHERE 0; COMMIT")
        .unwrap();
    assert!(ob.verify_capture(0, 1).is_none());
    // A subsequent checkpoint must not rediscover the prior commit.
    assert!(ob.verify_capture(0, 2).is_none());
}

#[test]
fn missing_wal_after_clean_close() {
    let mut ob = Object::new();
    ob.schema();
    let wal = ob.wal();
    drop(ob.conn);
    assert!(!wal.exists());
    let conn = Connection::open(&ob.path).unwrap();
    assert!(capture(&conn, &ob.path).unwrap().is_none());
}

#[test]
fn rolled_back_cache_spill_has_no_committed_pages() {
    let mut ob = Object::new();
    ob.schema();
    ob.conn
        .execute_batch(
            "PRAGMA cache_size=3; BEGIN;
        INSERT INTO items VALUES(1,1,zeroblob(400000));",
        )
        .unwrap();
    assert!(fs::metadata(ob.wal()).unwrap().len() > 4096 * 10);
    assert!(matches!(
        capture(&ob.conn, &ob.path),
        Err(CaptureError::ActiveTransaction)
    ));
    ob.conn.execute_batch("ROLLBACK").unwrap();
    assert!(fs::metadata(ob.wal()).unwrap().len() > 4096 * 10);
    assert!(ob.verify_capture(0, 1).is_none());
    ob.conn
        .execute_batch("INSERT INTO items VALUES(2,2,x'ff')")
        .unwrap();
    ob.verify_capture(0, 2).unwrap();
}

#[test]
fn repeated_spills_and_full_vacuum_shrink() {
    let mut ob = Object::new();
    ob.schema();
    ob.conn
        .execute_batch(
            "PRAGMA cache_size=3; BEGIN;
        WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<36)
        INSERT INTO items SELECT i,0,zeroblob(6000) FROM seq;
        SAVEPOINT again;
        UPDATE items SET tag=1, data=zeroblob(6100);
        RELEASE again; COMMIT",
        )
        .unwrap();
    let wal = fs::read(ob.wal()).unwrap();
    let mut pages = HashSet::new();
    assert!(wal[32..]
        .chunks_exact(24 + 4096)
        .any(|f| !pages.insert(&f[..4])));
    let large = ob.verify_capture(0, 1).unwrap();
    ob.conn
        .execute_batch("DELETE FROM items WHERE id != 12")
        .unwrap();
    let small = ob.verify_capture(0, 2).unwrap();
    assert!(small.db_pages < large.db_pages);
}

#[test]
fn restart_reuses_wal_with_a_stale_commit_beyond_the_new_generation() {
    let mut ob = Object::new();
    ob.schema();
    ob.conn
        .execute_batch(
            "BEGIN;
        CREATE TABLE flag(value INTEGER);
        INSERT INTO flag VALUES(10);
        INSERT INTO items VALUES(1,1,zeroblob(200000));
        COMMIT",
        )
        .unwrap();
    let old = fs::read(ob.wal()).unwrap();
    // Use the image at this checkpoint as the known base, then force SQLite
    // to reuse the same file for a single-page transaction.
    let (busy, log, done): (i64, i64, i64) = ob
        .conn
        .query_row("PRAGMA wal_checkpoint(RESTART)", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap();
    assert_eq!(busy, 0);
    assert_eq!(log, done);
    ob.image = fs::read(&ob.path).unwrap();
    ob.conn.execute_batch("UPDATE flag SET value=11").unwrap();
    let new = fs::read(ob.wal()).unwrap();
    let stride = 24 + 4096;
    assert_ne!(new[16..24], old[16..24]);
    assert_eq!(new.len(), old.len());
    assert_eq!(new[32 + stride..], old[32 + stride..]);
    let flag_root: u32 = ob
        .conn
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name='flag'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let delta = ob.verify_capture(0, 1).unwrap();
    assert_eq!(delta.pages.len(), 1);
    assert_eq!(delta.pages[0].0, flag_root);
}

#[test]
fn checksum_failure_in_a_committed_frame_preserves_the_wal() {
    use std::io::{Seek, SeekFrom, Write};

    let mut ob = Object::new();
    ob.schema();
    ob.conn
        .execute_batch("INSERT INTO items VALUES(1,1,x'03')")
        .unwrap();
    let wal = fs::read(ob.wal()).unwrap();
    let checksum_at = wal.len() - (4096 + 8);
    // Corrupt only the stored checksum. The open SQLite connection still knows
    // the last commit from the WAL index and would otherwise truncate the log.
    let mut f = fs::OpenOptions::new().write(true).open(ob.wal()).unwrap();
    f.seek(SeekFrom::Start(checksum_at as u64)).unwrap();
    f.write_all(&[wal[checksum_at] ^ 1]).unwrap();
    assert!(matches!(
        capture(&ob.conn, &ob.path),
        Err(CaptureError::CommitBoundary { .. })
    ));
    assert_eq!(fs::metadata(ob.wal()).unwrap().len(), wal.len() as u64);
    f.seek(SeekFrom::Start(checksum_at as u64)).unwrap();
    f.write_all(&[wal[checksum_at]]).unwrap();
    drop(f);
    ob.verify_capture(0, 1).unwrap();
}

#[test]
fn checkpoints_refuse_an_open_reader_and_can_retry() {
    let mut ob = Object::new();
    ob.schema();
    let reader = Connection::open(&ob.path).unwrap();
    reader.execute_batch("BEGIN; SELECT * FROM items").unwrap();
    ob.conn.busy_timeout(std::time::Duration::ZERO).unwrap();
    ob.conn
        .execute_batch("INSERT INTO items VALUES(1,2,x'03')")
        .unwrap();
    assert!(matches!(
        capture(&ob.conn, &ob.path),
        Err(CaptureError::IncompleteCheckpoint { .. })
    ));
    assert!(fs::metadata(ob.wal()).unwrap().len() > 0);
    reader.execute_batch("ROLLBACK").unwrap();
    ob.verify_capture(0, 1).unwrap();

    // A reader on the newest snapshot permits backfill but blocks truncation.
    ob.conn.execute_batch("UPDATE items SET tag=3").unwrap();
    reader.execute_batch("BEGIN; SELECT * FROM items").unwrap();
    assert!(matches!(capture(&ob.conn,&ob.path),
        Err(CaptureError::IncompleteCheckpoint { busy: 1, log, checkpointed }) if log == checkpointed
    ));
    reader.execute_batch("ROLLBACK").unwrap();
    ob.verify_capture(0, 2).unwrap();
}

#[test]
fn restore_discards_sidecars_and_reopen_has_no_phantom_turn() {
    let mut ob = Object::new();
    ob.schema();
    ob.conn
        .execute_batch("INSERT INTO items VALUES(1,3,x'0f')")
        .unwrap();
    ob.verify_capture(0, 1);
    let target = ob.dir.path().join("restored");
    fs::write(&target, b"obsolete main file").unwrap();
    for suffix in ["-wal", "-shm", "-journal"] {
        fs::write(
            ob.dir.path().join(format!("restored{suffix}")),
            b"obsolete sidecar",
        )
        .unwrap();
    }
    restore_object_db(&target, &ob.image).unwrap();
    for suffix in ["-wal", "-shm", "-journal"] {
        assert!(!ob.dir.path().join(format!("restored{suffix}")).exists());
    }
    let restored = open_object_db(&target).unwrap();
    assert!(capture(&restored, &target).unwrap().is_none());
    assert_eq!(fs::read(&target).unwrap(), ob.image);
    assert_eq!(rows(&restored, "items"), rows(&ob.conn, "items"));
}

// SplitMix64. All choices and database contents are reproducible from the seed.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn blob(&mut self) -> Vec<u8> {
        let len = if self.below(4) == 0 {
            5000 + self.below(14000)
        } else {
            self.below(120)
        };
        let pattern = self.next().to_le_bytes();
        (0..len as usize).map(|i| pattern[i % 8]).collect()
    }
}

fn rows(conn: &Connection, table: &str) -> Vec<(i64, i64, Vec<u8>)> {
    conn.prepare(&format!("SELECT id,tag,data FROM {table} ORDER BY id"))
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn schema(conn: &Connection) -> Vec<String> {
    conn.prepare("SELECT sql FROM sqlite_schema ORDER BY type,name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn random_statement(conn: &Connection, rng: &mut Rng) {
    let id = rng.below(48) as i64;
    let tag = rng.below(12) as i64;
    match rng.below(12) {
        0..=4 => {
            conn.execute(
                "INSERT OR REPLACE INTO items VALUES(?1,?2,?3)",
                params![id, tag, rng.blob()],
            )
            .unwrap();
        }
        5..=6 => {
            conn.execute(
                "UPDATE items SET tag=?2,data=?3 WHERE id=?1 OR tag=?2",
                params![id, tag, rng.blob()],
            )
            .unwrap();
        }
        7 => {
            conn.execute("DELETE FROM items WHERE tag=?1 OR id=?2", params![tag, id])
                .unwrap();
        }
        8 => conn
            .execute_batch("CREATE INDEX IF NOT EXISTS by_tag ON items(tag)")
            .unwrap(),
        9 => conn.execute_batch("DROP INDEX IF EXISTS by_tag").unwrap(),
        10 => {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS scratch(id INTEGER PRIMARY KEY,tag INTEGER,data BLOB)",
            )
            .unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO scratch VALUES(?1,?2,?3)",
                params![id, tag, rng.blob()],
            )
            .unwrap();
        }
        _ => conn.execute_batch("DROP TABLE IF EXISTS scratch").unwrap(),
    }
}

fn workload(seed: u64, turns: usize) {
    let mut ob = Object::new();
    ob.schema();
    ob.conn.pragma_update(None, "cache_size", 4).unwrap();
    let mut rng = Rng(seed);
    for turn in 1..=turns {
        let tx = ob.conn.transaction().unwrap();
        let rollback = rng.below(6) == 0;
        for _ in 0..1 + rng.below(6) {
            random_statement(&tx, &mut rng);
        }
        match turn % 17 {
            1 => {
                for id in 100..112 {
                    let tag = rng.next() as i64;
                    tx.execute(
                        "INSERT OR REPLACE INTO items VALUES(?1,?2,zeroblob(?3))",
                        params![id, tag, 8192 + rng.below(4096) as i64],
                    )
                    .unwrap();
                }
            }
            2 => {
                tx.execute("DELETE FROM items WHERE id>=100", []).unwrap();
            }
            _ => {}
        }
        if rollback {
            tx.rollback().unwrap();
        } else {
            tx.commit().unwrap();
        }
        let delta = ob.verify_capture(seed, turn);
        assert!(
            !rollback || delta.is_none(),
            "rollback at seed {seed}, turn {turn}"
        );
    }

    let path = ob.dir.path().join("replayed.sqlite");
    restore_object_db(&path, &ob.image).unwrap();
    let replay = open_object_db(&path).unwrap();
    let integrity: String = replay
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(integrity, "ok", "seed {seed}");
    assert_eq!(schema(&replay), schema(&ob.conn), "seed {seed}");
    for table in ["items", "scratch"] {
        let exists: bool = ob
            .conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
                [table],
                |r| r.get(0),
            )
            .unwrap();
        if exists {
            assert!(
                rows(&replay, table) == rows(&ob.conn, table),
                "seed {seed}, table {table}"
            );
        }
    }
}

#[test]
fn seeded_turns_replay_byte_for_byte() {
    for seed in 0..24 {
        workload(seed, 48);
    }
}

#[test]
#[ignore = "long WAL replay workload"]
fn seeded_turns_long() {
    for seed in 0..128 {
        workload(seed, 128);
    }
}
