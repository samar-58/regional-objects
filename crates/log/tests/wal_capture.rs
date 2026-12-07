#![cfg(feature = "sqlite")]

use std::collections::HashSet;
use std::fs;
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use regional_log::{
    apply_delta, capture, open_object_db, restore_object_db, CaptureError, PageDelta,
};
use rusqlite::{params, Connection};
use tempfile::{tempdir, TempDir};

struct Object {
    dir: TempDir,
    path: PathBuf,
    capturer: Option<regional_log::WalCapture>,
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
            capturer: None,
            conn,
            image: Vec::new(),
        }
    }

    fn incremental(frames: u32) -> Self {
        let mut ob = Self::new();
        ob.capturer = Some(regional_log::WalCapture::new(&ob.path).with_checkpoint_frames(frames));
        ob
    }

    fn capture(&mut self) -> Result<Option<PageDelta>, CaptureError> {
        match &mut self.capturer {
            Some(capture) => capture.capture(&self.conn),
            None => capture(&self.conn, &self.path),
        }
    }

    // Checkpointing the source would let SQLite restart its generation on the
    // next write. Snapshot the quiescent main file and WAL and let SQLite
    // independently recover and checkpoint that private copy.
    fn checkpointed_copy(&self) -> Vec<u8> {
        let copy = self.dir.path().join("oracle.sqlite");
        fs::copy(&self.path, &copy).unwrap();
        fs::copy(self.wal(), self.dir.path().join("oracle.sqlite-wal")).unwrap();
        let oracle = Connection::open(&copy).unwrap();
        pragma(&oracle, "schema_version");
        let status: (i64, i64, i64) = oracle
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(status, (0, 0, 0));
        drop(oracle);
        fs::read(copy).unwrap()
    }

    fn verify_capture(&mut self, seed: u64, turn: usize) -> Option<PageDelta> {
        let delta = self.capture().unwrap();
        if let Some(delta) = &delta {
            apply_delta(&mut self.image, delta).unwrap();
        }
        let live = if self.capturer.is_some() {
            self.checkpointed_copy()
        } else {
            fs::read(&self.path).unwrap()
        };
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

/// SQLite's default page cache shares one LRU group across the process's
/// connections, so a test that depends on how a transaction spills (or that
/// spills heavily) runs alone.
fn spill_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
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
    let _spill = spill_lock();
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
    let _spill = spill_lock();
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
        .as_chunks::<{ 24 + 4096 }>()
        .0
        .iter()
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

fn workload(seed: u64, turns: usize, threshold: Option<u32>) {
    let mut ob = threshold.map_or_else(Object::new, Object::incremental);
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
        for threshold in [None, Some(1), Some(7), Some(1024)] {
            workload(seed, 48, threshold);
        }
    }
}

#[test]
#[ignore = "long WAL replay workload"]
fn seeded_turns_long() {
    for seed in 0..128 {
        for threshold in [None, Some(1), Some(7), Some(1024)] {
            workload(seed, 128, threshold);
        }
    }
}

#[test]
fn incremental_starts_empty_and_rejects_an_open_read_cursor() {
    let mut ob = Object::incremental(1024);
    assert!(ob.capture().unwrap().is_none());
    ob.schema();
    let mut statement = ob.conn.prepare("SELECT name FROM sqlite_schema").unwrap();
    let mut rows = statement.query([]).unwrap();
    assert!(rows.next().unwrap().is_some());
    assert!(matches!(
        ob.capturer.as_mut().unwrap().capture(&ob.conn),
        Err(CaptureError::ActiveTransaction)
    ));
    drop(rows);
    drop(statement);
    assert!(ob.capture().unwrap().is_none());
}

#[test]
fn incremental_empty_wal_cannot_hide_a_commit() {
    for external_checkpoint in [true, false] {
        let mut ob = Object::incremental(0);
        ob.schema();
        ob.conn
            .execute_batch("INSERT INTO items VALUES(1,1,x'00')")
            .unwrap();
        if external_checkpoint {
            ob.conn
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
                .unwrap();
            ob.conn.execute_batch("UPDATE items SET tag=2").unwrap();
        } else {
            fs::OpenOptions::new()
                .write(true)
                .open(ob.wal())
                .unwrap()
                .set_len(0)
                .unwrap();
        }
        assert!(matches!(ob.capture(), Err(CaptureError::InvalidWal(_))));
    }
}

#[test]
fn incremental_checkpoint_refuses_a_reader_without_advancing() {
    let mut ob = Object::incremental(1024);
    ob.schema();
    ob.capturer = ob.capturer.take().map(|cap| cap.with_checkpoint_frames(0));
    let reader = Connection::open(&ob.path).unwrap();
    reader.execute_batch("BEGIN; SELECT * FROM items").unwrap();
    ob.conn.busy_timeout(Duration::ZERO).unwrap();
    ob.conn
        .execute_batch("INSERT INTO items VALUES(1,1,x'00')")
        .unwrap();
    assert!(matches!(
        ob.capture(),
        Err(CaptureError::IncompleteCheckpoint { .. })
    ));
    reader.execute_batch("ROLLBACK").unwrap();
    assert_eq!(ob.verify_capture(0, 1).unwrap().pages.len(), 1);
    assert_eq!(fs::metadata(ob.wal()).unwrap().len(), 0);
}

#[test]
fn incremental_leaves_rollback_spill_for_future_commits() {
    let _spill = spill_lock();
    let mut ob = Object::incremental(1024);
    ob.schema();
    ob.conn
        .execute_batch(
            "PRAGMA cache_size=3; BEGIN;
        INSERT INTO items VALUES(1,1,zeroblob(400000)); ROLLBACK",
        )
        .unwrap();
    let spilled = fs::metadata(ob.wal()).unwrap().len();
    assert!(spilled > 40000);
    for turn in 1..=2 {
        assert!(ob.verify_capture(0, turn).is_none());
    }
    // SQLite overwrites only the beginning of the spill on the next commit.
    ob.conn
        .execute_batch("INSERT INTO items VALUES(2,2,x'fe')")
        .unwrap();
    assert_eq!(ob.verify_capture(0, 3).unwrap().pages.len(), 1);
    assert_eq!(fs::metadata(ob.wal()).unwrap().len(), spilled);
}

#[test]
fn incremental_rejects_external_restart_and_truncate() {
    for restart in [true, false] {
        let mut ob = Object::incremental(1024);
        ob.schema();
        if restart {
            let before = fs::read(ob.wal()).unwrap();
            ob.conn
                .execute_batch(
                    "PRAGMA wal_checkpoint(RESTART);
                INSERT INTO items VALUES(1,1,x'03')",
                )
                .unwrap();
            assert_ne!(before[16..24], fs::read(ob.wal()).unwrap()[16..24]);
        } else {
            ob.conn
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
                .unwrap();
            assert_eq!(fs::metadata(ob.wal()).unwrap().len(), 0);
        }
        assert!(matches!(ob.capture(), Err(CaptureError::InvalidWal(_))));
    }
}

#[cfg(unix)]
#[test]
fn incremental_rejects_a_byte_identical_replacement() {
    let mut ob = Object::incremental(1024);
    ob.schema();
    let replacement = ob.dir.path().join("replacement");
    fs::copy(ob.wal(), &replacement).unwrap();
    fs::rename(replacement, ob.wal()).unwrap();
    assert!(matches!(ob.capture(), Err(CaptureError::InvalidWal(_))));
}

#[test]
fn incremental_shrink_and_multiple_commits() {
    let mut ob = Object::incremental(1024);
    ob.schema();
    ob.conn
        .execute_batch("INSERT INTO items VALUES(1,1,zeroblob(160000))")
        .unwrap();
    let large = ob.verify_capture(0, 1).unwrap();
    ob.conn
        .execute_batch(
            "CREATE TABLE other(value INTEGER);
        INSERT INTO other VALUES(5);
        UPDATE other SET value=8;
        DELETE FROM items",
        )
        .unwrap();
    let small = ob.verify_capture(0, 2).unwrap();
    assert!(small.db_pages < large.db_pages);
    assert!(small.pages.iter().all(|(pgno, _)| *pgno <= small.db_pages));
    assert!(fs::metadata(ob.wal()).unwrap().len() > 160000);
    assert!(ob.verify_capture(0, 3).is_none());
}

#[test]
fn incremental_rejects_a_missing_or_corrupt_new_commit() {
    for truncate in [true, false] {
        let mut ob = Object::incremental(1024);
        ob.schema();
        let old_len = fs::metadata(ob.wal()).unwrap().len();
        ob.conn
            .execute_batch("INSERT INTO items VALUES(1,1,x'03')")
            .unwrap();
        let mut file = fs::OpenOptions::new().write(true).open(ob.wal()).unwrap();
        if truncate {
            // The file still reaches the previous cursor exactly.
            file.set_len(old_len).unwrap();
        } else {
            file.seek(SeekFrom::Start(old_len + 8)).unwrap();
            let original = fs::read(ob.wal()).unwrap()[old_len as usize + 8];
            file.write_all(&[original ^ 1]).unwrap();
        }
        assert!(matches!(ob.capture(), Err(CaptureError::InvalidWal(_))));
    }
}

#[test]
fn incremental_checkpoints_only_above_threshold() {
    let mut ob = Object::incremental(1024);
    ob.schema();
    let frames = (fs::metadata(ob.wal()).unwrap().len() - 32) / (4096 + 24);
    let mut cap = ob
        .capturer
        .take()
        .unwrap()
        .with_checkpoint_frames(frames as u32);
    assert!(cap.capture(&ob.conn).unwrap().is_none());
    assert!(fs::metadata(ob.wal()).unwrap().len() > 0);
    ob.conn
        .execute_batch("INSERT INTO items VALUES(1,1,x'00')")
        .unwrap();
    let before = fs::metadata(ob.wal()).unwrap().len();
    let salt = salt1(&ob);
    assert_eq!(cap.capture(&ob.conn).unwrap().unwrap().pages.len(), 1);
    // Checkpointed in place: the file is kept for reuse.
    assert_eq!(fs::metadata(ob.wal()).unwrap().len(), before);
    assert!(cap.capture(&ob.conn).unwrap().is_none());
    ob.conn.execute_batch("UPDATE items SET tag=2").unwrap();
    assert_eq!(cap.capture(&ob.conn).unwrap().unwrap().pages.len(), 1);
    // The next write restarted the log over the old frames.
    assert_eq!(salt1(&ob), salt.wrapping_add(1));
    assert_eq!(fs::metadata(ob.wal()).unwrap().len(), before);
}

/// Salt-1 of the WAL file header, which SQLite increments on each restart.
/// Panics on an empty (truncated) WAL.
fn salt1(ob: &Object) -> u32 {
    try_salt1(ob).expect("WAL has a header")
}

fn try_salt1(ob: &Object) -> Option<u32> {
    let wal = fs::read(ob.wal()).unwrap();
    (wal.len() >= 32).then(|| u32::from_be_bytes(wal[16..20].try_into().unwrap()))
}

const STRIDE: u64 = 4096 + 24;

#[test]
fn reuse_cycles_restart_in_place_and_keep_the_file_bounded() {
    for threshold in [2u32, 5, 16] {
        let mut ob = Object::incremental(threshold);
        ob.schema();
        let mut restarts = 0;
        let mut last_salt = try_salt1(&ob);
        let mut max_len = 0;
        for turn in 1..=200usize {
            ob.conn
                .execute(
                    "INSERT OR REPLACE INTO items VALUES(?1, ?2, randomblob(?3))",
                    params![
                        (turn % 13) as i64,
                        turn as i64,
                        100 + (turn % 5) as i64 * 700
                    ],
                )
                .unwrap();
            ob.verify_capture(u64::from(threshold), turn).unwrap();
            let salt = try_salt1(&ob);
            if let (Some(new), Some(old)) = (salt, last_salt) {
                if new != old {
                    assert_eq!(new, old.wrapping_add(1), "one restart at a time");
                    restarts += 1;
                }
            }
            last_salt = salt;
            max_len = max_len.max(fs::metadata(ob.wal()).unwrap().len());
        }
        assert!(
            restarts >= 200 / (threshold as usize + 2) / 2,
            "{restarts} restarts"
        );
        // Twice the threshold plus one transaction, rounded generously.
        let bound = 32 + (2 * u64::from(threshold) + 8) * STRIDE;
        assert!(
            max_len <= bound,
            "WAL reached {max_len} bytes, bound {bound}"
        );
    }
}

#[test]
fn a_rolled_back_spill_right_after_a_reuse_checkpoint() {
    let _spill = spill_lock();
    // With a size limit SQLite also trims the restarted WAL at the first
    // commit of the new generation, after the capture that saw only the
    // rolled-back spill.
    for limit in [-1i64, 0] {
        let mut ob = Object::incremental(1);
        ob.schema();
        ob.conn
            .pragma_update(None, "journal_size_limit", limit)
            .unwrap();
        // Truncated (the schema generation is oversized); start a small one.
        ob.conn
            .execute_batch("INSERT INTO items VALUES(9,9,x'09')")
            .unwrap();
        ob.verify_capture(0, 0).unwrap();
        ob.conn
            .execute_batch("INSERT INTO items VALUES(1,1,x'01')")
            .unwrap();
        ob.verify_capture(0, 1).unwrap();
        let salt = salt1(&ob);
        // The first write after the checkpoint restarts the log while
        // spilling, then rolls back. Nothing is committed; the restart stays.
        ob.conn
            .execute_batch(
                "PRAGMA cache_size=3; BEGIN;
            INSERT INTO items VALUES(2,2,zeroblob(400000)); ROLLBACK",
            )
            .unwrap();
        assert!(ob.verify_capture(0, 2).is_none());
        assert!(ob.verify_capture(0, 3).is_none());
        let spilled = fs::metadata(ob.wal()).unwrap().len();
        assert!(spilled > 32 + 4 * STRIDE);
        assert_eq!(try_salt1(&ob), Some(salt.wrapping_add(1)), "restarted once");
        ob.conn
            .execute_batch("INSERT INTO items VALUES(3,3,x'03')")
            .unwrap();
        let committed = fs::metadata(ob.wal()).unwrap().len();
        if limit == 0 {
            assert!(committed < spilled, "SQLite trimmed the restarted WAL");
        }
        assert_eq!(ob.verify_capture(0, 4).unwrap().pages.len(), 1);
        ob.conn
            .execute_batch("INSERT INTO items VALUES(4,4,x'04')")
            .unwrap();
        assert_eq!(ob.verify_capture(0, 5).unwrap().pages.len(), 1);
    }
}

#[test]
fn a_second_restart_after_a_reuse_checkpoint_is_rejected() {
    for second in [false, true] {
        let mut ob = Object::incremental(1);
        ob.schema();
        for (turn, id) in [(1, 1), (2, 2)] {
            ob.conn
                .execute("INSERT INTO items VALUES(?1,1,x'01')", [id])
                .unwrap();
            ob.verify_capture(0, turn).unwrap();
        }
        let len = fs::metadata(ob.wal()).unwrap().len();
        assert!(len > 0, "checkpointed in place");
        let salt = salt1(&ob);
        // The expected restart.
        ob.conn
            .execute_batch("INSERT INTO items VALUES(3,3,x'03')")
            .unwrap();
        if second {
            // An external checkpoint and a second restart without a capture
            // in between: the previous commit would be lost.
            ob.conn
                .execute_batch(
                    "PRAGMA wal_checkpoint(PASSIVE);
                INSERT INTO items VALUES(4,4,x'04')",
                )
                .unwrap();
            assert_eq!(salt1(&ob), salt.wrapping_add(2));
            assert!(matches!(ob.capture(), Err(CaptureError::InvalidWal(_))));
        } else {
            assert_eq!(salt1(&ob), salt.wrapping_add(1));
            assert_eq!(ob.verify_capture(0, 3).unwrap().pages.len(), 1);
        }
    }
}

#[test]
fn a_reader_that_blocks_the_restart_extends_the_old_generation() {
    for hold_reader in [true, false] {
        let mut ob = Object::incremental(1);
        ob.schema();
        // The schema generation was oversized and truncated. Two one-frame
        // commits make a generation above the threshold of one.
        ob.conn
            .execute_batch("INSERT INTO items VALUES(1,1,x'01')")
            .unwrap();
        ob.verify_capture(0, 1).unwrap();
        ob.conn
            .execute_batch("INSERT INTO items VALUES(2,2,x'02')")
            .unwrap();
        // A reader whose snapshot is the latest commit holds a nonzero read
        // lock: it does not stop the full checkpoint below, but it stops the
        // next writer from restarting the log.
        let reader = Connection::open(&ob.path).unwrap();
        reader.execute_batch("BEGIN; SELECT * FROM items").unwrap();
        if !hold_reader {
            reader.execute_batch("ROLLBACK").unwrap();
        }
        let len = fs::metadata(ob.wal()).unwrap().len();
        let salt = salt1(&ob);
        assert_eq!(ob.verify_capture(0, 2).unwrap().pages.len(), 1);
        assert_eq!(
            fs::metadata(ob.wal()).unwrap().len(),
            len,
            "reuse checkpoint"
        );
        ob.conn
            .execute_batch("INSERT INTO items VALUES(3,3,x'03')")
            .unwrap();
        if hold_reader {
            assert_eq!(salt1(&ob), salt, "appended to the old generation");
            reader.execute_batch("ROLLBACK").unwrap();
        } else {
            assert_eq!(salt1(&ob), salt.wrapping_add(1), "restarted");
        }
        drop(reader);
        assert_eq!(ob.verify_capture(0, 3).unwrap().pages.len(), 1);
        ob.conn
            .execute_batch("INSERT INTO items VALUES(4,4,x'04')")
            .unwrap();
        assert_eq!(ob.verify_capture(0, 4).unwrap().pages.len(), 1);
    }
}

/// Review finding: with `journal_size_limit`, SQLite trims a restarted WAL.
/// The shrink belongs to the expected restart and must not fail capture.
#[test]
fn a_restart_that_trims_the_wal_is_accepted() {
    let mut ob = Object::incremental(1);
    ob.schema();
    ob.conn
        .execute_batch("PRAGMA journal_size_limit=0")
        .unwrap();
    for (turn, id) in [(1, 1), (2, 2)] {
        ob.conn
            .execute("INSERT INTO items VALUES(?1,1,x'01')", [id])
            .unwrap();
        ob.verify_capture(0, turn).unwrap();
    }
    let len = fs::metadata(ob.wal()).unwrap().len();
    let salt = salt1(&ob);
    ob.conn
        .execute_batch("INSERT INTO items VALUES(3,3,x'03')")
        .unwrap();
    assert!(
        fs::metadata(ob.wal()).unwrap().len() < len,
        "SQLite trimmed it"
    );
    assert_eq!(salt1(&ob), salt.wrapping_add(1));
    assert_eq!(ob.verify_capture(0, 3).unwrap().pages.len(), 1);
    // A shrink without a restart is still rejected.
    ob.conn
        .execute_batch("INSERT INTO items VALUES(4,4,x'04')")
        .unwrap();
    let wal = fs::OpenOptions::new().write(true).open(ob.wal()).unwrap();
    wal.set_len(fs::metadata(ob.wal()).unwrap().len() - 1)
        .unwrap();
    assert!(matches!(ob.capture(), Err(CaptureError::InvalidWal(_))));
}

/// Review finding: a large rolled-back spill leaves a big file; the next
/// capture of a small commit truncates it even below the frame threshold.
#[test]
fn a_rolled_back_spill_is_reclaimed_by_the_next_commit() {
    let _spill = spill_lock();
    let mut ob = Object::incremental(4);
    ob.schema();
    ob.conn
        .execute_batch(
            "PRAGMA cache_size=3; BEGIN;
        INSERT INTO items VALUES(1,1,zeroblob(400000)); ROLLBACK",
        )
        .unwrap();
    assert!(fs::metadata(ob.wal()).unwrap().len() > 32 + 16 * STRIDE);
    // The generation still has committed frames (the schema), so this
    // capture checkpoints and truncates although nothing new committed.
    assert!(ob.verify_capture(0, 1).is_none());
    assert_eq!(fs::metadata(ob.wal()).unwrap().len(), 0, "reclaimed");
    ob.conn
        .execute_batch("INSERT INTO items VALUES(2,2,x'02')")
        .unwrap();
    assert_eq!(ob.verify_capture(0, 2).unwrap().pages.len(), 1);
    assert!(fs::metadata(ob.wal()).unwrap().len() <= 32 + 16 * STRIDE);
    ob.conn
        .execute_batch("INSERT INTO items VALUES(3,3,x'03')")
        .unwrap();
    assert_eq!(ob.verify_capture(0, 3).unwrap().pages.len(), 1);
}

#[test]
fn a_large_transaction_truncates_instead_of_reusing() {
    let _spill = spill_lock();
    let mut ob = Object::incremental(4);
    ob.schema();
    ob.conn
        .execute_batch("INSERT INTO items VALUES(1,1,zeroblob(400000))")
        .unwrap();
    ob.verify_capture(0, 1).unwrap();
    assert_eq!(
        fs::metadata(ob.wal()).unwrap().len(),
        0,
        "oversized WAL truncated"
    );
    for turn in 2..=30 {
        ob.conn
            .execute("UPDATE items SET tag=?1", [turn as i64])
            .unwrap();
        ob.verify_capture(0, turn).unwrap();
        assert!(fs::metadata(ob.wal()).unwrap().len() <= 32 + 16 * STRIDE);
    }
}

#[test]
#[ignore = "capture-only timing loop"]
fn small_turn_capture_timing() {
    const TURNS: u32 = 4096;
    fn sample(incremental: bool) -> Duration {
        let mut ob = Object::new();
        if incremental {
            ob.capturer = Some(regional_log::WalCapture::new(&ob.path));
        }
        ob.conn
            .execute_batch("CREATE TABLE counter(n INTEGER); INSERT INTO counter VALUES(0)")
            .unwrap();
        ob.capture().unwrap().unwrap();
        let mut elapsed = Duration::ZERO;
        for _ in 0..TURNS {
            ob.conn.execute_batch("UPDATE counter SET n=n+1").unwrap();
            let start = Instant::now();
            let delta = ob.capture().unwrap().unwrap();
            elapsed += start.elapsed();
            assert_eq!(delta.pages.len(), 1);
        }
        elapsed / TURNS
    }
    for incremental in [false, true, true, false] {
        eprintln!(
            "incremental={incremental}, {TURNS} captures, {:?}/capture",
            sample(incremental)
        );
    }
}

#[test]
#[ignore = "commit latency comparison: in-place reuse against truncation"]
fn small_turn_commit_latency_reuse_vs_truncate() {
    const TURNS: usize = 4096;
    fn run(reuse: bool) -> (Duration, Duration) {
        let mut ob = Object::new();
        ob.capturer = Some(regional_log::WalCapture::new(&ob.path).with_checkpoint_frames(256));
        ob.conn
            .execute_batch("CREATE TABLE counter(n INTEGER); INSERT INTO counter VALUES(0)")
            .unwrap();
        ob.capture().unwrap().unwrap();
        let mut commits = Vec::with_capacity(TURNS);
        for turn in 0..TURNS {
            let start = Instant::now();
            ob.conn.execute_batch("UPDATE counter SET n=n+1").unwrap();
            commits.push(start.elapsed());
            ob.capture().unwrap().unwrap();
            if !reuse && turn % 256 == 255 {
                // The previous behavior: empty the file every 256 frames.
                ob.conn
                    .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
                    .unwrap();
                ob.capturer =
                    Some(regional_log::WalCapture::new(&ob.path).with_checkpoint_frames(256));
            }
        }
        commits.sort();
        (commits[TURNS / 2], commits[TURNS * 9 / 10])
    }
    for reuse in [false, true, false, true] {
        let (p50, p90) = run(reuse);
        eprintln!("reuse={reuse}: commit p50 {p50:?}, p90 {p90:?}");
    }
}
