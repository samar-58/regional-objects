//! Capture the current SQLite WAL generation before ending it with a checkpoint.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use rusqlite::{ffi, Connection};

use crate::PageDelta;

const WAL_VERSION: u32 = 3_007_000;
const WAL_HEADER: usize = 32;
const FRAME_HEADER: usize = 24;

/// Open a private on-disk object database with 4096-byte pages, FULL auto-vacuum,
/// WAL journaling, disabled automatic checkpoints and synchronous writes off.
/// Existing images must already have a compatible page size and auto-vacuum mode.
/// The replicated log supplies durability for this disposable local file.
/// SQLite may initialize the main file with a header before the first turn;
/// the first schema-creation delta includes page one and replays onto an empty image.
///
/// Use one connection per object file and exclude all other processes. Capture
/// each committed write before the next write, checkpoint, or connection close.
pub fn open_object_db(path: impl AsRef<Path>) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.pragma_update(None, "page_size", 4096)?;
    let vacuum: u32 = conn.pragma_query_value(None, "auto_vacuum", |r| r.get(0))?;
    // Reassigning FULL even when already enabled can commit a page-1 rewrite.
    if vacuum != 1 {
        conn.pragma_update(None, "auto_vacuum", "FULL")?;
    }
    let mode: String = conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0))?;
    let size: u32 = conn.pragma_query_value(None, "page_size", |r| r.get(0))?;
    let vacuum: u32 = conn.pragma_query_value(None, "auto_vacuum", |r| r.get(0))?;
    if mode != "wal" || size != 4096 || vacuum != 1 {
        return Err(rusqlite::Error::SqliteFailure(
            ffi::Error::new(ffi::SQLITE_ERROR),
            Some(format!("incompatible object database: journal_mode={mode}, page_size={size}, auto_vacuum={vacuum}")),
        ));
    }
    conn.pragma_update(None, "wal_autocheckpoint", 0)?;
    conn.pragma_update(None, "synchronous", "OFF")?;
    Ok(conn)
}

/// A capture failed before it could return a complete turn.
#[derive(Debug)]
pub enum CaptureError {
    Io(io::Error),
    Sqlite(rusqlite::Error),
    ActiveTransaction,
    InvalidWal(&'static str),
    IncompleteCheckpoint {
        busy: i64,
        log: i64,
        checkpointed: i64,
    },
    CommitBoundary {
        parsed: u64,
        sqlite: i64,
    },
}

impl fmt::Display for CaptureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "object WAL I/O: {e}"),
            Self::Sqlite(e) => write!(f, "object WAL checkpoint: {e}"),
            Self::ActiveTransaction => f.write_str("capture requires a finished transaction"),
            Self::InvalidWal(reason) => write!(f, "invalid WAL header: {reason}"),
            Self::IncompleteCheckpoint {
                busy,
                log,
                checkpointed,
            } => write!(
                f,
                "incomplete WAL checkpoint: busy={busy}, log={log}, checkpointed={checkpointed}"
            ),
            Self::CommitBoundary { parsed, sqlite } => write!(
                f,
                "last valid WAL commit is at frame {parsed}, SQLite reports {sqlite}"
            ),
        }
    }
}

impl std::error::Error for CaptureError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Sqlite(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for CaptureError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<rusqlite::Error> for CaptureError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite(e)
    }
}

fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

/// Capture committed pages in page-number order and truncate the WAL. Returns
/// `None` when the WAL contains no committed frames (including after rollback).
///
/// `db_path` must name the main database opened by [`open_object_db`]. Use a
/// single connection per file, with no other process accessing it and no open
/// transaction or active read cursor during capture. Call immediately after
/// every committed write, including initial schema creation. Never checkpoint,
/// close, or start another write between commit and capture. After an error,
/// resolve it before advancing the object. After success retain the delta
/// until replicated, since the checkpoint has consumed the source WAL.
pub fn capture(conn: &Connection, db_path: &Path) -> Result<Option<PageDelta>, CaptureError> {
    if !conn.is_autocommit() {
        return Err(CaptureError::ActiveTransaction);
    }
    let wal = sidecar(&fs::canonicalize(db_path)?, "-wal");
    let (commit, delta) = match File::open(wal) {
        Ok(file) => read_wal(BufReader::new(file))?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => (0, None),
        Err(e) => return Err(e.into()),
    };
    // TRUNCATE reports zero frames on success. PASSIVE preserves the WAL and
    // gives us SQLite's actual committed frame count before we discard it.
    let frames = checkpoint(conn, "PRAGMA main.wal_checkpoint(PASSIVE)")?;
    if u64::try_from(frames) != Ok(commit) {
        return Err(CaptureError::CommitBoundary {
            parsed: commit,
            sqlite: frames,
        });
    }
    checkpoint(conn, "PRAGMA main.wal_checkpoint(TRUNCATE)")?;
    Ok(delta)
}

fn checkpoint(conn: &Connection, sql: &str) -> Result<i64, CaptureError> {
    let (busy, log, checkpointed): (i64, i64, i64) =
        conn.query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    if busy != 0 || log < 0 || log != checkpointed {
        return Err(CaptureError::IncompleteCheckpoint {
            busy,
            log,
            checkpointed,
        });
    }
    Ok(log)
}

fn be_word(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes[..4].try_into().unwrap())
}

// Integer fields (including the stored sums) are always big-endian. The
// magic selects only the byte order of the words fed into this recurrence.
fn checksum(mut sums: [u32; 2], data: &[u8], big_endian: bool) -> [u32; 2] {
    let word = |bytes: &[u8]| {
        let bytes = bytes.try_into().unwrap();
        if big_endian {
            u32::from_be_bytes(bytes)
        } else {
            u32::from_le_bytes(bytes)
        }
    };
    for pair in data.chunks_exact(8) {
        sums[0] = sums[0].wrapping_add(word(&pair[..4])).wrapping_add(sums[1]);
        sums[1] = sums[1].wrapping_add(word(&pair[4..])).wrapping_add(sums[0]);
    }
    sums
}

fn stored_sums(bytes: &[u8]) -> [u32; 2] {
    [be_word(bytes), be_word(&bytes[4..])]
}

fn read_wal(mut reader: impl BufRead) -> Result<(u64, Option<PageDelta>), CaptureError> {
    if reader.fill_buf()?.is_empty() {
        return Ok((0, None));
    }
    let mut header = [0; WAL_HEADER];
    reader.read_exact(&mut header)?;
    let big_endian = match be_word(&header) {
        0x377f0682 => false,
        0x377f0683 => true,
        _ => return Err(CaptureError::InvalidWal("magic")),
    };
    if be_word(&header[4..]) != WAL_VERSION {
        return Err(CaptureError::InvalidWal("unsupported format version"));
    }
    let page_size = be_word(&header[8..]);
    if !(512..=65536).contains(&page_size) || !page_size.is_power_of_two() {
        return Err(CaptureError::InvalidWal("page size"));
    }
    let mut sums = checksum([0; 2], &header[..24], big_endian);
    if sums != stored_sums(&header[24..]) {
        return Err(CaptureError::InvalidWal("checksum"));
    }

    let mut frame = vec![0; FRAME_HEADER + page_size as usize];
    let mut pending = BTreeMap::<u32, Vec<u8>>::new();
    let mut committed = BTreeMap::new();
    let mut commit = 0;
    let mut db_pages = 0;
    for number in 1u64.. {
        match reader.read_exact(&mut frame) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e.into()),
        }
        let pgno = be_word(&frame);
        if pgno == 0 || frame[8..16] != header[16..24] {
            break;
        }
        let image = &frame[FRAME_HEADER..];
        sums = checksum(sums, &frame[..8], big_endian);
        sums = checksum(sums, image, big_endian);
        if sums != stored_sums(&frame[16..24]) {
            break;
        }
        image.clone_into(pending.entry(pgno).or_default());
        let size = be_word(&frame[4..]);
        if size != 0 {
            committed.append(&mut pending);
            db_pages = size;
            commit = number;
        }
    }
    if commit == 0 {
        return Ok((0, None));
    }
    // A cache spill can write pages later discarded by FULL auto-vacuum.
    let pages = committed
        .into_iter()
        .take_while(|(pgno, _)| *pgno <= db_pages)
        .collect();
    Ok((
        commit,
        Some(PageDelta {
            page_size,
            db_pages,
            pages,
        }),
    ))
}

/// Install a materialized image in an exclusively owned, closed database file.
/// All connections must be closed and no other process may access this file.
/// An empty image starts a fresh object. Retry a failed restore before opening.
pub fn restore_object_db(path: impl AsRef<Path>, image: &[u8]) -> io::Result<()> {
    let path = path.as_ref();
    // Stage in the same directory for atomic rename. create_new avoids
    // overwriting a sibling object or following an existing temporary symlink.
    let mut attempt = 0u64;
    let (tmp, mut file) = loop {
        let tmp = path.with_file_name(format!(
            ".regional-restore-{}-{attempt}",
            std::process::id()
        ));
        match File::create_new(&tmp) {
            Ok(file) => break (tmp, file),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => attempt += 1,
            Err(e) => return Err(e),
        }
    };
    let install = || {
        file.write_all(image)?;
        drop(file);
        for suffix in ["-wal", "-shm", "-journal"] {
            match fs::remove_file(sidecar(path, suffix)) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                result => result?,
            }
        }
        fs::rename(&tmp, path)
    };
    let result = install();
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    const STRIDE: usize = FRAME_HEADER + 512;
    // Precomputed SQL-format vectors, including the header and seven cumulative
    // frame checksums. These fixtures do not use the implementation to encode them.
    const LITTLE: [(u32, u32); 8] = [
        (0xadcf0313, 0x4db8dab8),
        (0x7ac9e4bf, 0xab9192e3),
        (0x04dc8b95, 0x8fa98b20),
        (0x7bd46b3d, 0x1e4b1d65),
        (0xeec14b81, 0xfae328f0),
        (0xcc3ce827, 0xad9b4cb5),
        (0x8d397727, 0xb4229572),
        (0xb3977363, 0x7220e19d),
    ];
    const BIG: [(u32, u32); 8] = [
        (0x1604cfb0, 0xbcddba51),
        (0x89cc7e0a, 0x685dacd6),
        (0xddddb5d8, 0xd89c4bb4),
        (0x7bd0fd5b, 0xec1068b9),
        (0x41cf48ab, 0x4000761d),
        (0x8cb8dfe4, 0x3a243342),
        (0xf1056fde, 0x947129d9),
        (0x230bb870, 0xec5f702f),
    ];

    fn fixture(big: bool) -> Vec<u8> {
        let sums = if big { BIG } else { LITTLE };
        let magic = 0x377f0682 + u32::from(big);
        let mut wal = Vec::new();
        for word in [magic, WAL_VERSION, 512, 7, 1234, 4321, sums[0].0, sums[0].1] {
            wal.extend(word.to_be_bytes());
        }
        let frames = [
            (1, 0, 0x11),
            (4, 0, 0x22),
            (1, 2, 0x33),
            (1, 0, 0x44),
            (2, 2, 0x55),
            (1, 0, 0x66),
            (2, 2, 0x77),
        ];
        for ((pgno, size, byte), (a, b)) in frames.into_iter().zip(&sums[1..]) {
            for word in [pgno, size, 1234, 4321, *a, *b] {
                wal.extend(word.to_be_bytes());
            }
            wal.extend([byte; 512]);
        }
        wal
    }

    #[test]
    fn both_checksum_orders_and_last_committed_image() {
        for big in [false, true] {
            let wal = fixture(big);
            // Frame four overwrites page one without committing. Page four was
            // spilled before the first commit shrank the database to two pages.
            let (commit, delta) = read_wal(&wal[..WAL_HEADER + 4 * STRIDE]).unwrap();
            let delta = delta.unwrap();
            assert_eq!((commit, delta.page_size, delta.db_pages), (3, 512, 2));
            assert_eq!(delta.pages, [(1, vec![0x33; 512])]);
            let (commit, delta) = read_wal(wal.as_slice()).unwrap();
            assert_eq!(commit, 7);
            assert_eq!(
                delta.unwrap().pages,
                [(1, vec![0x66; 512]), (2, vec![0x77; 512])]
            );
        }
    }

    #[test]
    fn stale_generation_and_invalid_tails_stop_the_scan() {
        let wal = fixture(false);
        let cut = WAL_HEADER + 3 * STRIDE;
        let expected = read_wal(&wal[..cut]).unwrap();
        // A restarted WAL overwrote the header and the first three frames. The
        // old tail can still contain complete commit records at the same offsets.
        let mut restarted = wal.clone();
        restarted[16] ^= 1;
        let mut sums = checksum([0; 2], &restarted[..24], false);
        restarted[24..32].copy_from_slice(&[sums[0].to_be_bytes(), sums[1].to_be_bytes()].concat());
        let salts: [u8; 8] = restarted[16..24].try_into().unwrap();
        for frame in restarted[WAL_HEADER..cut].chunks_exact_mut(STRIDE) {
            frame[8..16].copy_from_slice(&salts);
            sums = checksum(
                checksum(sums, &frame[..8], false),
                &frame[FRAME_HEADER..],
                false,
            );
            frame[16..24].copy_from_slice(&[sums[0].to_be_bytes(), sums[1].to_be_bytes()].concat());
        }
        assert_eq!(read_wal(restarted.as_slice()).unwrap(), expected);

        // Isolate salt checks (each salt, even with matching checksums), frame
        // checksums, body corruption and partial final frames.
        for offset in [8, 12, 16, 20, FRAME_HEADER + 1] {
            let mut damaged = wal.clone();
            damaged[cut + offset] ^= 1;
            assert_eq!(read_wal(damaged.as_slice()).unwrap(), expected);
        }
        assert_eq!(read_wal(&wal[..cut + STRIDE + 17]).unwrap(), expected);
        assert_eq!(
            read_wal(&wal[..WAL_HEADER + 2 * STRIDE]).unwrap(),
            (0, None)
        );
        assert_eq!(read_wal(&[][..]).unwrap(), (0, None));
    }

    #[test]
    fn malformed_headers_are_errors() {
        let wal = fixture(false);
        for (offset, value) in [
            (0, 123u32),
            (4, 1),
            (8, 0),
            (8, 513),
            (8, 131072),
            (24, 0),
            (28, 0),
        ] {
            let mut damaged = wal.clone();
            damaged[offset..offset + 4].copy_from_slice(&value.to_be_bytes());
            assert!(matches!(
                read_wal(damaged.as_slice()),
                Err(CaptureError::InvalidWal(_))
            ));
        }
        assert!(read_wal(&wal[..31]).is_err());
    }
}
