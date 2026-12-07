//! Capture SQLite WAL frames for replication.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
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

/// Captures newly committed pages from one exclusively owned object database.
/// Use the same connection and transaction preconditions as [`capture`]. Discard
/// the local database and capturer on error.
pub struct WalCapture {
    db_path: PathBuf,
    wal_path: Option<PathBuf>,
    wal: Option<TrackedWal>,
    cursor: Option<CommitCursor>,
    /// Salts the next capture must find after a checkpoint that started a
    /// new generation (TRUNCATE, or an observed in-place restart).
    checkpoint_salts: Option<[u8; 8]>,
    /// Salts of a generation this capturer read completely and then fully
    /// checkpointed in place. SQLite may restart that generation once, on
    /// the next write, overwriting the file from frame 1 (salt-1 plus one).
    reuse_from: Option<[u8; 8]>,
    checkpoint_frames: u32,
}

struct TrackedWal {
    file: File,
    len: u64,
    #[cfg(unix)]
    identity: (u64, u64),
}

impl TrackedWal {
    fn open(path: &Path) -> io::Result<Self> {
        // An open file pins its inode on Unix. SQLite's Windows VFS already
        // denies FILE_SHARE_DELETE while its connection has the WAL open.
        let file = File::open(path)?;
        let meta = file.metadata()?;
        Ok(Self {
            len: meta.len(),
            #[cfg(unix)]
            identity: {
                use std::os::unix::fs::MetadataExt;
                (meta.dev(), meta.ino())
            },
            file,
        })
    }

    /// Re-read the length. Returns whether the file shrank, which the caller
    /// accepts only for an expected in-place restart (SQLite trims a
    /// restarted WAL to `journal_size_limit`).
    fn refresh(&mut self, path: &Path) -> Result<bool, CaptureError> {
        let meta = fs::metadata(path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if self.identity != (meta.dev(), meta.ino()) {
                return Err(CaptureError::InvalidWal("file was replaced"));
            }
        }
        let shrank = meta.len() < self.len;
        self.len = meta.len();
        Ok(shrank)
    }
}

#[derive(Clone, Copy)]
struct CommitCursor {
    header: WalHeader,
    frame: u32,
    sums: [u32; 2],
}

impl WalCapture {
    /// Checkpoint after more than 1024 committed frames have accumulated.
    pub fn new(db_path: impl AsRef<Path>) -> Self {
        Self {
            db_path: db_path.as_ref().to_owned(),
            wal_path: None,
            wal: None,
            cursor: None,
            checkpoint_salts: None,
            reuse_from: None,
            checkpoint_frames: 1024,
        }
    }

    /// Checkpoint once the current generation contains more than `frames`
    /// committed frames.
    ///
    /// The checkpoint keeps the WAL file: SQLite then restarts the log in
    /// place on the next write, overwriting old frames instead of growing a
    /// truncated file again, which on some file systems means allocating
    /// fresh blocks on every commit. A WAL that grew past twice the
    /// threshold (a large transaction or rolled-back spill) is truncated
    /// instead, at the next capture that reads a commit, so after such a
    /// capture the file is at most twice the threshold plus one generation's
    /// last transaction. Rolled-back spills with no later commit keep their
    /// space until then.
    ///
    /// A restart is recognized by SQLite incrementing salt-1. When its 32-bit
    /// checkpoint counter wraps (after 2^32 restarts of one file) SQLite
    /// draws fresh salts instead; that capture fails safely as a changed
    /// generation, and the caller discards the local copy.
    pub fn with_checkpoint_frames(mut self, frames: u32) -> Self {
        self.checkpoint_frames = frames;
        self
    }

    /// Pages written by transactions committed since the previous capture.
    pub fn capture(&mut self, conn: &Connection) -> Result<Option<PageDelta>, CaptureError> {
        if !conn.is_autocommit()
            || conn.transaction_state(None::<&str>)? != rusqlite::TransactionState::None
        {
            return Err(CaptureError::ActiveTransaction);
        }
        if self.wal_path.is_none() {
            self.wal_path = Some(sidecar(&fs::canonicalize(&self.db_path)?, "-wal"));
        }
        let path = self.wal_path.as_ref().unwrap();
        let mut shrank = false;
        let wal = match &mut self.wal {
            Some(wal) => {
                shrank = wal.refresh(path)?;
                wal
            }
            None => match TrackedWal::open(path) {
                Ok(wal) => self.wal.insert(wal),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    if sqlite_file(conn, ffi::SQLITE_FCNTL_JOURNAL_POINTER)?.is_some() {
                        return Err(CaptureError::InvalidWal("open WAL is missing"));
                    }
                    return Ok(None);
                }
                Err(e) => return Err(e.into()),
            },
        };
        let index = WalIndex::read(conn)?;
        if let Some(old) = self.reuse_from {
            if index.salts != old {
                // SQLite restarted the checkpointed generation in place. One
                // restart, and only after our checkpoint, is expected: every
                // frame it overwrote was captured and backfilled. Anything
                // else could hide a commit.
                if !restarted_once(old, index.salts) {
                    return Err(CaptureError::InvalidWal(
                        "generation changed after checkpoint",
                    ));
                }
                self.reuse_from = None;
                self.cursor = None;
                self.checkpoint_salts = Some(index.salts);
            }
        }
        // SQLite trims a restarted WAL (to `journal_size_limit`) at the
        // first commit of the new generation, which may come after a capture
        // that saw only a rolled-back spill. Nothing of an accepted new
        // generation has been consumed yet: it is read from its header and
        // validated through `index.frame`, so a shorter file hides nothing.
        let fresh_generation = self.cursor.is_none() && self.checkpoint_salts == Some(index.salts);
        if shrank && !fresh_generation {
            return Err(CaptureError::InvalidWal("file was truncated"));
        }
        if self
            .checkpoint_salts
            .is_some_and(|salts| salts != index.salts)
        {
            return Err(CaptureError::InvalidWal(
                "generation changed after checkpoint",
            ));
        }
        if wal.len == 0 {
            if index.frame != 0 {
                return Err(CaptureError::InvalidWal("missing committed frames"));
            }
            return Ok(None);
        }
        wal.file.rewind()?;
        let header = WalHeader::read(&mut wal.file)?;
        let mut previous = self.cursor.unwrap_or(CommitCursor {
            header,
            frame: 0,
            sums: header.sums,
        });
        if previous.header != header {
            return Err(CaptureError::InvalidWal("generation changed"));
        }
        if index.frame < previous.frame {
            return Err(CaptureError::InvalidWal("commit boundary moved backwards"));
        }
        // With only a rolled-back first spill SQLite has not published any
        // frames or salts yet. The first real commit may choose fresh salts.
        if index.frame == 0 {
            return Ok(None);
        }
        let delta = previous.read_to(&mut wal.file, wal.len, &index)?;
        let stride = (FRAME_HEADER as u64) + u64::from(header.page_size);
        let reuse_limit = WAL_HEADER as u64 + 2 * u64::from(self.checkpoint_frames.max(1)) * stride;
        // A file past the limit (a large transaction, or a rolled-back spill
        // before this commit) is truncated whatever the frame count.
        let oversize = wal.len > reuse_limit;
        if index.frame > self.checkpoint_frames && !oversize {
            // Backfill everything and keep the file. With every frame
            // backfilled, SQLite's next writer restarts the log at frame 1.
            let backfilled = checkpoint(conn, "PRAGMA main.wal_checkpoint(PASSIVE)")?;
            if backfilled != i64::from(index.frame) {
                return Err(CaptureError::CommitBoundary {
                    parsed: u64::from(index.frame),
                    sqlite: backfilled,
                });
            }
            self.checkpoint_salts = None;
            self.reuse_from = Some(index.salts);
            self.cursor = Some(previous);
        } else if index.frame > self.checkpoint_frames || oversize {
            let remaining = checkpoint(conn, "PRAGMA main.wal_checkpoint(TRUNCATE)")?;
            if remaining != 0 {
                return Err(CaptureError::InvalidWal("checkpoint did not truncate"));
            }
            // SQLite publishes the salts of the upcoming generation at TRUNCATE.
            // Remember them so a second, external reset cannot hide a lost turn.
            self.checkpoint_salts = Some(WalIndex::read(conn)?.salts);
            self.reuse_from = None;
            self.cursor = None;
            wal.len = 0;
        } else {
            self.checkpoint_salts = None;
            self.cursor = Some(previous);
        }
        Ok(delta)
    }
}

/// Whether `next` is the generation SQLite starts when it restarts the log
/// after `old`: salt-1 incremented by one (big-endian), salt-2 fresh.
fn restarted_once(old: [u8; 8], next: [u8; 8]) -> bool {
    let salt1 = |s: [u8; 8]| u32::from_be_bytes(s[..4].try_into().unwrap());
    salt1(next) == salt1(old).wrapping_add(1)
}

impl CommitCursor {
    /// Read only the published interval (self.frame, index.frame]. SQLite may
    /// overwrite anything beyond it before publishing the next commit.
    fn read_to(
        &mut self,
        file: &mut (impl Read + Seek),
        len: u64,
        index: &WalIndex,
    ) -> Result<Option<PageDelta>, CaptureError> {
        if self.header.salts != index.salts
            || self.header.page_size != index.page_size
            || self.header.big_endian != index.big_endian
        {
            return Err(CaptureError::InvalidWal("WAL and index headers disagree"));
        }

        let stride = FRAME_HEADER + self.header.page_size as usize;
        let end = |frame: u32| WAL_HEADER as u64 + u64::from(frame) * stride as u64;
        if len < end(index.frame) {
            return Err(CaptureError::InvalidWal("missing committed frames"));
        }
        let mut sums = self.sums;
        let mut pages = BTreeMap::new();
        if index.frame > self.frame {
            file.seek(SeekFrom::Start(end(self.frame)))?;
            let mut reader = BufReader::new(file.take(end(index.frame) - end(self.frame)));
            let mut frame = vec![0; stride];
            let mut final_size = 0;
            for _ in self.frame..index.frame {
                reader.read_exact(&mut frame)?;
                let (pgno, size, next_sums) = self
                    .header
                    .frame(&frame, sums)
                    .ok_or(CaptureError::InvalidWal("invalid committed frame"))?;
                sums = next_sums;
                if pgno <= index.db_pages {
                    frame[FRAME_HEADER..].clone_into(pages.entry(pgno).or_default());
                }
                final_size = size;
            }
            if final_size == 0 || final_size != index.db_pages {
                return Err(CaptureError::InvalidWal(
                    "final commit size disagrees with index",
                ));
            }
        }
        if sums != index.sums {
            return Err(CaptureError::InvalidWal(
                "final frame checksum disagrees with index",
            ));
        }
        let advanced = index.frame > self.frame;
        self.frame = index.frame;
        self.sums = sums;
        Ok(advanced.then(|| PageDelta {
            page_size: self.header.page_size,
            db_pages: index.db_pages,
            pages: pages.into_iter().collect(),
        }))
    }
}

// SQLite's documented WAL-index header layout (walformat.html). The committed
// extent is independent of physical EOF: rolled-back cache spills may extend
// well beyond it. Use SQLite's existing mapping; opening and closing -shm
// ourselves could release SQLite's process-wide POSIX locks.
struct WalIndex {
    frame: u32,
    db_pages: u32,
    sums: [u32; 2],
    salts: [u8; 8],
    page_size: u32,
    big_endian: bool,
}

// sqlite3_file_control returns VFS handles owned by the borrowed connection.
// A pager with no open journal can return a handle with a null methods table.
fn sqlite_file(
    conn: &Connection,
    operation: i32,
) -> Result<Option<std::ptr::NonNull<ffi::sqlite3_file>>, CaptureError> {
    debug_assert!(matches!(
        operation,
        ffi::SQLITE_FCNTL_FILE_POINTER | ffi::SQLITE_FCNTL_JOURNAL_POINTER
    ));
    let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
    // SAFETY: both file-pointer operations take a writable sqlite3_file**.
    unsafe {
        let rc = ffi::sqlite3_file_control(
            conn.handle(),
            c"main".as_ptr(),
            operation,
            (&raw mut file).cast(),
        );
        if rc != ffi::SQLITE_OK {
            return Err(rusqlite::Error::SqliteFailure(ffi::Error::new(rc), None).into());
        }
        Ok(std::ptr::NonNull::new(file).filter(|p| !p.as_ref().pMethods.is_null()))
    }
}

impl WalIndex {
    fn read(conn: &Connection) -> Result<Self, CaptureError> {
        // SAFETY: the connection borrow keeps the main sqlite3_file and its VFS
        // alive. Region 0 of the standard WAL index is 32 KiB. Request an
        // existing mapping only, copy both 48-byte headers, and retain no raw
        // pointers. Capture requires exclusive ownership and a finished turn.
        let (first, second) = unsafe {
            let file = sqlite_file(conn, ffi::SQLITE_FCNTL_FILE_POINTER)?
                .ok_or(CaptureError::InvalidWal("missing main file handle"))?;
            let db_file = file.as_ptr();
            let methods = &*file.as_ref().pMethods;
            if methods.iVersion < 2 {
                return Err(CaptureError::InvalidWal("VFS lacks shared memory"));
            }
            let map = methods
                .xShmMap
                .ok_or(CaptureError::InvalidWal("VFS lacks xShmMap"))?;
            let barrier = methods
                .xShmBarrier
                .ok_or(CaptureError::InvalidWal("VFS lacks xShmBarrier"))?;
            let mut region = std::ptr::null_mut();
            let rc = map(db_file, 0, 32768, 0, &mut region);
            if rc != ffi::SQLITE_OK {
                return Err(rusqlite::Error::SqliteFailure(ffi::Error::new(rc), None).into());
            }
            if region.is_null() {
                return Err(CaptureError::InvalidWal("missing WAL index"));
            }
            let headers = region.cast::<[u8; 48]>();
            let first = headers.read_volatile();
            barrier(db_file);
            (first, headers.add(1).read_volatile())
        };
        let word = |at: usize| u32::from_ne_bytes(first[at..at + 4].try_into().unwrap());
        if first != second
            || word(0) != WAL_VERSION
            || first[12] != 1
            || checksum([0; 2], &first[..40], cfg!(target_endian = "big")) != [word(40), word(44)]
        {
            return Err(CaptureError::InvalidWal("invalid WAL index header"));
        }
        let size = u16::from_ne_bytes(first[14..16].try_into().unwrap());
        Ok(Self {
            frame: word(16),
            db_pages: word(20),
            sums: [word(24), word(28)],
            salts: first[32..40].try_into().unwrap(),
            page_size: if size == 1 { 65536 } else { u32::from(size) },
            big_endian: first[13] != 0,
        })
    }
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
    for pair in data.as_chunks::<8>().0 {
        sums[0] = sums[0].wrapping_add(word(&pair[..4])).wrapping_add(sums[1]);
        sums[1] = sums[1].wrapping_add(word(&pair[4..])).wrapping_add(sums[0]);
    }
    sums
}

fn stored_sums(bytes: &[u8]) -> [u32; 2] {
    [be_word(bytes), be_word(&bytes[4..])]
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct WalHeader {
    salts: [u8; 8],
    page_size: u32,
    big_endian: bool,
    sums: [u32; 2],
}

impl WalHeader {
    fn read(mut reader: impl Read) -> Result<Self, CaptureError> {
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
        let sums = checksum([0; 2], &header[..24], big_endian);
        if sums != stored_sums(&header[24..]) {
            return Err(CaptureError::InvalidWal("checksum"));
        }

        Ok(Self {
            salts: header[16..24].try_into().unwrap(),
            page_size,
            big_endian,
            sums,
        })
    }

    fn frame(&self, frame: &[u8], prior: [u32; 2]) -> Option<(u32, u32, [u32; 2])> {
        let pgno = be_word(frame);
        if pgno == 0 || frame[8..16] != self.salts {
            return None;
        }
        let sums = checksum(prior, &frame[..8], self.big_endian);
        let sums = checksum(sums, &frame[FRAME_HEADER..], self.big_endian);
        (sums == stored_sums(&frame[16..24])).then(|| (pgno, be_word(&frame[4..]), sums))
    }
}

fn read_wal(mut reader: impl BufRead) -> Result<(u64, Option<PageDelta>), CaptureError> {
    if reader.fill_buf()?.is_empty() {
        return Ok((0, None));
    }
    let header = WalHeader::read(&mut reader)?;
    let page_size = header.page_size;
    let mut sums = header.sums;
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
        let Some((pgno, size, next_sums)) = header.frame(&frame, sums) else {
            break;
        };
        sums = next_sums;
        frame[FRAME_HEADER..].clone_into(pending.entry(pgno).or_default());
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
    fn unpublished_frame_is_read_when_its_transaction_commits() {
        for big in [false, true] {
            let wal = fixture(big);
            let header = WalHeader::read(&wal[..]).unwrap();
            let mut cursor = CommitCursor {
                header,
                frame: 0,
                sums: header.sums,
            };
            let (a, b) = if big { BIG[3] } else { LITTLE[3] };
            let mut index = WalIndex {
                frame: 3,
                db_pages: 2,
                sums: [a, b],
                salts: header.salts,
                page_size: 512,
                big_endian: big,
            };
            // Frame 4 contains the first page of the next transaction. It is
            // already on disk when SQLite's committed boundary is still 3.
            let mut source = io::Cursor::new(&wal[..WAL_HEADER + 4 * STRIDE]);
            let len = source.get_ref().len() as u64;
            let first = cursor.read_to(&mut source, len, &index).unwrap().unwrap();
            assert_eq!(first.pages, [(1, vec![0x33; 512])]);
            assert_eq!(source.position(), (WAL_HEADER + 3 * STRIDE) as u64);
            assert!(cursor.read_to(&mut source, len, &index).unwrap().is_none());

            let (a, b) = if big { BIG[5] } else { LITTLE[5] };
            index.frame = 5;
            index.sums = [a, b];
            let mut source = io::Cursor::new(wal.as_slice());
            let next = cursor
                .read_to(&mut source, wal.len() as u64, &index)
                .unwrap()
                .unwrap();
            assert_eq!(next.pages, [(1, vec![0x44; 512]), (2, vec![0x55; 512])]);
            assert_eq!(source.position(), (WAL_HEADER + 5 * STRIDE) as u64);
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
        for frame in restarted[WAL_HEADER..cut].as_chunks_mut::<STRIDE>().0 {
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
