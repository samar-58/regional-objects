//! In-memory page-tracking SQLite VFS for disposable local object copies.
//!
//! Durability for v2 objects comes from the replicated log rather than local
//! disk files. Running an owned object's SQLite connection on a private
//! in-memory VFS eliminates local `.sqlite`/`-wal`/`-shm` file I/O, OS page
//! cache / fsync contention with replicas, WAL re-reads, frame checksumming,
//! local checkpoints, and background eviction unlinks.
//!
//! Every `xWrite` records the touched 1-based page numbers directly; after a
//! transaction commits, [`MemCapture::capture`] emits the exact [`PageDelta`]
//! of modified pages and final page count.

use std::collections::{BTreeSet, HashMap};
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use rusqlite::{ffi, Connection, OpenFlags};

use crate::wal::CaptureError;
use crate::PageDelta;

const VFS_NAME: &str = "regional_mem";
const DEFAULT_PAGE_SIZE: usize = 4096;
const MAX_SIZE_HINT: usize = 16 * 1024 * 1024;

#[derive(Default)]
struct MemPageStore {
    page_size: usize,
    data: Vec<u8>,
    /// 1-based page numbers written since the last capture or clear.
    dirty: BTreeSet<u32>,
    /// Set when `xTruncate` altered the file size since the last capture or clear.
    truncated: bool,
}

impl MemPageStore {
    fn new(initial: Option<&[u8]>) -> Self {
        let mut data = match initial {
            Some(bytes) if !bytes.is_empty() => bytes.to_vec(),
            _ => Vec::new(),
        };
        let page_size = if data.len() >= 100 {
            let ps = match u16::from_be_bytes([data[16], data[17]]) {
                1 => 65536usize,
                n => n as usize,
            };
            // Normalize legacy WAL-mode images (header bytes 18/19 == 2) to
            // rollback format 1 so this VFS (no shm/wal) can open and mutate
            // them cleanly. The next write updates page 1 as usual.
            if data[18] == 2 || data[19] == 2 {
                data[18] = 1;
                data[19] = 1;
            }
            if ps.is_power_of_two() && (512..=65536).contains(&ps) {
                ps
            } else {
                DEFAULT_PAGE_SIZE
            }
        } else {
            DEFAULT_PAGE_SIZE
        };
        Self {
            page_size,
            data,
            dirty: BTreeSet::new(),
            truncated: false,
        }
    }

    fn scratch() -> Self {
        Self {
            page_size: DEFAULT_PAGE_SIZE,
            data: Vec::new(),
            dirty: BTreeSet::new(),
            truncated: false,
        }
    }

    fn clear_dirty(&mut self) {
        self.dirty.clear();
        self.truncated = false;
    }
}

/// Captures newly committed pages from a connection opened with
/// [`open_mem_object_db`].
pub struct MemCapture {
    store: Arc<Mutex<MemPageStore>>,
}

impl MemCapture {
    /// Pages written by transactions committed since the previous capture.
    pub fn capture(&mut self, conn: &Connection) -> Result<Option<PageDelta>, CaptureError> {
        if !conn.is_autocommit()
            || conn.transaction_state(None::<&str>)? != rusqlite::TransactionState::None
        {
            return Err(CaptureError::ActiveTransaction);
        }
        let mut store = self.store.lock().unwrap_or_else(|e| e.into_inner());
        if store.dirty.is_empty() && !store.truncated {
            return Ok(None);
        }
        let page_size = store.page_size;
        if page_size == 0 || !store.data.len().is_multiple_of(page_size) {
            return Err(CaptureError::InvalidWal(
                "in-memory database size is not a whole number of pages",
            ));
        }
        let db_pages = u32::try_from(store.data.len() / page_size)
            .map_err(|_| CaptureError::InvalidWal("in-memory database page count overflow"))?;
        let dirty = std::mem::take(&mut store.dirty);
        store.truncated = false;
        let mut pages = Vec::with_capacity(dirty.len());
        for pgno in dirty {
            if pgno >= 1 && pgno <= db_pages {
                let start = (pgno as usize - 1) * page_size;
                pages.push((pgno, store.data[start..start + page_size].to_vec()));
            }
        }
        Ok(Some(PageDelta {
            page_size: page_size as u32,
            db_pages,
            pages,
        }))
    }

    /// Discard tracked dirty pages after a rolled-back or read-only stage.
    /// SQLite's `MEMORY` rollback journal already restored pre-transaction
    /// bytes in `store.data`.
    pub fn clear_dirty(&mut self) {
        let mut store = self.store.lock().unwrap_or_else(|e| e.into_inner());
        store.clear_dirty();
    }

    /// Copy of the current full database image (for diagnostics and tests).
    pub fn snapshot(&self) -> Vec<u8> {
        self.store
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .data
            .clone()
    }
}

/// Global handoff table from [`open_mem_object_db`] to SQLite's `xOpen`.
/// Entries live only for the duration of one `Connection::open_with_flags_and_vfs`.
static PENDING: OnceLock<Mutex<HashMap<String, Arc<Mutex<MemPageStore>>>>> = OnceLock::new();
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

fn pending_map() -> &'static Mutex<HashMap<String, Arc<Mutex<MemPageStore>>>> {
    PENDING.get_or_init(|| Mutex::new(HashMap::new()))
}

struct PendingGuard(Option<String>);
impl Drop for PendingGuard {
    fn drop(&mut self) {
        if let Some(name) = self.0.take() {
            let _ = pending_map()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&name);
        }
    }
}

/// State attached to the registered `sqlite3_vfs::pAppData`.
struct VfsAppData {
    parent: *mut ffi::sqlite3_vfs,
}

#[repr(C)]
struct MemVfsFile {
    base: ffi::sqlite3_file,
    store: *mut Arc<Mutex<MemPageStore>>,
    track_dirty: bool,
}

static MEM_IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 1,
    xClose: Some(mem_close),
    xRead: Some(mem_read),
    xWrite: Some(mem_write),
    xTruncate: Some(mem_truncate),
    xSync: Some(mem_sync),
    xFileSize: Some(mem_file_size),
    xLock: Some(mem_lock),
    xUnlock: Some(mem_unlock),
    xCheckReservedLock: Some(mem_check_reserved_lock),
    xFileControl: Some(mem_file_control),
    xSectorSize: Some(mem_sector_size),
    xDeviceCharacteristics: Some(mem_device_characteristics),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};

unsafe fn as_mem_file<'a>(file: *mut ffi::sqlite3_file) -> &'a mut MemVfsFile {
    &mut *(file as *mut MemVfsFile)
}

unsafe extern "C" fn mem_close(file: *mut ffi::sqlite3_file) -> c_int {
    let mf = as_mem_file(file);
    if !mf.store.is_null() {
        let _ = Box::from_raw(mf.store);
        mf.store = ptr::null_mut();
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn mem_read(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    amt: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    if amt <= 0 {
        return ffi::SQLITE_OK;
    }
    if offset < 0 {
        return ffi::SQLITE_IOERR_READ;
    }
    let mf = as_mem_file(file);
    if mf.store.is_null() {
        return ffi::SQLITE_IOERR_READ;
    }
    let out = std::slice::from_raw_parts_mut(buf as *mut u8, amt as usize);
    let store = (*mf.store).lock().unwrap_or_else(|e| e.into_inner());
    let off = offset as usize;
    if off >= store.data.len() {
        out.fill(0);
        return ffi::SQLITE_IOERR_SHORT_READ;
    }
    let avail = (store.data.len() - off).min(out.len());
    out[..avail].copy_from_slice(&store.data[off..off + avail]);
    if avail < out.len() {
        out[avail..].fill(0);
        return ffi::SQLITE_IOERR_SHORT_READ;
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn mem_write(
    file: *mut ffi::sqlite3_file,
    buf: *const c_void,
    amt: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    if amt <= 0 {
        return ffi::SQLITE_OK;
    }
    if offset < 0 {
        return ffi::SQLITE_IOERR_WRITE;
    }
    let mf = as_mem_file(file);
    if mf.store.is_null() {
        return ffi::SQLITE_IOERR_WRITE;
    }
    let src = std::slice::from_raw_parts(buf as *const u8, amt as usize);
    let mut store = (*mf.store).lock().unwrap_or_else(|e| e.into_inner());
    let off = offset as usize;
    let Some(end) = off.checked_add(src.len()) else {
        return ffi::SQLITE_IOERR_WRITE;
    };
    if end > store.data.len() {
        store.data.resize(end, 0);
    }
    store.data[off..end].copy_from_slice(src);
    if mf.track_dirty && store.page_size > 0 {
        let first_pg = (off / store.page_size) as u32 + 1;
        let last_pg = ((end - 1) / store.page_size) as u32 + 1;
        for pg in first_pg..=last_pg {
            store.dirty.insert(pg);
        }
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn mem_truncate(file: *mut ffi::sqlite3_file, size: ffi::sqlite3_int64) -> c_int {
    if size < 0 {
        return ffi::SQLITE_IOERR_TRUNCATE;
    }
    let mf = as_mem_file(file);
    if mf.store.is_null() {
        return ffi::SQLITE_IOERR_TRUNCATE;
    }
    let mut store = (*mf.store).lock().unwrap_or_else(|e| e.into_inner());
    let new_len = size as usize;
    if new_len != store.data.len() {
        store.data.truncate(new_len);
        if mf.track_dirty && store.page_size > 0 {
            let max_pg = (store.data.len() / store.page_size) as u32;
            store.dirty.retain(|&pg| pg <= max_pg);
            store.truncated = true;
        }
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn mem_sync(_file: *mut ffi::sqlite3_file, _flags: c_int) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn mem_file_size(
    file: *mut ffi::sqlite3_file,
    p_size: *mut ffi::sqlite3_int64,
) -> c_int {
    let mf = as_mem_file(file);
    if mf.store.is_null() {
        return ffi::SQLITE_IOERR_FSTAT;
    }
    let store = (*mf.store).lock().unwrap_or_else(|e| e.into_inner());
    *p_size = store.data.len() as ffi::sqlite3_int64;
    ffi::SQLITE_OK
}

unsafe extern "C" fn mem_lock(_file: *mut ffi::sqlite3_file, _level: c_int) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn mem_unlock(_file: *mut ffi::sqlite3_file, _level: c_int) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn mem_check_reserved_lock(
    _file: *mut ffi::sqlite3_file,
    p_res_out: *mut c_int,
) -> c_int {
    *p_res_out = 0;
    ffi::SQLITE_OK
}

unsafe extern "C" fn mem_file_control(
    file: *mut ffi::sqlite3_file,
    op: c_int,
    p_arg: *mut c_void,
) -> c_int {
    if op == ffi::SQLITE_FCNTL_SIZE_HINT && !p_arg.is_null() {
        let hint = *(p_arg as *const ffi::sqlite3_int64);
        if hint > 0 && (hint as usize) <= MAX_SIZE_HINT {
            let mf = as_mem_file(file);
            if !mf.store.is_null() {
                let mut store = (*mf.store).lock().unwrap_or_else(|e| e.into_inner());
                let want = hint as usize;
                if store.data.capacity() < want {
                    let cur = store.data.len();
                    store.data.reserve(want - cur);
                }
            }
        }
        return ffi::SQLITE_OK;
    }
    ffi::SQLITE_NOTFOUND
}

unsafe extern "C" fn mem_sector_size(_file: *mut ffi::sqlite3_file) -> c_int {
    DEFAULT_PAGE_SIZE as c_int
}

unsafe extern "C" fn mem_device_characteristics(_file: *mut ffi::sqlite3_file) -> c_int {
    ffi::SQLITE_IOCAP_ATOMIC
        | ffi::SQLITE_IOCAP_SAFE_APPEND
        | ffi::SQLITE_IOCAP_SEQUENTIAL
        | ffi::SQLITE_IOCAP_POWERSAFE_OVERWRITE
}

unsafe extern "C" fn vfs_open(
    _vfs: *mut ffi::sqlite3_vfs,
    z_name: ffi::sqlite3_filename,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    p_out_flags: *mut c_int,
) -> c_int {
    let mf = as_mem_file(file);
    mf.base.pMethods = ptr::null();
    mf.store = ptr::null_mut();
    mf.track_dirty = false;

    let is_main = (flags & ffi::SQLITE_OPEN_MAIN_DB) != 0;
    let store = if is_main && !z_name.is_null() {
        let Ok(name) = CStr::from_ptr(z_name).to_str() else {
            return ffi::SQLITE_CANTOPEN;
        };
        let Some(store) = pending_map()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(name)
        else {
            return ffi::SQLITE_CANTOPEN;
        };
        mf.track_dirty = true;
        store
    } else {
        Arc::new(Mutex::new(MemPageStore::scratch()))
    };

    mf.base.pMethods = &MEM_IO_METHODS;
    mf.store = Box::into_raw(Box::new(store));
    if !p_out_flags.is_null() {
        *p_out_flags = flags;
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn vfs_delete(
    _vfs: *mut ffi::sqlite3_vfs,
    _z_name: *const c_char,
    _sync_dir: c_int,
) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn vfs_access(
    _vfs: *mut ffi::sqlite3_vfs,
    _z_name: *const c_char,
    _flags: c_int,
    p_res_out: *mut c_int,
) -> c_int {
    if !p_res_out.is_null() {
        *p_res_out = 0;
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn vfs_full_pathname(
    _vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    n_out: c_int,
    z_out: *mut c_char,
) -> c_int {
    if z_name.is_null() || z_out.is_null() || n_out <= 0 {
        return ffi::SQLITE_CANTOPEN;
    }
    let bytes = CStr::from_ptr(z_name).to_bytes_with_nul();
    if bytes.len() > n_out as usize {
        return ffi::SQLITE_CANTOPEN;
    }
    ptr::copy_nonoverlapping(bytes.as_ptr() as *const c_char, z_out, bytes.len());
    ffi::SQLITE_OK
}

unsafe extern "C" fn vfs_randomness(
    vfs: *mut ffi::sqlite3_vfs,
    n_byte: c_int,
    z_out: *mut c_char,
) -> c_int {
    let app = &*((*vfs).pAppData as *const VfsAppData);
    if let Some(f) = (*app.parent).xRandomness {
        return f(app.parent, n_byte, z_out);
    }
    0
}

unsafe extern "C" fn vfs_sleep(vfs: *mut ffi::sqlite3_vfs, microseconds: c_int) -> c_int {
    let app = &*((*vfs).pAppData as *const VfsAppData);
    if let Some(f) = (*app.parent).xSleep {
        return f(app.parent, microseconds);
    }
    0
}

unsafe extern "C" fn vfs_current_time(vfs: *mut ffi::sqlite3_vfs, p_time: *mut f64) -> c_int {
    let app = &*((*vfs).pAppData as *const VfsAppData);
    if let Some(f) = (*app.parent).xCurrentTime {
        return f(app.parent, p_time);
    }
    ffi::SQLITE_OK
}

fn ensure_vfs_registered() -> rusqlite::Result<()> {
    static REGISTERED: OnceLock<Result<(), c_int>> = OnceLock::new();
    let res = *REGISTERED.get_or_init(|| unsafe {
        let parent = ffi::sqlite3_vfs_find(ptr::null());
        if parent.is_null() {
            return Err(ffi::SQLITE_ERROR);
        }
        let name = CString::new(VFS_NAME).unwrap().into_raw();
        let app_data = Box::into_raw(Box::new(VfsAppData { parent }));
        let vfs = Box::into_raw(Box::new(ffi::sqlite3_vfs {
            iVersion: 1,
            szOsFile: std::mem::size_of::<MemVfsFile>() as c_int,
            mxPathname: 256,
            pNext: ptr::null_mut(),
            zName: name,
            pAppData: app_data as *mut c_void,
            xOpen: Some(vfs_open),
            xDelete: Some(vfs_delete),
            xAccess: Some(vfs_access),
            xFullPathname: Some(vfs_full_pathname),
            xDlOpen: None,
            xDlError: None,
            xDlSym: None,
            xDlClose: None,
            xRandomness: Some(vfs_randomness),
            xSleep: Some(vfs_sleep),
            xCurrentTime: Some(vfs_current_time),
            xGetLastError: None,
            xCurrentTimeInt64: None,
            xSetSystemCall: None,
            xGetSystemCall: None,
            xNextSystemCall: None,
        }));
        let rc = ffi::sqlite3_vfs_register(vfs, 0);
        if rc == ffi::SQLITE_OK {
            Ok(())
        } else {
            Err(rc)
        }
    });
    res.map_err(|rc| {
        rusqlite::Error::SqliteFailure(
            ffi::Error::new(rc),
            Some("register regional_mem VFS".into()),
        )
    })
}

/// Open a private in-memory object database with 4096-byte pages, FULL
/// auto-vacuum, in-memory rollback journaling, and direct page-write tracking.
///
/// Pass `None` for a new empty object or `Some(image)` for a restored committed
/// image. Every committed turn's page delta is read via [`MemCapture::capture`]
/// without touching the filesystem.
pub fn open_mem_object_db(initial: Option<&[u8]>) -> rusqlite::Result<(Connection, MemCapture)> {
    ensure_vfs_registered()?;
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let name = format!("m{id}");
    let store = Arc::new(Mutex::new(MemPageStore::new(initial)));
    pending_map()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(name.clone(), Arc::clone(&store));
    let _guard = PendingGuard(Some(name.clone()));

    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_CREATE
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags_and_vfs(&name, flags, VFS_NAME)?;
    conn.pragma_update(None, "locking_mode", "EXCLUSIVE")?;
    conn.pragma_update(None, "journal_mode", "MEMORY")?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    conn.pragma_update(None, "synchronous", "OFF")?;

    let is_empty = initial.is_none_or(<[u8]>::is_empty);
    if is_empty {
        conn.pragma_update(None, "page_size", 4096)?;
        conn.pragma_update(None, "auto_vacuum", "FULL")?;
    } else {
        let size: u32 = conn.pragma_query_value(None, "page_size", |r| r.get(0))?;
        let vacuum: u32 = conn.pragma_query_value(None, "auto_vacuum", |r| r.get(0))?;
        if size != 4096 || vacuum != 1 {
            return Err(rusqlite::Error::SqliteFailure(
                ffi::Error::new(ffi::SQLITE_ERROR),
                Some(format!(
                    "incompatible object database: page_size={size}, auto_vacuum={vacuum}"
                )),
            ));
        }
    }
    store
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clear_dirty();
    Ok((conn, MemCapture { store }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::apply_delta;

    #[test]
    fn mem_vfs_replays_turns_shrinks_and_rollbacks_byte_for_byte() {
        let (mut conn, mut cap) = open_mem_object_db(None).unwrap();
        let mut replica = Vec::new();

        // Turn 1: schema creation + insert.
        {
            let tx = conn.transaction().unwrap();
            tx.execute_batch("CREATE TABLE kv (k INTEGER PRIMARY KEY, v BLOB NOT NULL)")
                .unwrap();
            tx.execute("INSERT INTO kv VALUES (1, zeroblob(40000))", [])
                .unwrap();
            tx.commit().unwrap();
        }
        let d1 = cap.capture(&conn).unwrap().expect("turn 1 delta");
        assert!(d1.pages.iter().any(|(pg, _)| *pg == 1));
        apply_delta(&mut replica, &d1).unwrap();
        assert_eq!(replica, cap.snapshot());

        // Rolled-back large spill leaves replica untouched.
        {
            conn.pragma_update(None, "cache_size", -80).unwrap();
            let tx = conn.transaction().unwrap();
            tx.execute("INSERT INTO kv VALUES (2, randomblob(200000))", [])
                .unwrap();
            tx.rollback().unwrap();
        }
        cap.clear_dirty();
        assert_eq!(replica, cap.snapshot());

        // Turn 2: small update ships only touched pages.
        {
            let tx = conn.transaction().unwrap();
            tx.execute("INSERT INTO kv VALUES (3, x'deadbeef')", [])
                .unwrap();
            tx.commit().unwrap();
        }
        let d2 = cap.capture(&conn).unwrap().expect("turn 2 delta");
        assert!(d2.pages.len() < d2.db_pages as usize);
        apply_delta(&mut replica, &d2).unwrap();
        assert_eq!(replica, cap.snapshot());

        // Turn 3: delete large row shrinks the DB via auto_vacuum = FULL.
        {
            let tx = conn.transaction().unwrap();
            tx.execute("DELETE FROM kv WHERE k = 1", []).unwrap();
            tx.commit().unwrap();
        }
        let d3 = cap.capture(&conn).unwrap().expect("turn 3 delta");
        assert!(d3.db_pages < d2.db_pages);
        apply_delta(&mut replica, &d3).unwrap();
        assert_eq!(replica, cap.snapshot());

        // Reopen restored image and verify integrity + contents.
        let (conn2, cap2) = open_mem_object_db(Some(&replica)).unwrap();
        let ok: String = conn2
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ok, "ok");
        let v: Vec<u8> = conn2
            .query_row("SELECT v FROM kv WHERE k = 3", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, vec![0xde, 0xad, 0xbe, 0xef]);
        assert_eq!(cap2.snapshot(), replica);
    }

    #[test]
    fn mem_vfs_opens_legacy_wal_image() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.sqlite");
        {
            let conn = crate::open_object_db(&path).unwrap();
            conn.execute_batch("CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (42);")
                .unwrap();
            conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
                .unwrap();
        }
        let image = std::fs::read(&path).unwrap();
        assert_eq!(image[18], 2);
        assert_eq!(image[19], 2);

        let (mut conn, mut cap) = open_mem_object_db(Some(&image)).unwrap();
        let x: i64 = conn.query_row("SELECT x FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(x, 42);
        {
            let tx = conn.transaction().unwrap();
            tx.execute("INSERT INTO t VALUES (99)", []).unwrap();
            tx.commit().unwrap();
        }
        let d = cap.capture(&conn).unwrap().expect("delta");
        let mut rebuilt = image;
        apply_delta(&mut rebuilt, &d).unwrap();
        let (check_conn, _) = open_mem_object_db(Some(&rebuilt)).unwrap();
        let sum: i64 = check_conn
            .query_row("SELECT sum(x) FROM t", [], |r| r.get(0))
            .unwrap();
        assert_eq!(sum, 141);
    }
}
