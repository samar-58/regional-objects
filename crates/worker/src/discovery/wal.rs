//! Watch only the open authority's WAL, never its private SQLite workspaces.
//! SQLite writes the WAL, syncs it, and only then publishes the commit in the
//! WAL index. A sync can take many milliseconds, so wait for the index to change
//! before sending one hint. Reconciliation covers missed events.
use std::{
    fs::File,
    io,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::FileExt,
    },
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{SyncSender, TrySendError},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};

/// The first copy of the header in the WAL index. It holds a change counter and
/// the last committed frame. https://www.sqlite.org/walformat.html
type Published = [u8; 48];

fn published(index: &File) -> io::Result<Published> {
    let mut header = [0; 48];
    index.read_exact_at(&mut header, 0)?;
    Ok(header)
}

/// Wait for a commit newer than `seen`. A rolled back write never publishes one.
fn commit(index: &File, seen: &Published, stop: &AtomicBool) -> io::Result<Option<Published>> {
    let deadline = Instant::now() + Duration::from_millis(500);
    let mut pause = Duration::from_micros(250);
    loop {
        let current = published(index)?;
        if current != *seen {
            return Ok(Some(current));
        }
        if Instant::now() >= deadline || stop.load(Ordering::Acquire) {
            return Ok(None);
        }
        thread::sleep(pause);
        pause = (pause * 2).min(Duration::from_millis(4));
    }
}

pub fn watch(db: &Path, notify: SyncSender<()>, stop: Arc<AtomicBool>) -> io::Result<()> {
    let sibling = |suffix| -> io::Result<_> {
        let mut path = db.canonicalize()?.into_os_string();
        path.push(suffix);
        Ok(path)
    };
    let mut events = subscribe(Path::new(&sibling("-wal")?))?;
    let index = File::open(sibling("-shm")?)?;
    let mut seen = published(&index)?;
    thread::Builder::new()
        .name("worker-wal".into())
        .spawn(move || {
            while !stop.load(Ordering::Acquire) {
                let change = events().and_then(|written| match written {
                    true => commit(&index, &seen, &stop),
                    false => Ok(None),
                });
                match change {
                    Ok(Some(current)) => {
                        seen = current;
                        if matches!(notify.try_send(()), Err(TrySendError::Disconnected(_))) {
                            break;
                        }
                    }
                    Ok(None) => {}
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                    Err(err) => {
                        eprintln!("worker WAL hints stopped: {err}");
                        break;
                    }
                }
            }
        })?;
    Ok(())
}

fn descriptor(fd: libc::c_int) -> io::Result<File> {
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: subscribe passes a newly created descriptor exactly once.
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(target_os = "linux")]
fn subscribe(path: &Path) -> io::Result<impl FnMut() -> io::Result<bool> + Send> {
    use std::{ffi::CString, io::Read, os::unix::ffi::OsStrExt};

    let name = CString::new(path.as_os_str().as_bytes())?;
    // SAFETY: name is terminated and both the descriptor and path are live.
    let mut fd = descriptor(unsafe { libc::inotify_init1(libc::IN_CLOEXEC) })?;
    if unsafe { libc::inotify_add_watch(fd.as_raw_fd(), name.as_ptr(), libc::IN_MODIFY) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(move || {
        let mut poll = libc::pollfd {
            fd: fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one initialized pollfd, and this thread is its sole reader.
        match unsafe { libc::poll(&mut poll, 1, 500) } {
            -1 => Err(io::Error::last_os_error()),
            0 => Ok(false),
            _ if poll.revents & libc::POLLIN != 0 => fd.read(&mut [0; 4096]).map(|n| n > 0),
            _ => Err(io::Error::other("inotify watch unavailable")),
        }
    })
}

#[cfg(target_os = "macos")]
fn subscribe(path: &Path) -> io::Result<impl FnMut() -> io::Result<bool> + Send> {
    use std::{fs::OpenOptions, os::unix::fs::OpenOptionsExt, ptr};

    let wal = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_EVTONLY)
        .open(path)?;
    // SAFETY: kqueue returns a new descriptor, marked close-on-exec before
    // any guest is launched.
    let queue = descriptor(unsafe { libc::kqueue() })?;
    let fd = queue.as_raw_fd();
    if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let change = libc::kevent {
        ident: wal.as_raw_fd() as _,
        filter: libc::EVFILT_VNODE,
        flags: libc::EV_ADD | libc::EV_CLEAR,
        fflags: libc::NOTE_WRITE,
        data: 0,
        udata: ptr::null_mut(),
    };
    // SAFETY: the event references the WAL descriptor retained by the closure.
    if unsafe { libc::kevent(fd, &change, 1, ptr::null_mut(), 0, ptr::null()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(move || {
        let _keep_open = &wal;
        let mut event = std::mem::MaybeUninit::uninit();
        let timeout = libc::timespec {
            tv_sec: 0,
            tv_nsec: 500_000_000,
        };
        // SAFETY: output holds one event, timeout is valid for this call.
        match unsafe {
            libc::kevent(
                queue.as_raw_fd(),
                ptr::null(),
                0,
                event.as_mut_ptr(),
                1,
                &timeout,
            )
        } {
            -1 => Err(io::Error::last_os_error()),
            n => Ok(n > 0),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use regional_runtime::{Config, Runtime};
    use serde_json::json;
    use std::sync::mpsc::sync_channel;

    #[test]
    fn a_slow_sync_delays_the_hint_until_the_commit_is_published() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("authority.sqlite");
        let file = |suffix: &str, bytes: &[u8]| {
            std::fs::write(dir.path().join(format!("authority.sqlite{suffix}")), bytes).unwrap();
        };
        file("", b"");
        file("-wal", b"");
        file("-shm", &[0; 48]);
        let (notify, wake) = sync_channel(1);
        let stop = Arc::new(AtomicBool::new(false));
        watch(&path, notify, stop.clone()).unwrap();
        file("-wal", b"frames");
        assert!(wake.recv_timeout(Duration::from_millis(50)).is_err());
        let index = File::options()
            .write(true)
            .open(dir.path().join("authority.sqlite-shm"))
            .unwrap();
        index.write_all_at(&[1; 48], 0).unwrap();
        wake.recv_timeout(Duration::from_millis(400)).unwrap();
        stop.store(true, Ordering::Release);
    }

    #[test]
    fn independent_writer_wakes_discovery_but_read_only_scans_do_not() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("authority.sqlite");
        let reader = Runtime::open(&path).unwrap();
        let writer = Runtime::open_worker(&path, Config::default()).unwrap();
        let (notify, wake) = sync_channel(1);
        let stop = Arc::new(AtomicBool::new(false));
        watch(&path, notify, stop.clone()).unwrap();
        reader.tick_agent_alarms(1).unwrap();
        assert!(reader.ready_agents(1).unwrap().is_empty());
        assert!(wake.recv_timeout(Duration::from_millis(50)).is_err());
        let key = "agent/a/job";
        writer
            .send(
                key,
                "event",
                json!({"op":"start","run_id":"r","prompt":"hi"}),
            )
            .unwrap();
        wake.recv_timeout(Duration::from_secs(3)).unwrap();
        assert_eq!(reader.ready_agents(1).unwrap(), [key]);
        stop.store(true, Ordering::Release);
    }
}
