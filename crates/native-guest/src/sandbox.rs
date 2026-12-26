//! Three processes run each command.
//!
//! The runner prepares an in-memory root and later reads the results. The init
//! process is PID 1 of the command's namespace, so the kernel kills everything
//! the command started when init exits. The shell runs the untrusted text.
use crate::{
    protocol::{
        valid_applet, Failure, Files, Options, Outcome, Request, MAX_FILES, MAX_FILE_BYTES,
    },
    seccomp,
};
use std::{
    collections::HashSet,
    ffi::{CStr, CString},
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::fs::{symlink, DirBuilderExt, OpenOptionsExt},
    },
    path::Path,
    process::Command,
    ptr::null,
    time::Instant,
};

const USER: u32 = 1000;
const MAX_CAPTURE_BYTES: usize = 1024 * 1024;
/// Looser than the result limits so temporary files still work.
const MAX_LIVE_FILE_BYTES: u64 = 64 * 1024;
const MAX_LIVE_ENTRIES: usize = 256;
const MAX_TASKS: u64 = 64;
const DEVICES: [&str; 5] = ["null", "zero", "full", "random", "urandom"];
const ENVIRONMENT: [&CStr; 5] = [
    c"HOME=/tmp",
    c"PATH=/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
    c"TERM=dumb",
    c"LANG=C.UTF-8",
    c"PWD=/work",
];

trait Context<T> {
    fn context(self, step: &str) -> Result<T, Failure>;
}

impl<T> Context<T> for io::Result<T> {
    fn context(self, step: &str) -> Result<T, Failure> {
        self.map_err(|e| Failure::run("guest_failure", format!("{step}: {e}")))
    }
}

fn check(status: libc::c_int) -> io::Result<libc::c_int> {
    if status < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(status)
}

fn mount(
    source: &str,
    target: &str,
    kind: &str,
    flags: libc::c_ulong,
    data: &str,
) -> io::Result<()> {
    let [source, target, kind, data] =
        [source, target, kind, data].map(|s| CString::new(s).expect("static mount text"));
    // SAFETY: every pointer is a live C string.
    check(unsafe {
        libc::mount(
            source.as_ptr(),
            target.as_ptr(),
            kind.as_ptr(),
            flags,
            data.as_ptr().cast(),
        )
    })
    .map(drop)
}

fn bind(source: &str, target: &str, flags: libc::c_ulong) -> io::Result<()> {
    File::create(target)?;
    mount(source, target, "", libc::MS_BIND, "")?;
    let flags = libc::MS_REMOUNT | libc::MS_BIND | libc::MS_NOSUID | flags;
    mount("", target, "", flags, "")
}

fn pipe() -> io::Result<(File, File)> {
    let mut fds = [0; 2];
    // SAFETY: the kernel fills both descriptors, which have no other owner.
    unsafe {
        check(libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC))?;
        Ok((
            OwnedFd::from_raw_fd(fds[0]).into(),
            OwnedFd::from_raw_fd(fds[1]).into(),
        ))
    }
}

/// Enter new namespaces as an ordinary user with no host privileges.
fn isolate() -> Result<(), Failure> {
    // SAFETY: these calls take no pointers and this process has one thread.
    let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
    if uid == 0 {
        return Err(Failure::run(
            "guest_failure",
            "run the native guest as an unprivileged user",
        ));
    }
    // SAFETY: as above.
    unsafe {
        libc::umask(0o022);
        check(libc::unshare(
            libc::CLONE_NEWUSER
                | libc::CLONE_NEWNS
                | libc::CLONE_NEWPID
                | libc::CLONE_NEWNET
                | libc::CLONE_NEWIPC
                | libc::CLONE_NEWUTS
                | libc::CLONE_NEWCGROUP,
        ))
    }
    .context("create namespaces")?;
    // Ubuntu lets unshare succeed and then withholds the new capabilities, so
    // this is the first step its policy denies.
    fs::write("/proc/self/setgroups", "deny")
        .context("this host must allow unprivileged user namespaces")?;
    fs::write("/proc/self/uid_map", format!("{USER} {uid} 1")).context("map user")?;
    fs::write("/proc/self/gid_map", format!("{USER} {gid} 1")).context("map group")?;
    let name = c"guest";
    // SAFETY: the name is a live buffer of the given length.
    check(unsafe { libc::sethostname(name.as_ptr(), 5) }).context("set hostname")?;
    Ok(())
}

/// Build the whole filesystem in memory over /tmp, which only this mount
/// namespace can see. Init makes it the root before any untrusted code runs.
fn build_root(busybox: &Path, applets: &[String], files: &Files) -> io::Result<()> {
    // Bind sources must belong to this mount namespace. Open this one before
    // the new root covers /tmp, in case it was installed there.
    let busybox = File::open(busybox)?;
    let private = libc::MS_NOSUID | libc::MS_NODEV;
    mount("", "/", "", libc::MS_REC | libc::MS_PRIVATE, "")?;
    mount(
        "root",
        "/tmp",
        "tmpfs",
        private,
        "size=1m,nr_inodes=1024,mode=755",
    )?;
    let mut tree = fs::DirBuilder::new();
    tree.recursive(true).mode(0o755);
    for dir in [
        "bin",
        "dev",
        "etc",
        "proc",
        "tmp",
        "usr",
        "work", // The namespace has only loopback.
        "sys/class/net/lo",
    ] {
        tree.create(format!("/tmp/{dir}"))?;
    }
    for (link, target) in [
        ("sbin", "bin"),
        ("usr/bin", "../bin"),
        ("usr/sbin", "../bin"),
        ("dev/fd", "/proc/self/fd"),
        ("dev/stdin", "/proc/self/fd/0"),
        ("dev/stdout", "/proc/self/fd/1"),
        ("dev/stderr", "/proc/self/fd/2"),
    ] {
        symlink(target, format!("/tmp/{link}"))?;
    }
    for (name, text) in [
        (
            "passwd",
            "root:x:0:0:root:/:/bin/sh\nuser:x:1000:1000:user:/tmp:/bin/sh\n",
        ),
        ("group", "root:x:0:\nuser:x:1000:\n"),
    ] {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o444)
            .open(format!("/tmp/etc/{name}"))?;
        file.write_all(text.as_bytes())?;
    }
    let executable = format!("/proc/self/fd/{}", busybox.as_raw_fd());
    bind(
        &executable,
        "/tmp/bin/busybox",
        libc::MS_RDONLY | libc::MS_NODEV,
    )?;
    for name in applets.iter().filter(|n| *n != "busybox") {
        symlink("busybox", format!("/tmp/bin/{name}"))?;
    }
    for name in DEVICES {
        bind(
            &format!("/dev/{name}"),
            &format!("/tmp/dev/{name}"),
            libc::MS_NOEXEC,
        )?;
    }
    mount(
        "tmp",
        "/tmp/tmp",
        "tmpfs",
        private,
        "size=16m,nr_inodes=1024,mode=1777",
    )?;

    // tmpfs counts its own root as an inode. A valid input with many
    // directories still gets room for itself.
    let mut dirs = HashSet::new();
    for path in files.keys() {
        dirs.extend(path.match_indices('/').map(|(i, _)| &path[..i]));
    }
    let entries = (files.len() + dirs.len()).max(MAX_LIVE_ENTRIES);
    mount(
        "work",
        "/tmp/work",
        "tmpfs",
        private,
        &format!("size=16m,nr_inodes={},mode=755", entries + 1),
    )?;
    for (path, text) in files {
        let path = Path::new("/tmp/work").join(path);
        tree.create(path.parent().expect("workspace path"))?;
        fs::write(path, text)?;
    }
    Ok(())
}

fn limit(resource: u32, value: u64) -> io::Result<()> {
    let limit = libc::rlimit {
        rlim_cur: value,
        rlim_max: value,
    };
    // SAFETY: the limit is a live value.
    check(unsafe { libc::setrlimit(resource as _, &limit) }).map(drop)
}

/// No root is mapped in this namespace, so nothing can regain a capability.
fn drop_capabilities() -> io::Result<()> {
    #[repr(C)]
    struct Header {
        version: u32,
        pid: i32,
    }
    let header = Header {
        version: 0x2008_0522,
        pid: 0,
    };
    let none = [0u32; 6];
    // SAFETY: the version 3 header describes this thread and six zero words.
    unsafe {
        for capability in 0..64 {
            if libc::prctl(libc::PR_CAPBSET_DROP, capability, 0, 0, 0) != 0 {
                break; // past the last capability this kernel knows
            }
        }
        check(libc::prctl(
            libc::PR_CAP_AMBIENT,
            libc::PR_CAP_AMBIENT_CLEAR_ALL,
            0,
            0,
            0,
        ))?;
        check(libc::syscall(libc::SYS_capset, &header, none.as_ptr()) as libc::c_int)?;
    }
    Ok(())
}

fn change_root() -> io::Result<()> {
    // A new proc needs the host's to be visible, so mount it before leaving.
    let hidden = libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC | libc::MS_RDONLY;
    mount("proc", "/tmp/proc", "proc", hidden, "")?;
    std::env::set_current_dir("/tmp")?;
    // SAFETY: both arguments are live C strings. Stacking the old root on the
    // new one and detaching it leaves no path back to the host.
    unsafe {
        check(libc::syscall(libc::SYS_pivot_root, c".".as_ptr(), c".".as_ptr()) as libc::c_int)?;
        check(libc::umount2(c".".as_ptr(), libc::MNT_DETACH))?;
    }
    std::env::set_current_dir("/")?;
    let read_only =
        libc::MS_REMOUNT | libc::MS_BIND | libc::MS_RDONLY | libc::MS_NOSUID | libc::MS_NODEV;
    mount("", "/", "", read_only, "")
}

/// Runs in the shell's process. Only returns on failure.
fn become_shell(
    command: &CStr,
    output: &File,
    memory_mib: u64,
    filter: &[libc::sock_filter],
) -> io::Result<()> {
    std::env::set_current_dir("/work")?;
    let null_device = File::open("/dev/null")?;
    // SAFETY: plain descriptor and signal calls on live values.
    unsafe {
        check(libc::setsid())?;
        check(libc::dup2(null_device.as_raw_fd(), 0))?;
        check(libc::dup2(output.as_raw_fd(), 1))?;
        check(libc::dup2(output.as_raw_fd(), 2))?;
        // Keep the status pipe until exec so a setup failure can be reported.
        check(libc::syscall(
            libc::SYS_close_range,
            3u32,
            u32::MAX,
            libc::CLOSE_RANGE_CLOEXEC,
        ) as libc::c_int)?;
        // Rust ignores SIGPIPE. An oversized write should fail, not kill.
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
        libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
        check(libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0))?;
    }
    limit(libc::RLIMIT_CORE as _, 0)?;
    limit(libc::RLIMIT_FSIZE as _, MAX_LIVE_FILE_BYTES)?;
    limit(libc::RLIMIT_NOFILE as _, 256)?;
    limit(libc::RLIMIT_NPROC as _, MAX_TASKS)?;
    limit(libc::RLIMIT_AS as _, memory_mib << 20)?;
    drop_capabilities()?;
    let argv = [
        c"sh".as_ptr(),
        c"-c".as_ptr(),
        c"eval \"$1\"".as_ptr(),
        c"sh".as_ptr(),
        command.as_ptr(),
        null(),
    ];
    let mut environment = [null(); ENVIRONMENT.len() + 1];
    for (slot, value) in environment.iter_mut().zip(ENVIRONMENT) {
        *slot = value.as_ptr();
    }
    seccomp::install(filter)?;
    // SAFETY: both arrays are null-terminated and hold live C strings.
    unsafe {
        libc::execve(
            c"/bin/busybox".as_ptr(),
            argv.as_ptr(),
            environment.as_ptr(),
        )
    };
    Err(io::Error::last_os_error())
}

/// PID 1 of the command. Never returns. An 'E' record reports failed setup and
/// an 'X' record carries the shell's exit code.
fn init(
    command: &CStr,
    output: File,
    mut status: File,
    alive: File,
    memory_mib: u64,
    filter: &[libc::sock_filter],
) -> ! {
    let result = (|| {
        // SAFETY: plain process controls and a live poll entry.
        unsafe {
            check(libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0))?;
            check(libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0))?;
            // The runner may have died before the signal was armed.
            let mut entry = libc::pollfd {
                fd: alive.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            if check(libc::poll(&mut entry, 1, 0))? != 0 {
                return Err(io::Error::from_raw_os_error(libc::ESRCH));
            }
        }
        change_root()?;
        // SAFETY: this process has one thread.
        let shell = check(unsafe { libc::fork() })?;
        if shell == 0 {
            become_shell(command, &output, memory_mib, filter)?;
        }
        drop(output);
        drop_capabilities()?;
        loop {
            let mut raw = 0;
            // SAFETY: raw is live. Orphans are reaped along the way.
            if check(unsafe { libc::waitpid(-1, &mut raw, 0) })? == shell {
                return Ok(if libc::WIFSIGNALED(raw) {
                    128 + libc::WTERMSIG(raw)
                } else {
                    libc::WEXITSTATUS(raw)
                });
            }
        }
    })();
    let _ = match result {
        Ok(code) => write!(status, "X{code}"),
        Err(e) => writeln!(status, "E{e}"),
    };
    // SAFETY: exits without running the runner's destructors.
    unsafe { libc::_exit(0) }
}

/// Killing init kills the whole namespace, and waiting for it waits for that.
struct Guest(libc::pid_t);

impl Drop for Guest {
    fn drop(&mut self) {
        // SAFETY: the child has not been reaped, so the PID is still ours.
        unsafe {
            libc::kill(self.0, libc::SIGKILL);
            while libc::waitpid(self.0, std::ptr::null_mut(), 0) < 0
                && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted
            {}
        }
    }
}

fn supervise(
    mut output: File,
    mut status: File,
    options: &Options,
    deadline: Instant,
) -> Result<(Vec<u8>, String), Failure> {
    let (mut captured, mut report) = (Vec::new(), Vec::new());
    let mut open = [true, true];
    let mut buffer = [0; 64 * 1024];
    while open != [false, false] {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(Failure::run(
                "timeout",
                format!("command exceeded {} ms", options.timeout.as_millis()),
            ));
        }
        let entry = |file: &File, open: bool| libc::pollfd {
            fd: if open { file.as_raw_fd() } else { -1 },
            events: libc::POLLIN,
            revents: 0,
        };
        let mut entries = [entry(&output, open[0]), entry(&status, open[1])];
        // SAFETY: both entries are live. Round up so the loop cannot spin.
        match check(unsafe { libc::poll(entries.as_mut_ptr(), 2, left.as_millis() as i32 + 1) }) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            result => result.context("wait for the command")?,
        };
        if entries[0].revents != 0 {
            let n = output.read(&mut buffer).context("read output")?;
            open[0] = n != 0;
            captured.extend_from_slice(&buffer[..n]);
            if captured.len() > MAX_CAPTURE_BYTES {
                return Err(Failure::run(
                    "output_limit",
                    format!("command output exceeded {MAX_CAPTURE_BYTES} bytes"),
                ));
            }
        }
        if entries[1].revents != 0 {
            let n = status.read(&mut buffer).context("read status")?;
            open[1] = n != 0;
            report.extend_from_slice(&buffer[..n]);
        }
    }
    Ok((captured, String::from_utf8_lossy(&report).into_owned()))
}

/// Runs after every process in the namespace is gone, so nothing can swap a
/// path between the checks and the read.
fn collect(dir: &Path, prefix: &str, files: &mut Files) -> Result<(), Failure> {
    for entry in fs::read_dir(dir).context("list workspace")? {
        let entry = entry.context("list workspace")?;
        let name = entry.file_name().into_string().map_err(|name| {
            Failure::run(
                "path",
                format!("output name {name:?} is not a valid file key"),
            )
        })?;
        let key = format!("{prefix}{name}");
        let metadata = entry.metadata().context("inspect workspace")?;
        if metadata.is_dir() {
            collect(&entry.path(), &format!("{key}/"), files)?;
            continue;
        }
        if !metadata.is_file() {
            return Err(Failure::run(
                "unsupported_entry",
                format!("output entry {key} is not a regular file"),
            ));
        }
        if metadata.len() > MAX_FILE_BYTES as u64 || files.len() == MAX_FILES {
            return Err(Failure::run(
                "file_limit",
                format!("output file {key} exceeds the workspace limits"),
            ));
        }
        let mut bytes = Vec::new();
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(entry.path())
            .and_then(|file| file.take(MAX_FILE_BYTES as u64 + 1).read_to_end(&mut bytes))
            .context("read workspace")?;
        let text = String::from_utf8(bytes).map_err(|_| {
            Failure::run("encoding", format!("output file {key} is not valid UTF-8"))
        })?;
        files.insert(key, text);
    }
    Ok(())
}

fn list_applets(busybox: &Path) -> Result<Vec<String>, Failure> {
    let listed = Command::new(busybox)
        .arg("--list")
        .env_clear()
        .output()
        .context("list BusyBox commands")?;
    Ok(String::from_utf8_lossy(&listed.stdout)
        .lines()
        .filter(|name| valid_applet(name))
        .map(str::to_owned)
        .collect())
}

pub fn run(options: &Options, request: &Request) -> Result<Outcome, Failure> {
    let deadline = Instant::now() + options.timeout;
    let command = CString::new(request.command.as_str()).expect("validated command");
    // Bound CPU here so the worker can spawn this process without forking.
    limit(libc::RLIMIT_CPU as _, 30).context("limit CPU time")?;
    let listed;
    let applets = match &options.applets {
        Some(names) => names,
        None => {
            listed = list_applets(&options.busybox)?;
            &listed
        }
    };
    let filter = seccomp::program();

    isolate()?;
    build_root(&options.busybox, applets, &request.files).context("build guest root")?;
    let (output, output_writer) = pipe().context("create pipe")?;
    let (status, status_writer) = pipe().context("create pipe")?;
    let (alive, alive_writer) = pipe().context("create pipe")?;
    // SAFETY: this process has one thread. The child never returns from init.
    let child = check(unsafe { libc::fork() }).context("start guest")?;
    if child == 0 {
        drop(alive_writer);
        init(
            &command,
            output_writer,
            status_writer,
            alive,
            options.memory_mib,
            &filter,
        );
    }
    let guest = Guest(child);
    drop((output_writer, status_writer));
    let (captured, report) = supervise(output, status, options, deadline)?;
    drop(guest);
    drop(alive_writer);
    let exit_code = report
        .strip_prefix('X')
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| {
            let reason = report.strip_prefix('E').unwrap_or("guest exited early");
            Failure::run("guest_failure", format!("start command: {}", reason.trim()))
        })?;
    let mut files = Files::new();
    // Init's pivot_root moved this process to the guest root as well.
    collect(Path::new("/work"), "", &mut files)?;
    Ok(Outcome {
        output: captured,
        exit_code,
        files,
    })
}
