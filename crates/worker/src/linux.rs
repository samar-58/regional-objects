//! Exclusive reusable leaves below a delegated cgroup v2 directory.
//! The supervisor stays in a sibling leaf, outside the guest's OOM domain.
use super::guest::LinuxIsolation;
use std::{
    fs::{self, File},
    io,
    os::{fd::AsRawFd, unix::process::CommandExt},
    path::{Path, PathBuf},
    process::Command,
};

pub(super) struct Group {
    _lock: File,
    path: PathBuf,
    oom: u64,
    denied_tasks: u64,
}

fn counter(path: &Path, file: &str, key: &str) -> io::Result<u64> {
    fs::read_to_string(path.join(file))?
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(' ')?;
            (name == key).then(|| value.parse().ok()).flatten()
        })
        .ok_or_else(|| io::Error::other(format!("missing {file} counter {key}")))
}

pub(super) fn validate(policy: &LinuxIsolation) -> io::Result<()> {
    let root = &policy.cgroup_root;
    if !root.is_absolute() || !root.is_dir() {
        return Err(io::Error::other("expected an absolute cgroup directory"));
    }
    let dir = File::open(root)?;
    let mut info = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: the directory stays open and fstatfs initializes info on success.
    let kind = unsafe {
        if libc::fstatfs(dir.as_raw_fd(), info.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error());
        }
        info.assume_init().f_type
    };
    if kind != libc::CGROUP2_SUPER_MAGIC {
        return Err(io::Error::other("expected cgroup v2"));
    }
    let enabled = fs::read_to_string(root.join("cgroup.subtree_control"))?;
    for name in ["cpu", "memory", "pids"] {
        if !enabled.split_whitespace().any(|c| c == name) {
            return Err(io::Error::other(format!(
                "missing delegated {name} controller"
            )));
        }
    }
    Ok(())
}

impl Group {
    pub(super) fn reserve(policy: &LinuxIsolation, cmd: &mut Command) -> io::Result<Self> {
        // Directory locks coordinate competing worker processes. After a crash,
        // skip any populated slot until the kernel has reaped the old guest.
        for slot in 0..64 {
            let path = policy.cgroup_root.join(format!("ro-guest-{slot}"));
            match fs::create_dir(&path) {
                Err(e) if e.kind() != io::ErrorKind::AlreadyExists => return Err(e),
                _ => {}
            }
            let lock = File::open(&path)?;
            match lock.try_lock() {
                Ok(()) => {}
                Err(fs::TryLockError::WouldBlock) => continue,
                Err(fs::TryLockError::Error(e)) => return Err(e),
            }
            if counter(&path, "cgroup.events", "populated")? != 0 {
                continue;
            }
            let bytes = u64::from(policy.memory_mib.get()) << 20;
            fs::write(path.join("memory.max"), bytes.to_string())?;
            fs::write(path.join("memory.swap.max"), "0")?;
            fs::write(path.join("memory.oom.group"), "1")?;
            fs::write(path.join("pids.max"), policy.pids_max.to_string())?;
            let quota = u64::from(policy.cpu_percent.get()) * 1000;
            fs::write(path.join("cpu.max"), format!("{quota} 100000"))?;
            let group = Self {
                _lock: lock,
                oom: counter(&path, "memory.events.local", "oom_kill")?,
                denied_tasks: counter(&path, "pids.events", "max")?,
                path,
            };
            let procs = File::options()
                .write(true)
                .open(group.path.join("cgroup.procs"))?;
            let parent = std::process::id() as libc::pid_t;
            // SAFETY: only async-signal-safe syscalls run between fork and exec.
            // Writing zero moves the child itself. Fail before exec if its worker
            // vanished or any required restriction could not be installed.
            unsafe {
                cmd.pre_exec(move || {
                    let no_core = libc::rlimit {
                        rlim_cur: 0,
                        rlim_max: 0,
                    };
                    if libc::setrlimit(libc::RLIMIT_CORE, &no_core) != 0
                        || libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) != 0
                        || libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0
                        || libc::syscall(
                            libc::SYS_close_range,
                            3u32,
                            u32::MAX,
                            libc::CLOSE_RANGE_CLOEXEC,
                        ) != 0
                        || libc::write(procs.as_raw_fd(), b"0".as_ptr().cast(), 1) != 1
                    {
                        return Err(io::Error::last_os_error());
                    }
                    if libc::getppid() != parent {
                        return Err(io::Error::from_raw_os_error(libc::ESRCH));
                    }
                    Ok(())
                });
            }
            cmd.arg("--linux-sandbox");
            return Ok(group);
        }
        Err(io::Error::other("no free guest cgroup"))
    }

    pub(super) fn check(&self) -> io::Result<Option<&'static str>> {
        if counter(&self.path, "memory.events.local", "oom_kill")? > self.oom {
            return Ok(Some("guest cgroup memory limit exceeded"));
        }
        if counter(&self.path, "pids.events", "max")? > self.denied_tasks {
            return Ok(Some("guest cgroup task limit exceeded"));
        }
        Ok(None)
    }
}
