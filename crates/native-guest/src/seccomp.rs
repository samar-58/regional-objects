//! Syscall allowlist for the untrusted command. Everything else, including new
//! kernel interfaces, returns ENOSYS. BusyBox gets no sockets. A full root may
//! open local ones, which reach nothing outside the network namespace.
use libc::*;
use std::io;

#[cfg(target_arch = "aarch64")]
const AUDIT_ARCH: u32 = 0xc00000b7;
#[cfg(target_arch = "x86_64")]
const AUDIT_ARCH: u32 = 0xc000003e;

const NAMESPACES: u32 = (CLONE_NEWNS
    | CLONE_NEWCGROUP
    | CLONE_NEWUTS
    | CLONE_NEWIPC
    | CLONE_NEWUSER
    | CLONE_NEWPID
    | CLONE_NEWNET) as u32;

const ALLOWED: &[c_long] = &[
    // Files. The mount namespace holds only this command's private files.
    SYS_read,
    SYS_readv,
    SYS_pread64,
    SYS_preadv,
    SYS_write,
    SYS_writev,
    SYS_pwrite64,
    SYS_pwritev,
    SYS_close,
    SYS_close_range,
    SYS_openat,
    SYS_openat2,
    SYS_lseek,
    SYS_fstat,
    SYS_newfstatat,
    SYS_statx,
    SYS_statfs,
    SYS_fstatfs,
    SYS_faccessat,
    SYS_faccessat2,
    SYS_readlinkat,
    SYS_getdents64,
    SYS_getcwd,
    SYS_chdir,
    SYS_fchdir,
    SYS_mkdirat,
    SYS_unlinkat,
    SYS_renameat,
    SYS_renameat2,
    SYS_linkat,
    SYS_symlinkat,
    SYS_mknodat,
    SYS_fchmod,
    SYS_fchmodat,
    SYS_fchmodat2,
    SYS_fchown,
    SYS_fchownat,
    SYS_utimensat,
    SYS_truncate,
    SYS_ftruncate,
    SYS_fallocate,
    SYS_fsync,
    SYS_fdatasync,
    SYS_fadvise64,
    SYS_flock,
    SYS_umask,
    SYS_copy_file_range,
    SYS_sendfile,
    SYS_dup,
    SYS_dup3,
    SYS_pipe2,
    SYS_fcntl,
    SYS_ioctl,
    SYS_ppoll,
    SYS_pselect6,
    SYS_epoll_create1,
    SYS_epoll_ctl,
    SYS_epoll_pwait,
    // Memory and threads.
    SYS_mmap,
    SYS_munmap,
    SYS_mremap,
    SYS_mprotect,
    SYS_madvise,
    SYS_brk,
    SYS_futex,
    SYS_set_robust_list,
    SYS_get_robust_list,
    SYS_set_tid_address,
    SYS_rseq,
    SYS_sched_yield,
    SYS_sched_getaffinity,
    SYS_sched_getparam,
    SYS_sched_getscheduler,
    // Processes. The PID namespace limits signals to this command.
    SYS_execve,
    SYS_execveat,
    SYS_exit,
    SYS_exit_group,
    SYS_wait4,
    SYS_waitid,
    SYS_kill,
    SYS_tkill,
    SYS_tgkill,
    SYS_rt_sigaction,
    SYS_rt_sigprocmask,
    SYS_rt_sigreturn,
    SYS_rt_sigsuspend,
    SYS_rt_sigpending,
    SYS_rt_sigtimedwait,
    SYS_sigaltstack,
    SYS_gettid,
    SYS_getpid,
    SYS_getppid,
    SYS_getpgid,
    SYS_setpgid,
    SYS_getsid,
    SYS_setsid,
    SYS_getuid,
    SYS_geteuid,
    SYS_getgid,
    SYS_getegid,
    SYS_getresuid,
    SYS_getresgid,
    SYS_getgroups,
    SYS_setuid,
    SYS_setgid,
    SYS_setresuid,
    SYS_setresgid,
    SYS_capget,
    SYS_getpriority,
    SYS_setpriority,
    SYS_prlimit64,
    SYS_getrlimit,
    SYS_getrusage,
    SYS_times,
    // Time and host facts.
    SYS_clock_gettime,
    SYS_clock_getres,
    SYS_clock_nanosleep,
    SYS_nanosleep,
    SYS_gettimeofday,
    SYS_getitimer,
    SYS_setitimer,
    SYS_getrandom,
    SYS_uname,
    SYS_sysinfo,
];

#[cfg(target_arch = "x86_64")]
const LEGACY: &[c_long] = &[
    SYS_open,
    SYS_creat,
    SYS_stat,
    SYS_lstat,
    SYS_access,
    SYS_readlink,
    SYS_mkdir,
    SYS_rmdir,
    SYS_unlink,
    SYS_rename,
    SYS_link,
    SYS_symlink,
    SYS_chmod,
    SYS_chown,
    SYS_lchown,
    SYS_mknod,
    SYS_utime,
    SYS_utimes,
    SYS_futimesat,
    SYS_getdents,
    SYS_pipe,
    SYS_dup2,
    SYS_poll,
    SYS_select,
    SYS_epoll_create,
    SYS_epoll_wait,
    SYS_fork,
    SYS_vfork,
    SYS_getpgrp,
    SYS_alarm,
    SYS_pause,
    SYS_time,
    SYS_arch_prctl,
];
#[cfg(not(target_arch = "x86_64"))]
const LEGACY: &[c_long] = &[];

/// Language runtimes need an event loop, worker threads and local sockets.
const RUNTIME: &[c_long] = &[
    SYS_bind,
    SYS_listen,
    SYS_accept,
    SYS_accept4,
    SYS_connect,
    SYS_getsockname,
    SYS_getpeername,
    SYS_sendto,
    SYS_recvfrom,
    SYS_sendmsg,
    SYS_recvmsg,
    SYS_sendmmsg,
    SYS_recvmmsg,
    SYS_shutdown,
    SYS_setsockopt,
    SYS_getsockopt,
    SYS_eventfd2,
    SYS_signalfd4,
    SYS_timerfd_create,
    SYS_timerfd_settime,
    SYS_timerfd_gettime,
    SYS_inotify_init1,
    SYS_inotify_add_watch,
    SYS_inotify_rm_watch,
    SYS_epoll_pwait2,
    SYS_memfd_create,
    SYS_membarrier,
    SYS_getcpu,
    SYS_sched_setaffinity,
    SYS_sched_setscheduler,
    SYS_sched_setparam,
    SYS_sched_getattr,
    SYS_sched_get_priority_max,
    SYS_sched_get_priority_min,
    SYS_msync,
    SYS_mincore,
    SYS_preadv2,
    SYS_pwritev2,
    SYS_splice,
    SYS_tee,
    SYS_sync_file_range,
    SYS_readahead,
    SYS_getxattr,
    SYS_lgetxattr,
    SYS_fgetxattr,
    SYS_listxattr,
    SYS_llistxattr,
    SYS_flistxattr,
    SYS_pidfd_open,
    SYS_pidfd_send_signal,
];

const NAMES_MEMORY: u32 = 0x5356_4d41; // PR_SET_VMA

fn op(code: u32, k: u32, jt: u8, jf: u8) -> sock_filter {
    sock_filter {
        code: code as u16,
        jt,
        jf,
        k,
    }
}

pub fn program(runtime: bool) -> Vec<sock_filter> {
    let load = BPF_LD | BPF_W | BPF_ABS;
    let equal = BPF_JMP | BPF_JEQ | BPF_K;
    let any_bit = BPF_JMP | BPF_JSET | BPF_K;
    let ret = BPF_RET | BPF_K;
    let deny = |errno: i32| SECCOMP_RET_ERRNO | errno as u32;
    // seccomp_data starts with the syscall number, then the architecture. The
    // low word of args[0] is at offset 16 on both little-endian targets.
    let mut filter = vec![
        op(load, 4, 0, 0),
        op(equal, AUDIT_ARCH, 1, 0),
        op(ret, SECCOMP_RET_KILL_PROCESS, 0, 0),
        op(load, 0, 0, 0),
        // clone hides nothing behind a pointer. clone3 does, so libc falls
        // back from its ENOSYS to clone.
        op(equal, SYS_clone as u32, 0, 4),
        op(load, 16, 0, 0),
        op(any_bit, NAMESPACES, 0, 1),
        op(ret, deny(EPERM), 0, 0),
        op(ret, SECCOMP_RET_ALLOW, 0, 0),
        op(equal, SYS_prctl as u32, 0, 6),
        op(load, 16, 0, 0),
        op(equal, PR_SET_NAME as u32, 2, 0),
        op(equal, PR_GET_NAME as u32, 1, 0),
        op(equal, NAMES_MEMORY, 0, 1),
        op(ret, SECCOMP_RET_ALLOW, 0, 0),
        op(ret, deny(EPERM), 0, 0),
        op(equal, SYS_socket as u32, 1, 0),
        op(equal, SYS_socketpair as u32, 0, 6),
    ];
    let local = if runtime {
        SECCOMP_RET_ALLOW
    } else {
        deny(EACCES)
    };
    filter.extend([
        op(load, 16, 0, 0),
        op(equal, AF_UNIX as u32, 2, 0),
        op(equal, AF_INET as u32, 1, 0),
        op(equal, AF_INET6 as u32, 0, 1),
        op(ret, local, 0, 0),
        op(ret, deny(EACCES), 0, 0),
    ]);
    let extra = if runtime { RUNTIME } else { &[] };
    for &number in ALLOWED.iter().chain(LEGACY).chain(extra) {
        filter.push(op(equal, number as u32, 0, 1));
        filter.push(op(ret, SECCOMP_RET_ALLOW, 0, 0));
    }
    filter.push(op(ret, deny(ENOSYS), 0, 0));
    filter
}

/// Requires no_new_privs. Async-signal-safe given a prepared program.
pub fn install(filter: &[sock_filter]) -> io::Result<()> {
    let program = sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_ptr().cast_mut(),
    };
    // SAFETY: the kernel copies the live program before returning.
    if unsafe { syscall(SYS_seccomp, SECCOMP_SET_MODE_FILTER, 0, &program) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
