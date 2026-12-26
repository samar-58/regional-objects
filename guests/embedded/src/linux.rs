//! Process-wide syscall policy for a fully initialized, single-command guest.
//! After activation the only filesystem interface is the inherited pipe pair.
use std::io;

#[cfg(target_arch = "aarch64")]
const AUDIT_ARCH: u32 = 0xc00000b7;
#[cfg(target_arch = "x86_64")]
const AUDIT_ARCH: u32 = 0xc000003e;

fn instruction(code: u32, k: u32, skip_if_false: u8) -> libc::sock_filter {
    libc::sock_filter {
        code: code as u16,
        jt: 0,
        jf: skip_if_false,
        k,
    }
}

pub fn enter() -> io::Result<()> {
    use libc::*;
    let load = BPF_LD | BPF_W | BPF_ABS;
    let equal = BPF_JMP | BPF_JEQ | BPF_K;
    let ret = BPF_RET | BPF_K;
    // seccomp_data begins with the syscall number and the audit architecture.
    let mut filter = vec![
        instruction(load, 4, 0),
        instruction(equal, AUDIT_ARCH, 1),
        instruction(BPF_JMP | BPF_JA, 1, 0),
        instruction(ret, SECCOMP_RET_KILL_PROCESS, 0),
        instruction(load, 0, 0),
    ];
    for number in [
        SYS_read,
        SYS_readv,
        SYS_write,
        SYS_writev,
        SYS_close,
        SYS_fstat,
        SYS_mmap,
        SYS_munmap,
        SYS_mremap,
        SYS_mprotect,
        // On x86 hosts with protection keys V8 uses this variant when it
        // changes the permissions of its own Wasm code pages.
        #[cfg(target_arch = "x86_64")]
        SYS_pkey_mprotect,
        SYS_madvise,
        SYS_brk,
        SYS_futex,
        // V8 workers may still be starting when the filter lands. glibc
        // registers rseq in each new thread and aborts if that is denied.
        SYS_rseq,
        SYS_sched_yield,
        SYS_sched_getaffinity,
        // V8's mutexes read their thread's priority. A denied read is logged
        // to stderr, where it can follow the guest's JSON error.
        SYS_sched_getparam,
        SYS_sched_getscheduler,
        SYS_gettid,
        SYS_getpid,
        SYS_clock_gettime,
        SYS_clock_nanosleep,
        SYS_nanosleep,
        SYS_gettimeofday,
        SYS_getrusage,
        SYS_getrandom,
        SYS_rt_sigaction,
        SYS_rt_sigprocmask,
        SYS_rt_sigreturn,
        SYS_sigaltstack,
        SYS_epoll_ctl,
        SYS_epoll_pwait,
        SYS_ppoll,
        SYS_exit,
        SYS_exit_group,
        #[cfg(target_arch = "x86_64")]
        SYS_epoll_wait,
        #[cfg(target_arch = "x86_64")]
        SYS_poll,
    ] {
        filter.push(instruction(equal, number as u32, 1));
        filter.push(instruction(ret, SECCOMP_RET_ALLOW, 0));
    }
    // V8 labels anonymous memory. Only allow this prctl operation. The low
    // word of args[0] starts at offset 16 on both little-endian targets.
    filter.extend([
        instruction(equal, SYS_prctl as u32, 3),
        instruction(load, 16, 0),
        instruction(equal, PR_SET_VMA as u32, 1),
        instruction(ret, SECCOMP_RET_ALLOW, 0),
        instruction(ret, SECCOMP_RET_ERRNO | EPERM as u32, 0),
    ]);
    let program = sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_mut_ptr(),
    };
    // SAFETY: the program points to live instructions until the kernel copies
    // them. A positive TSYNC return is a thread that could not be restricted.
    unsafe {
        if prctl(PR_SET_DUMPABLE, 0, 0, 0, 0) != 0 || prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
            return Err(io::Error::last_os_error());
        }
        match syscall(
            SYS_seccomp,
            SECCOMP_SET_MODE_FILTER,
            SECCOMP_FILTER_FLAG_TSYNC,
            &program,
        ) {
            0 => Ok(()),
            -1 => Err(io::Error::last_os_error()),
            _ => Err(io::Error::other("seccomp thread synchronization failed")),
        }
    }
}
