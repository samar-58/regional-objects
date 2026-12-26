//! Apply the host policy after trusted runtime setup and before accepting command bytes.
#[cfg(target_os = "macos")]
pub fn enter() -> std::io::Result<()> {
    use std::{
        ffi::{c_char, c_int},
        ptr,
    };

    #[link(name = "sandbox")]
    unsafe extern "C" {
        fn sandbox_init(profile: *const c_char, flags: u64, error: *mut *mut c_char) -> c_int;
        fn sandbox_free_error(error: *mut c_char);
    }

    const SANDBOX_NAMED: u64 = 1;
    let mut error = ptr::null_mut();
    // SAFETY: the profile is a static C string and the out-pointer is valid
    // until its allocation is released with the matching sandbox API.
    unsafe {
        let status = sandbox_init(c"pure-computation".as_ptr(), SANDBOX_NAMED, &mut error);
        if !error.is_null() {
            sandbox_free_error(error);
        }
        if status != 0 {
            return Err(std::io::Error::other("macOS sandbox setup failed"));
        }
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
pub fn enter() -> std::io::Result<()> {
    Err(std::io::Error::other(
        "macOS sandbox unavailable on this host",
    ))
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub use crate::linux::enter as enter_linux;

#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
)))]
pub fn enter_linux() -> std::io::Result<()> {
    Err(std::io::Error::other(
        "Linux sandbox unavailable on this host",
    ))
}

#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod tests {
    use std::{
        fs::{self, OpenOptions},
        io::{ErrorKind, Result},
        net::{TcpListener, TcpStream},
        process::Command,
    };

    fn denied<T>(result: Result<T>) {
        assert_eq!(
            result.err().map(|e| e.kind()),
            Some(ErrorKind::PermissionDenied)
        );
    }

    #[test]
    fn native_access_is_denied() {
        // Restrict a separate process so other tests keep their normal rights.
        let executable = std::env::current_exe().unwrap();
        if std::env::var_os("REGIONAL_SANDBOX_TEST_CHILD").is_none() {
            let status = Command::new(executable)
                .args(["--exact", "isolation::tests::native_access_is_denied"])
                .env("REGIONAL_SANDBOX_TEST_CHILD", "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        let path = std::env::temp_dir().join(format!("ro-policy-{}", std::process::id()));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        drop(file);
        fs::File::open("/etc/hosts").unwrap();
        fs::remove_file(&path).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = listener.local_addr().unwrap();
        TcpStream::connect(endpoint).unwrap();
        assert!(Command::new("/usr/bin/true").status().unwrap().success());

        // A worker thread created before activation must also be restricted.
        #[cfg(target_os = "linux")]
        let (trigger, other) = {
            let (started, ready) = std::sync::mpsc::channel();
            let (tx, rx) = std::sync::mpsc::channel();
            let thread = std::thread::spawn(move || {
                started.send(()).unwrap();
                rx.recv().unwrap();
                denied(fs::File::open("/etc/hosts"));
            });
            // Test an established thread here. The startup race has its own test.
            ready.recv().unwrap();
            (tx, thread)
        };
        #[cfg(target_os = "macos")]
        super::enter().unwrap();
        #[cfg(target_os = "linux")]
        {
            super::enter_linux().unwrap();
            trigger.send(()).unwrap();
            other.join().unwrap();
            // Only anonymous VMA naming is allowed through prctl.
            assert_eq!(
                unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 1, 0, 0, 0) },
                -1
            );
            denied::<()>(Err(std::io::Error::last_os_error()));
        }
        denied(fs::File::open("/etc/hosts"));
        denied(OpenOptions::new().write(true).create_new(true).open(&path));
        denied(TcpStream::connect(endpoint));
        denied(TcpListener::bind("127.0.0.1:0"));
        denied(Command::new("/usr/bin/true").status());
    }

    // JsRuntime starts V8's workers just before main installs the filter, so
    // it can land while glibc is still initializing them.
    #[cfg(target_os = "linux")]
    #[test]
    fn threads_can_finish_starting_under_the_filter() {
        const CHILD: &str = "REGIONAL_SANDBOX_STARTUP_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let threads: Vec<_> = (0..16).map(|_| std::thread::spawn(|| ())).collect();
            super::enter_linux().unwrap();
            for thread in threads {
                thread.join().unwrap();
            }
            return;
        }
        // The filter is permanent, so each attempt needs a new process.
        for attempt in 0..100 {
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "isolation::tests::threads_can_finish_starting_under_the_filter",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "attempt {attempt}: {:?}\n{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
}
