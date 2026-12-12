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

#[cfg(all(test, target_os = "macos"))]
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

        super::enter().unwrap();
        denied(fs::File::open("/etc/hosts"));
        denied(OpenOptions::new().write(true).create_new(true).open(&path));
        denied(TcpStream::connect(endpoint));
        denied(TcpListener::bind("127.0.0.1:0"));
        denied(Command::new("/usr/bin/true").status());
    }
}
