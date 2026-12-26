//! The request, result and limits of `guest-shell/src/protocol.mjs`.
use serde::Deserialize;
use serde_json::json;
use std::{collections::BTreeMap, path::PathBuf, time::Duration};

pub const MAX_FILES: usize = 64;
pub const MAX_FILE_BYTES: usize = 4096;
pub const MAX_REQUEST_BYTES: usize = 2 * 1024 * 1024;
const MAX_COMMAND_BYTES: usize = 4096;
const MAX_TEXT_BYTES: usize = 4096;

pub type Files = BTreeMap<String, String>;

#[derive(Debug)]
pub struct Failure {
    pub code: &'static str,
    pub message: String,
    pub exit: u8,
}

impl Failure {
    pub fn request(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            exit: 2,
        }
    }

    pub fn run(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            exit: 3,
        }
    }

    pub fn encode(&self) -> String {
        json!({"error": self.code, "message": self.message}).to_string()
    }
}

pub struct Options {
    pub timeout: Duration,
    pub memory_mib: u64,
    pub busybox: PathBuf,
    /// BusyBox command names. Listed from the binary when the caller has none.
    pub applets: Option<Vec<String>>,
    /// A complete Linux root to run in instead of BusyBox.
    pub root: Option<PathBuf>,
    /// A read-only checkout of the workspace. Edits return over the pipe.
    pub checkout: Option<PathBuf>,
    /// Installed packages to show below the checkout.
    pub packages: Option<PathBuf>,
    /// An empty host directory for edits, instead of memory.
    pub edits: Option<PathBuf>,
    /// Leave the edits there for the caller and publish nothing.
    pub keep_edits: bool,
    /// The package gateway's socket. Installed packages are then never saved.
    pub registry: Option<PathBuf>,
}

impl Options {
    pub fn parse(args: impl Iterator<Item = String>) -> Result<Self, Failure> {
        let mut options = Self {
            timeout: Duration::from_secs(20),
            memory_mib: 64,
            busybox: "/bin/busybox".into(),
            applets: None,
            root: None,
            checkout: None,
            packages: None,
            edits: None,
            keep_edits: false,
            registry: None,
        };
        let mut tree = false;
        for arg in args {
            let number = |low: u64, high: u64| {
                arg.split_once('=')
                    .and_then(|(_, n)| n.parse().ok())
                    .filter(|n| (low..=high).contains(n))
                    .ok_or_else(|| {
                        Failure::request(
                            "invalid_request",
                            format!("{arg:?} must be {low}..{high}"),
                        )
                    })
            };
            let (name, value) = arg.split_once('=').unwrap_or((&arg, ""));
            match name {
                "--timeout-ms" => options.timeout = Duration::from_millis(number(100, 3_600_000)?),
                "--memory-mib" => options.memory_mib = number(32, 512)?,
                "--busybox" if !value.is_empty() => options.busybox = value.into(),
                "--root" if !value.is_empty() => options.root = Some(value.into()),
                "--checkout" if !value.is_empty() => options.checkout = Some(value.into()),
                "--packages" if !value.is_empty() => options.packages = Some(value.into()),
                "--edits" if !value.is_empty() => options.edits = Some(value.into()),
                "--keep-edits" if !arg.contains('=') => options.keep_edits = true,
                "--registry" if !value.is_empty() => options.registry = Some(value.into()),
                "--tree" if !arg.contains('=') => tree = true,
                "--applets" => {
                    let names: Vec<_> = value.split(',').collect();
                    if !names.iter().all(|name| valid_applet(name)) {
                        return Err(Failure::request("invalid_request", "invalid applet name"));
                    }
                    options.applets = Some(names.into_iter().map(str::to_owned).collect());
                }
                // These tune or restrict the emulated guest. Isolation here is
                // always on and there is no translator to disable.
                "--no-jit" | "--linux-sandbox" if !arg.contains('=') => {}
                _ => {
                    return Err(Failure::request(
                        "invalid_request",
                        format!("unknown argument {arg:?}"),
                    ))
                }
            }
        }
        if tree != options.checkout.is_some() {
            return Err(Failure::request(
                "invalid_request",
                "--tree and --checkout must be used together",
            ));
        }
        let mounted = options.root.is_some() && options.checkout.is_some();
        let needs_mount = options.packages.is_some()
            || options.edits.is_some()
            || options.registry.is_some()
            || options.keep_edits;
        if needs_mount && !mounted || options.keep_edits && options.edits.is_none() {
            return Err(Failure::request(
                "invalid_request",
                "packages require a toolchain and a mounted workspace",
            ));
        }
        Ok(options)
    }
}

/// Each name becomes a link in the guest's /bin.
pub fn valid_applet(name: &str) -> bool {
    (1..=32).contains(&name.len())
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-[".contains(&b))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub command: String,
    pub files: Files,
}

impl Request {
    pub fn parse(bytes: &[u8]) -> Result<Self, Failure> {
        let invalid = |message: &str| Failure::request("invalid_request", message);
        if bytes.len() > MAX_REQUEST_BYTES {
            return Err(invalid("request is too large"));
        }
        let text = std::str::from_utf8(bytes)
            .map_err(|_| Failure::request("encoding", "request is not valid UTF-8"))?;
        let request: Self = serde_json::from_str(text)
            .map_err(|_| invalid("request must be one object with a command and text files"))?;
        if request.command.trim().is_empty() {
            return Err(invalid("command must be a non-empty string"));
        }
        if request.command.contains('\0') {
            return Err(invalid("command contains a NUL byte"));
        }
        if request.command.len() > MAX_COMMAND_BYTES {
            return Err(invalid("command is too long"));
        }
        validate(&request.files).map_err(|(code, message)| Failure::request(code, message))?;
        Ok(request)
    }
}

fn valid_path(path: &str) -> bool {
    path.len() <= 240
        && path.split('/').all(|s| {
            (1..=64).contains(&s.len())
                && s != "."
                && s != ".."
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        })
}

pub fn validate(files: &Files) -> Result<(), (&'static str, String)> {
    if files.len() > MAX_FILES {
        return Err(("file_limit", format!("more than {MAX_FILES} files")));
    }
    for (path, text) in files {
        if !valid_path(path) {
            return Err(("path", format!("{path:?} is not a valid file key")));
        }
        if text.len() > MAX_FILE_BYTES {
            return Err((
                "file_limit",
                format!("{path} exceeds {MAX_FILE_BYTES} bytes"),
            ));
        }
        for (i, _) in path.match_indices('/') {
            if files.contains_key(&path[..i]) {
                return Err((
                    "path",
                    format!("{} is both a file and a directory", &path[..i]),
                ));
            }
        }
    }
    Ok(())
}

/// Output of a command that may run for a long time. Keeps the start and the
/// end, where a build or test reports what went wrong.
#[cfg(any(target_os = "linux", test))]
#[derive(Default)]
pub struct Excerpt {
    head: Vec<u8>,
    tail: Vec<u8>,
    total: usize,
}

#[cfg(any(target_os = "linux", test))]
impl Excerpt {
    const HEAD: usize = 1024;
    const TAIL: usize = MAX_TEXT_BYTES;

    pub fn push(&mut self, bytes: &[u8]) {
        self.total += bytes.len();
        let room = (Self::HEAD - self.head.len()).min(bytes.len());
        self.head.extend_from_slice(&bytes[..room]);
        self.tail.extend_from_slice(&bytes[room..]);
        if self.tail.len() > 16 * Self::TAIL {
            self.tail.drain(..self.tail.len() - Self::TAIL);
        }
    }

    pub fn into_bytes(mut self) -> Vec<u8> {
        if self.total <= MAX_TEXT_BYTES {
            self.head.extend_from_slice(&self.tail);
            return self.head;
        }
        let head = String::from_utf8_lossy(&self.head).into_owned();
        let note = format!("\n[output shortened from {} bytes]\n", self.total);
        // Replacing invalid bytes can lengthen the text, so measure it after.
        let tail = String::from_utf8_lossy(&self.tail);
        let mut start = tail
            .len()
            .saturating_sub(MAX_TEXT_BYTES - head.len().min(MAX_TEXT_BYTES / 2) - note.len());
        while !tail.is_char_boundary(start) {
            start += 1;
        }
        let mut end = head.len().min(MAX_TEXT_BYTES / 2);
        while !head.is_char_boundary(end) {
            end -= 1;
        }
        [&head[..end], &note, &tail[start..]].concat().into_bytes()
    }
}

pub struct Outcome {
    pub output: Vec<u8>,
    pub exit_code: u8,
    pub files: Files,
}

impl Outcome {
    pub fn encode(self) -> Result<String, Failure> {
        validate(&self.files).map_err(|(code, message)| Failure::run(code, message))?;
        let text = String::from_utf8_lossy(&self.output);
        let mut end = text.len().min(MAX_TEXT_BYTES);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        Ok(
            json!({"text": &text[..end], "exit_code": self.exit_code, "files": self.files})
                .to_string(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(args: &[&str]) -> Result<Options, Failure> {
        Options::parse(args.iter().map(|s| s.to_string()))
    }

    #[test]
    fn arguments_are_bounded_and_unknown_ones_are_rejected() {
        let parsed = options(&["--timeout-ms=1500", "--memory-mib=128", "--busybox=/b"]).unwrap();
        assert_eq!(parsed.timeout, Duration::from_millis(1500));
        assert_eq!((parsed.memory_mib, parsed.busybox), (128, "/b".into()));
        let parsed = options(&["--tree", "--checkout=/c", "--root=/r"]).unwrap();
        assert_eq!(parsed.checkout, Some("/c".into()));
        assert_eq!(parsed.root, Some("/r".into()));
        let parsed = options(&["--applets=sh,[,[["]).unwrap();
        assert_eq!(parsed.applets.unwrap(), ["sh", "[", "[["]);
        for bad in [
            "--timeout-ms=99",
            "--timeout-ms",
            "--memory-mib=513",
            "--net=on",
            "--tree",
            "--checkout=/c",
            "--root",
            "--registry=/r",
            "--packages=/p",
            "--keep-edits",
            "--no-jit=1",
            "--busybox",
            "--applets",
            "--applets=",
            "--applets=sh,../x",
        ] {
            assert_eq!(options(&[bad]).err().unwrap().exit, 2, "{bad}");
        }
    }

    #[test]
    fn requests_follow_the_shared_grammar() {
        let code = |s: &str| Request::parse(s.as_bytes()).err().map(|f| f.code);
        assert_eq!(code(r#"{"command":"ls","files":{"a/b":"x"}}"#), None);
        for (request, expected) in [
            (r#"{"command":" ","files":{}}"#, "invalid_request"),
            (r#"{"command":"a\u0000b","files":{}}"#, "invalid_request"),
            (
                r#"{"command":"ls","files":{},"cwd":"/"}"#,
                "invalid_request",
            ),
            (r#"{"command":"ls","files":{"a/../b":""}}"#, "path"),
            (r#"{"command":"ls","files":{"a":"","a/b":""}}"#, "path"),
            (r#"{"command":"ls","files":{"":""}}"#, "path"),
        ] {
            assert_eq!(code(request), Some(expected), "{request}");
        }
    }

    #[test]
    fn long_output_keeps_its_start_and_end_within_the_limit() {
        let mut short = Excerpt::default();
        short.push(&[b'a'; 1000]);
        short.push(&[b'b'; 3096]);
        assert_eq!(
            short.into_bytes(),
            [[b'a'; 1000].as_slice(), &[b'b'; 3096]].concat()
        );
        for filler in ["é".as_bytes(), b"\xff", b"x"] {
            let mut long = Excerpt::default();
            long.push(b"first line\n");
            for _ in 0..200_000 {
                long.push(filler);
            }
            long.push(b"\nlast line\n");
            let text = String::from_utf8(long.into_bytes()).unwrap();
            assert!(text.len() <= MAX_TEXT_BYTES && text.len() > 3500);
            assert!(text.starts_with("first line\n") && text.ends_with("\nlast line\n"));
            assert!(text.contains("[output shortened from "));
        }
    }

    #[test]
    fn output_is_cut_on_a_character_boundary() {
        let outcome = Outcome {
            output: [b"a".as_slice(), "é".repeat(3000).as_bytes()].concat(),
            exit_code: 7,
            files: Files::new(),
        };
        let value: serde_json::Value = serde_json::from_str(&outcome.encode().unwrap()).unwrap();
        assert_eq!(value["text"].as_str().unwrap().len(), 4095);
        assert_eq!(value["exit_code"], 7);
    }
}
