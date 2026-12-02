//! Tenant-scoped, offline workspace shells. Only the trusted runner sees this protocol.
use agent_driver::{Result, ShellResult, WorkspaceShell};
use regional_sandbox::Daytona;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashSet},
    env, fs,
    io::{Read, Write},
    path::PathBuf,
    process::{Command, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    node: PathBuf,
    package_dir: PathBuf,
    pub tenants: HashSet<String>,
}

impl Config {
    pub fn load(daytona: &Daytona) -> Result<Option<Self>> {
        let Some(path) = env::var_os("REGIONAL_GUEST_CONFIG") else {
            return Ok(None);
        };
        let config: Self =
            serde_json::from_reader(fs::File::open(path).map_err(|e| e.to_string())?)
                .map_err(|_| "invalid REGIONAL_GUEST_CONFIG")?;
        if !config.node.is_absolute()
            || !config.node.is_file()
            || !config.package_dir.is_absolute()
            || !config.package_dir.join("src/main.mjs").is_file()
        {
            return Err("guest node and package_dir must be absolute deployment paths".into());
        }
        for name in &config.tenants {
            if name.is_empty()
                || name.len() > 64
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
            {
                return Err("invalid guest tenant".into());
            }
            if daytona.authorized(name) {
                return Err("choose one exec backend per tenant".into());
            }
        }
        Ok(Some(config))
    }
}

pub struct Shell {
    config: Config,
    shutdown: Arc<AtomicBool>,
}

type Files = BTreeMap<String, String>;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Output {
    text: String,
    exit_code: u8,
    files: Files,
}

impl Shell {
    pub fn new(config: &Config, shutdown: Arc<AtomicBool>) -> Self {
        Self {
            config: config.clone(),
            shutdown,
        }
    }

    fn run(&self, request: Vec<u8>, stop: &mut dyn FnMut() -> bool) -> Result<Output> {
        // A maximum-size UTF-8 workspace may expand sixfold under JSON escaping.
        const MAX_WIRE: u64 = 2 * 1024 * 1024;
        let mut cmd = Command::new(&self.config.node);
        cmd.env_clear()
            .current_dir("/")
            .args([
                "--experimental-wasm-jspi",
                "--disable-warning=ExperimentalWarning",
                "--permission",
                "--max-old-space-size=128",
                "--max-semi-space-size=16",
            ])
            .arg(format!(
                "--allow-fs-read={}",
                self.config.package_dir.display()
            ))
            .arg(self.config.package_dir.join("src/main.mjs"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            // Also bound a CPU-bound guest orphaned by abrupt worker death.
            unsafe {
                cmd.pre_exec(|| {
                    let limit = libc::rlimit {
                        rlim_cur: 30,
                        rlim_max: 30,
                    };
                    if libc::setrlimit(libc::RLIMIT_CPU, &limit) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        }
        let mut child = cmd.spawn().map_err(|_| "cannot launch guest runner")?;
        let mut stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        thread::scope(|scope| {
            let writer = scope.spawn(move || stdin.write_all(&request));
            let reader = scope.spawn(move || {
                let mut bytes = Vec::new();
                stdout.take(MAX_WIRE + 1).read_to_end(&mut bytes)?;
                Ok::<_, std::io::Error>(bytes)
            });
            let deadline = Instant::now() + Duration::from_secs(30);
            let status = loop {
                match child.try_wait() {
                    Ok(Some(status)) => break Ok(status),
                    Ok(None)
                        if Instant::now() < deadline
                            && !self.shutdown.load(Ordering::Acquire)
                            && !stop() =>
                    {
                        thread::sleep(Duration::from_millis(100))
                    }
                    _ => {
                        let _ = child.kill();
                        let _ = child.wait();
                        break Err("guest stopped or timed out");
                    }
                }
            }?;
            if !status.success() {
                return Err("guest rejected workspace or command".into());
            }
            writer
                .join()
                .map_err(|_| "guest input failed")?
                .map_err(|_| "guest input failed")?;
            let bytes = reader
                .join()
                .map_err(|_| "guest output failed")?
                .map_err(|_| "guest output failed")?;
            if bytes.len() as u64 > MAX_WIRE {
                return Err("guest result too large".into());
            }
            serde_json::from_slice(&bytes).map_err(|_| "invalid guest response".into())
        })
    }
}

impl WorkspaceShell for Shell {
    fn execute(
        &mut self,
        command: &str,
        files: &Value,
        stop: &mut dyn FnMut() -> bool,
    ) -> Result<ShellResult> {
        let base: Files = serde_json::from_value(files.clone()).map_err(|_| "invalid workspace")?;
        let base_digest = regional_agent::workspace_digest(&base);
        let request = serde_json::to_vec(&json!({"command":command, "files":files}))
            .map_err(|e| e.to_string())?;
        // The disposable guest has no authority or external effects. If it fails to
        // return a complete result, all private writes are discarded.
        let result = match self.run(request, stop) {
            Ok(output) => output,
            Err(reason) => {
                return Ok(ShellResult {
                    text: reason,
                    exit_code: 125,
                    base_digest,
                    changes: BTreeMap::new(),
                })
            }
        };
        let mut changes = BTreeMap::new();
        for path in base.keys() {
            if !result.files.contains_key(path) {
                changes.insert(path.clone(), None);
            }
        }
        for (path, content) in result.files {
            if base.get(&path) != Some(&content) {
                changes.insert(path, Some(content));
            }
        }
        Ok(ShellResult {
            text: result.text,
            exit_code: result.exit_code,
            base_digest,
            changes,
        })
    }
}
