//! Tenant-scoped, offline workspace shells. Only the trusted runner sees this protocol.
pub mod preboot;
use crate::toolchain_image::{Installed, Selection};
use agent_driver::{Result, ShellResult, TreeResult, WorkspaceShell};
use regional_profiles::Profile;
use regional_workspace::{ArtifactCache, Tree};
use ring::digest::{Context as Sha256Context, SHA256};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashSet},
    env, fs,
    io::{Read, Write},
    num::NonZeroU32,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    },
    thread,
    time::{Duration, Instant},
};

fn explicit_bool<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<Option<bool>, D::Error> {
    bool::deserialize(input).map(Some)
}

#[derive(Clone, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Engine {
    Node {
        node: PathBuf,
        package_dir: PathBuf,
    },
    Embedded {
        embedded_v8: PathBuf,
        workspace_db: Option<PathBuf>,
        #[serde(flatten)]
        selection: Selection,
        #[serde(default)]
        eager_node_images: bool,
        #[serde(default, deserialize_with = "explicit_bool")]
        wasm_baseline_only: Option<bool>,
        preboot_idle_ms: Option<NonZeroU32>,
        macos_isolation: Option<MacIsolation>,
        #[cfg(target_os = "linux")]
        linux_isolation: Option<LinuxIsolation>,
    },
    /// Runs the shell on the host kernel in fresh namespaces.
    #[cfg(target_os = "linux")]
    Native {
        native_linux: PathBuf,
        #[serde(flatten)]
        system: System,
        workspace_db: Option<PathBuf>,
        /// Holds copies of open workspaces. Defaults to a sibling of the database.
        workspace_copies: Option<PathBuf>,
        /// Wall time for one command, 20 seconds unless set.
        command_seconds: Option<NonZeroU32>,
        linux_isolation: Option<LinuxIsolation>,
        #[serde(skip)]
        checkouts: Option<Arc<crate::checkout::Checkouts>>,
        packages: Option<crate::packages::Settings>,
        #[serde(skip)]
        installed: Option<Arc<crate::packages::Packages>>,
    },
}

/// What a native command finds outside its workspace.
#[cfg(target_os = "linux")]
#[derive(Clone, Deserialize)]
enum System {
    #[serde(rename = "busybox")]
    Busybox(Busybox),
    /// An installed Linux root, such as an exported container image.
    #[serde(rename = "toolchain")]
    Root(Root),
}

#[cfg(target_os = "linux")]
#[derive(Clone, Deserialize)]
#[serde(from = "PathBuf")]
struct Busybox {
    path: PathBuf,
    /// Its command names, listed once at startup.
    applets: String,
}

#[cfg(target_os = "linux")]
impl From<PathBuf> for Busybox {
    fn from(path: PathBuf) -> Self {
        let applets = String::new();
        Self { path, applets }
    }
}

#[cfg(target_os = "linux")]
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Root {
    name: Profile,
    root: PathBuf,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct MacIsolation {
    rss_limit_mib: NonZeroU32,
}

#[cfg(target_os = "linux")]
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LinuxIsolation {
    pub cgroup_root: PathBuf,
    pub memory_mib: NonZeroU32,
    pub pids_max: NonZeroU32,
    pub cpu_percent: NonZeroU32,
}

#[cfg(target_os = "linux")]
impl LinuxIsolation {
    fn fingerprint(&self, hash: &mut Sha256Context) {
        hash.update(b"linux-seccomp-cgroup-v1");
        hash.update(&self.memory_mib.get().to_le_bytes());
        hash.update(&self.pids_max.get().to_le_bytes());
        hash.update(&self.cpu_percent.get().to_le_bytes());
    }

    fn reserve(&self, cmd: &mut Command) -> std::result::Result<crate::linux::Group, GuestError> {
        crate::linux::Group::reserve(self, cmd).map_err(|e| {
            eprintln!("guest isolation setup failed: {e}");
            GuestError::Invalid("Linux guest isolation unavailable")
        })
    }
}

#[derive(Clone, Deserialize)]
pub struct Config {
    #[serde(flatten)]
    engine: Engine,
    pub tenants: HashSet<String>,
    #[serde(default)]
    disable_jit: bool,
    #[serde(skip)]
    image_digest: String,
    #[serde(skip)]
    cache: Option<ArtifactCache>,
    #[serde(skip)]
    images: Arc<crate::toolchain_image::Cache>,
}

impl Config {
    pub fn image_digest(&self) -> &str {
        &self.image_digest
    }

    pub fn profile(&self) -> &'static str {
        match &self.engine {
            Engine::Node { .. } => "inline",
            #[cfg(target_os = "linux")]
            Engine::Native { system, .. } => match system {
                System::Root(root) => root.name.name(),
                System::Busybox(_) if self.cache.is_some() => "busybox",
                System::Busybox(_) => "inline",
            },
            Engine::Embedded { .. } => self
                .toolchain()
                .map_or("busybox", |tool| tool.deployment.mount.profile.name()),
        }
    }

    /// Wall time the guest itself allows a command.
    fn command_seconds(&self) -> u64 {
        #[cfg(target_os = "linux")]
        if let Engine::Native {
            command_seconds: Some(seconds),
            ..
        } = &self.engine
        {
            return seconds.get().into();
        }
        20
    }

    /// Wall time for a whole guest, with room to start it and save its edits.
    fn guest_limit(&self) -> Duration {
        Duration::from_secs(self.command_seconds() + 10)
    }

    /// The same, including an install that the command may have to wait for.
    fn turn_limit(&self) -> Duration {
        #[cfg(target_os = "linux")]
        if let Engine::Native {
            packages: Some(settings),
            ..
        } = &self.engine
        {
            return self.guest_limit() + Duration::from_secs(settings.install_seconds() + 10);
        }
        self.guest_limit()
    }

    pub fn memory_mib(&self) -> u32 {
        #[cfg(target_os = "linux")]
        if let Engine::Native {
            system: System::Root(_),
            linux_isolation: Some(policy),
            ..
        } = &self.engine
        {
            return policy.memory_mib.get();
        }
        // Inline and BusyBox use the default in guest-shell/src/runner.mjs.
        self.toolchain()
            .map_or(64, |tool| tool.deployment.memory_mib)
    }

    fn toolchain(&self) -> Option<&Installed> {
        match &self.engine {
            Engine::Embedded { selection, .. } => selection.0.as_deref(),
            _ => None,
        }
    }

    fn preboot_idle(&self) -> Option<Duration> {
        match self.engine {
            Engine::Embedded {
                preboot_idle_ms: Some(ms),
                ..
            } => Some(Duration::from_millis(ms.get().into())),
            _ => None,
        }
    }

    fn baseline_only(&self) -> bool {
        match self.engine {
            // Preboot targets short, memory-sensitive shells. Preserve explicit
            // overrides and the existing default for ordinary and CPU-heavy work.
            Engine::Embedded {
                wasm_baseline_only, ..
            } => wasm_baseline_only.unwrap_or_else(|| self.preboot_idle().is_some()),
            _ => false,
        }
    }

    fn validate_toolchain(&self) -> Result<()> {
        let tool = self.toolchain();
        if let Some(ttl) = self.preboot_idle() {
            if !cfg!(unix) || tool.is_some() || ttl > Duration::from_secs(10) {
                return Err(
                    "preboot_idle_ms requires embedded BusyBox on Unix and 1..10000 ms".into(),
                );
            }
        }
        if matches!(
            &self.engine,
            Engine::Embedded {
                eager_node_images: true,
                ..
            }
        ) && tool.map(|tool| tool.deployment.mount.profile) != Some(Profile::Node)
        {
            return Err("eager_node_images requires node_toolchain".into());
        }
        if let Some(tool) = tool {
            let profile = tool.deployment.mount.profile;
            let dir = &tool.directory;
            if !dir.is_absolute()
                || !dir.join(profile.filename()).is_file()
                || !dir.join("debian.erofs").is_file()
            {
                return Err(format!(
                    "unsupported {} profile: requires an absolute directory with {} and debian.erofs",
                    profile.name(),
                    profile.filename()
                ));
            }
        }
        Ok(())
    }

    pub fn artifacts(&self) -> Result<&ArtifactCache> {
        self.cache
            .as_ref()
            .ok_or_else(|| "embedded_v8 and workspace storage required".into())
    }

    pub fn database(&self) -> Option<&std::path::Path> {
        match &self.engine {
            Engine::Embedded { workspace_db, .. } => workspace_db.as_deref(),
            #[cfg(target_os = "linux")]
            Engine::Native { workspace_db, .. } => workspace_db.as_deref(),
            _ => None,
        }
    }

    pub fn load() -> Result<Option<Self>> {
        let Some(path) = env::var_os("REGIONAL_GUEST_CONFIG") else {
            return Ok(None);
        };
        Self::from_file(std::path::Path::new(&path), None).map(Some)
    }

    pub fn from_file(path: &std::path::Path, shared: Option<&Self>) -> Result<Self> {
        let mut config: Self =
            serde_json::from_reader(fs::File::open(path).map_err(|e| e.to_string())?)
                .map_err(|_| "invalid REGIONAL_GUEST_CONFIG")?;
        let absolute = |path: &mut PathBuf| -> Result<()> {
            if !path.is_absolute() || !path.is_file() {
                return Err("guest executable must be an absolute file path".into());
            }
            *path = path.canonicalize().map_err(|e| e.to_string())?;
            Ok(())
        };
        match &mut config.engine {
            Engine::Node { node, package_dir } => {
                absolute(node)?;
                if !package_dir.is_absolute() || !package_dir.join("src/main.mjs").is_file() {
                    return Err("guest package_dir must be an absolute deployment path".into());
                }
                *package_dir = package_dir.canonicalize().map_err(|e| e.to_string())?;
            }
            Engine::Embedded {
                embedded_v8,
                workspace_db,
                macos_isolation,
                #[cfg(target_os = "linux")]
                linux_isolation,
                ..
            } => {
                absolute(embedded_v8)?;
                if macos_isolation.is_some() && !cfg!(target_os = "macos") {
                    return Err("macos_isolation requires macOS".into());
                }
                #[cfg(target_os = "linux")]
                if let Some(policy) = linux_isolation {
                    crate::linux::validate(policy).map_err(|e| format!("linux_isolation: {e}"))?;
                }
                if workspace_db
                    .as_ref()
                    .is_some_and(|p| !p.is_absolute() || p.is_dir())
                {
                    return Err("workspace_db must be an absolute file path".into());
                }
            }
            #[cfg(target_os = "linux")]
            Engine::Native {
                native_linux,
                system,
                workspace_db,
                workspace_copies,
                command_seconds,
                linux_isolation,
                packages,
                ..
            } => {
                if let Some(settings) = packages {
                    settings.validate()?;
                    let System::Root(Root {
                        name: Profile::Bun | Profile::Node,
                        ..
                    }) = system
                    else {
                        return Err("packages require a bun or node toolchain".into());
                    };
                }
                if command_seconds.is_some_and(|n| n.get() > 3600) {
                    return Err("command_seconds must be 1..3600".into());
                }
                absolute(native_linux)?;
                match system {
                    System::Busybox(busybox) => {
                        absolute(&mut busybox.path)?;
                        let listed = Command::new(&busybox.path)
                            .arg("--list")
                            .env_clear()
                            .output()
                            .map_err(|e| format!("busybox: {e}"))?;
                        busybox.applets = String::from_utf8_lossy(&listed.stdout)
                            .lines()
                            .collect::<Vec<_>>()
                            .join(",");
                    }
                    System::Root(Root { name, root }) => {
                        if *name == Profile::Chromium {
                            return Err("native_linux does not support the browser profile".into());
                        }
                        if !root.is_absolute() || !root.is_dir() {
                            return Err("toolchain root must be an absolute directory".into());
                        }
                        *root = root.canonicalize().map_err(|e| e.to_string())?;
                        // Nothing else bounds what a language runtime allocates.
                        if linux_isolation.is_none() {
                            return Err("a native toolchain requires linux_isolation".into());
                        }
                    }
                }
                for path in [&*workspace_db, &*workspace_copies].into_iter().flatten() {
                    if !path.is_absolute() {
                        return Err("workspace paths must be absolute".into());
                    }
                }
                if let Some(policy) = linux_isolation {
                    crate::linux::validate(policy).map_err(|e| format!("linux_isolation: {e}"))?;
                }
            }
        }
        config.validate_toolchain()?;
        for name in &config.tenants {
            if name.is_empty()
                || name.len() > 64
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
            {
                return Err("invalid guest tenant".into());
            }
        }
        // The cache keys include the workspace scope. Bound retained artifact
        // bytes once per process even when several execution profiles are warm.
        config.cache = match shared {
            Some(other) if other.database() != config.database() => {
                return Err("shared worker pools require the same workspace database".into());
            }
            Some(other) => other.cache.clone(),
            None => ArtifactCache::configured(config.database().map(ToOwned::to_owned))?,
        };
        if config.cache.is_some() && matches!(config.engine, Engine::Node { .. }) {
            return Err("tree workspaces require embedded_v8 or native_linux".into());
        }
        #[cfg(target_os = "linux")]
        if let (
            true,
            Engine::Native {
                workspace_db,
                workspace_copies,
                checkouts,
                packages,
                installed,
                ..
            },
        ) = (config.cache.is_some(), &mut config.engine)
        {
            let parent = match (workspace_copies, workspace_db) {
                (Some(path), _) => path.clone(),
                (None, Some(path)) => path.with_extension("copies"),
                (None, None) => return Err("native workspaces require workspace_copies".into()),
            };
            let opened = crate::checkout::Checkouts::open(&parent)
                .map_err(|e| format!("workspace_copies: {e}"))?;
            *checkouts = Some(Arc::new(opened));
            if let Some(settings) = packages {
                let opened = crate::packages::Packages::open(settings)
                    .map_err(|e| format!("packages cache: {e}"))?;
                *installed = Some(Arc::new(opened));
            }
        }
        if config.cache.is_none() && config.toolchain().is_some() {
            return Err("offline toolchain requires workspace storage".into());
        }
        // Browser images are supplied by the deployment. Reject a mismatched
        // image before claiming any preview from the queue.
        if let Some(tool) = config.toolchain() {
            if tool.deployment.mount.profile == Profile::Chromium {
                config
                    .images
                    .open(tool, &|| false)
                    .map_err(|_| "unsupported Chromium profile: image verification failed")?;
            }
        }
        config.image_digest = config
            .fingerprint()
            .map_err(|e| format!("offline guest deployment: {e}"))?;
        #[cfg(target_os = "linux")]
        config.probe_native()?;
        Ok(config)
    }

    /// Whether this host allows the native sandbox depends on its kernel policy.
    /// Find out before claiming work instead of failing every command.
    #[cfg(target_os = "linux")]
    fn probe_native(&self) -> Result<()> {
        let Engine::Native {
            checkouts,
            installed,
            ..
        } = &self.engine
        else {
            return Ok(());
        };
        let shutdown = Arc::new(AtomicBool::new(false));
        let mut shell = Shell::new(self, "agent/probe/startup", shutdown);
        let request = br#"{"command":"echo ready","files":{}}"#.to_vec();
        let ready = match (checkouts, &self.cache) {
            (Some(checkouts), Some(cache)) => {
                let empty = checkouts.empty().map_err(|e| e.to_string())?;
                let mut tree = Tree::empty(cache.open(&shell.key)?);
                let edits = installed
                    .as_ref()
                    .map(|packages| packages.edits())
                    .transpose()
                    .map_err(|e| e.to_string())?;
                let mounts = Mounts {
                    checkout: Some(&empty),
                    edits: edits.as_ref().map(|edits| edits.path()),
                    ..Mounts::default()
                };
                let mounted = Mounted {
                    tree: &mut tree,
                    mounts,
                };
                shell.run(request, Some(mounted), &mut || false)
            }
            _ => shell.run(request, None, &mut || false),
        };
        match ready {
            Ok(output) if output.exit_code == 0 && output.text == "ready\n" => Ok(()),
            _ => Err("native_linux cannot start a sandbox on this host. \
                 Run it by hand with a request on stdin to see why"
                .into()),
        }
    }

    // Hash the installed bytes once per immutable deployment. Exclude absolute
    // paths and tenant lists so replacement workers can mount the same image.
    fn fingerprint(&self) -> std::io::Result<String> {
        fn encode_hex(bytes: &[u8]) -> String {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let mut out = String::with_capacity(bytes.len() * 2);
            for &b in bytes {
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0x0f) as usize] as char);
            }
            out
        }
        fn hash_file(
            hash: &mut Sha256Context,
            name: &str,
            path: &std::path::Path,
        ) -> std::io::Result<()> {
            use std::io::Read;
            let mut file = fs::File::open(path)?;
            let size = file.metadata()?.len();
            hash.update(&(name.len() as u64).to_be_bytes());
            hash.update(name.as_bytes());
            hash.update(&size.to_be_bytes());
            let mut buf = [0u8; 64 * 1024];
            let mut read_total = 0u64;
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hash.update(&buf[..n]);
                read_total += n as u64;
            }
            if read_total != size {
                return Err(std::io::Error::other(
                    "guest deployment changed during startup",
                ));
            }
            Ok(())
        }
        #[cfg(target_os = "linux")]
        fn hash_root(
            hash: &mut Sha256Context,
            root: &std::path::Path,
            prefix: &str,
        ) -> std::io::Result<()> {
            use std::os::unix::fs::PermissionsExt;
            let mut names = Vec::new();
            for entry in fs::read_dir(root.join(prefix))? {
                let name = entry?.file_name().into_string();
                names.push(name.map_err(|_| std::io::Error::other("root name is not UTF-8"))?);
            }
            names.sort();
            for name in names {
                let name = if prefix.is_empty() {
                    name
                } else {
                    format!("{prefix}/{name}")
                };
                let path = root.join(&name);
                let meta = path.symlink_metadata()?;
                hash.update(&meta.permissions().mode().to_be_bytes());
                if meta.is_file() {
                    hash_file(hash, &name, &path)?;
                    continue;
                }
                hash.update(&(name.len() as u64).to_be_bytes());
                hash.update(name.as_bytes());
                if meta.is_symlink() {
                    let target = fs::read_link(&path)?.into_os_string().into_encoded_bytes();
                    hash.update(&(target.len() as u64).to_be_bytes());
                    hash.update(&target);
                } else if meta.is_dir() {
                    hash_root(hash, root, &name)?;
                    hash.update(b"end");
                }
            }
            Ok(())
        }
        let mut hash = Sha256Context::new(&SHA256);
        hash.update(b"regional-guest-shell-v1");
        hash.update(&[self.disable_jit as u8]);
        let (node, package_dir) = match &self.engine {
            Engine::Embedded {
                embedded_v8,
                eager_node_images,
                macos_isolation,
                #[cfg(target_os = "linux")]
                linux_isolation,
                ..
            } => {
                if let Some(tool) = self.toolchain() {
                    if *eager_node_images {
                        hash.update(b"node-toolchain-v1");
                    } else {
                        // The worker and child must agree on the exact manifest.
                        hash.update(tool.deployment.mount.profile.name().as_bytes());
                        hash.update(b"-verified-blocks-v1");
                        hash.update(&tool.deployment.digest);
                        let seconds = tool.deployment.mount.profile.command_seconds();
                        if seconds != 20 {
                            hash.update(&seconds.to_be_bytes());
                        }
                    }
                }
                if self.baseline_only() {
                    hash.update(b"wasm-baseline-only");
                }
                if self.preboot_idle().is_some() {
                    hash.update(b"busybox-single-use-preboot-v1");
                }
                if let Some(policy) = macos_isolation {
                    hash.update(b"macos-pure-computation-v1");
                    hash.update(&policy.rss_limit_mib.get().to_le_bytes());
                }
                #[cfg(target_os = "linux")]
                if let Some(policy) = linux_isolation {
                    policy.fingerprint(&mut hash);
                }
                // This executable embeds the SDK, Wasm and shared runner modules.
                hash_file(&mut hash, "embedded_v8", embedded_v8)?;
                return Ok(encode_hex(hash.finish().as_ref()));
            }
            Engine::Node { node, package_dir } => (node, package_dir),
            #[cfg(target_os = "linux")]
            Engine::Native {
                native_linux,
                system,
                command_seconds,
                linux_isolation,
                packages,
                ..
            } => {
                hash.update(b"linux-native-v1");
                if packages.is_some() {
                    hash.update(b"npm-packages-v1");
                }
                if let Some(seconds) = command_seconds {
                    hash.update(b"command-seconds");
                    hash.update(&seconds.get().to_be_bytes());
                }
                if let Some(policy) = linux_isolation {
                    policy.fingerprint(&mut hash);
                }
                hash_file(&mut hash, "native_linux", native_linux)?;
                match system {
                    System::Busybox(busybox) => hash_file(&mut hash, "busybox", &busybox.path)?,
                    System::Root(root) => {
                        hash.update(root.name.name().as_bytes());
                        hash_root(&mut hash, &root.root, "")?;
                    }
                }
                return Ok(encode_hex(hash.finish().as_ref()));
            }
        };
        hash_file(&mut hash, "node", node)?;
        let mut names = vec![
            "package.json".to_owned(),
            "node_modules/unkernel/package.json".to_owned(),
            "node_modules/unkernel/dist/unkernel.wasm".to_owned(),
        ];
        for dir in [
            "src",
            "node_modules/unkernel/dist",
            "node_modules/unkernel/dist/_chunks",
        ] {
            for entry in fs::read_dir(package_dir.join(dir))? {
                let entry = entry?;
                if entry.path().extension().is_some_and(|ext| ext == "mjs") {
                    let name = entry
                        .file_name()
                        .into_string()
                        .map_err(|_| std::io::Error::other("invalid guest module name"))?;
                    names.push(format!("{dir}/{name}"));
                }
            }
        }
        names.sort();
        for name in names {
            let path = package_dir.join(&name).canonicalize()?;
            if !path.starts_with(package_dir) || !path.is_file() {
                return Err(std::io::Error::other(
                    "guest package must contain regular files",
                ));
            }
            hash_file(&mut hash, &name, &path)?;
        }
        Ok(encode_hex(hash.finish().as_ref()))
    }
}

#[cfg(target_os = "macos")]
fn resident_bytes(pid: u32) -> Option<u64> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage_info_v0>::uninit();
    // SAFETY: RUSAGE_INFO_V0 fills the corresponding structure on success.
    let usage = unsafe {
        if libc::proc_pid_rusage(pid as i32, libc::RUSAGE_INFO_V0, usage.as_mut_ptr().cast()) != 0 {
            return None;
        }
        usage.assume_init()
    };
    Some(usage.ri_resident_size)
}

#[cfg(not(target_os = "macos"))]
fn resident_bytes(_: u32) -> Option<u64> {
    None
}

enum GuestError {
    Interrupted,
    Invalid(&'static str),
}

impl From<&'static str> for GuestError {
    fn from(message: &'static str) -> Self {
        Self::Invalid(message)
    }
}

pub struct Shell {
    key: String,
    config: Config,
    shutdown: Arc<AtomicBool>,
    ticket: Option<preboot::Ticket>,
}

type Files = BTreeMap<String, String>;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Output {
    text: String,
    exit_code: u8,
    files: Files,
    timings: Option<NodeTimings>,
}

// Only allow bounded counters on the private metrics channel. These never
// enter a result, transcript, receipt or workspace.
#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct NodeTimings {
    startup_ms: u32,
    compile_ms: u32,
    boot_ms: u32,
    first_workspace_ms: Option<u32>,
    command_ms: u32,
    workspace_requests: u32,
    tool_bytes_read: u64,
    image_bytes: u64,
    image_rpc_us: u64,
    workspace_rpc_us: u64,
}

// The isolation reservation must outlive the child, including on early returns.
struct Process {
    child: Child,
    rss_limit: Option<u64>,
    #[cfg(target_os = "linux")]
    group: Option<crate::linux::Group>,
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Launch {
    process: Process,
    images: Option<crate::toolchain_image::Images>,
    measure: bool,
    start: Instant,
    spawn: Duration,
}

/// A durable workspace attached to one command. The native guest reads its
/// input from a host copy and returns only the edits.
struct Mounted<'a> {
    tree: &'a mut Tree,
    mounts: Mounts<'a>,
}

#[derive(Clone, Copy, Default)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
struct Mounts<'a> {
    checkout: Option<&'a std::path::Path>,
    packages: Option<&'a std::path::Path>,
    edits: Option<&'a std::path::Path>,
    /// Run an install for this long and leave its files in `edits`.
    install_seconds: Option<u64>,
}

impl Config {
    fn launch(
        &self,
        tree: bool,
        mounts: Mounts<'_>,
        preboot: bool,
        expired: &dyn Fn() -> bool,
        stop: &mut dyn FnMut() -> bool,
    ) -> std::result::Result<Launch, GuestError> {
        // Only the native Linux guest reads a host copy.
        #[cfg(not(target_os = "linux"))]
        let _ = mounts;
        #[cfg(target_os = "linux")]
        let mut group = None;
        let mut rss_limit = None;
        let mut images = None;
        let mut cmd = match &self.engine {
            Engine::Embedded {
                embedded_v8,
                eager_node_images,
                macos_isolation,
                #[cfg(target_os = "linux")]
                linux_isolation,
                ..
            } => {
                let mut cmd = Command::new(embedded_v8);
                if let Some(tool) = self.toolchain() {
                    if !tree {
                        return Err("offline toolchain requires a mounted workspace".into());
                    }
                    if *eager_node_images {
                        cmd.arg(format!("--node-toolchain={}", tool.directory.display()));
                    } else {
                        let opened = self.images.open(tool, expired);
                        if expired() || stop() {
                            return Err("guest stopped or timed out".into());
                        }
                        images = Some(opened.map_err(|_| "guest rejected workspace or command")?);
                    }
                }
                #[cfg(target_os = "linux")]
                if let Some(policy) = linux_isolation {
                    group = Some(policy.reserve(&mut cmd)?);
                }
                if let Some(policy) = macos_isolation {
                    cmd.arg("--macos-sandbox");
                    rss_limit = Some(u64::from(policy.rss_limit_mib.get()) << 20);
                }
                if self.baseline_only() {
                    cmd.arg("--wasm-baseline-only");
                }
                cmd
            }
            #[cfg(target_os = "linux")]
            Engine::Native {
                native_linux,
                system,
                linux_isolation,
                packages,
                ..
            } => {
                if preboot {
                    return Err("the native guest has nothing to preboot".into());
                }
                let path = |flag: &str, path: &std::path::Path| {
                    let mut arg = std::ffi::OsString::from(flag);
                    arg.push(path);
                    arg
                };
                let mut cmd = Command::new(native_linux);
                match system {
                    System::Busybox(busybox) => cmd
                        .arg(path("--busybox=", &busybox.path))
                        .arg(format!("--applets={}", busybox.applets)),
                    System::Root(root) => cmd.arg(path("--root=", &root.root)),
                };
                for (flag, value) in [
                    ("--checkout=", mounts.checkout),
                    ("--packages=", mounts.packages),
                    ("--edits=", mounts.edits),
                ] {
                    if let Some(value) = value {
                        cmd.arg(path(flag, value));
                    }
                }
                if let (Some(settings), Some(_)) = (packages, mounts.edits) {
                    cmd.arg(path("--registry=", &settings.registry));
                }
                if mounts.install_seconds.is_some() {
                    cmd.arg("--keep-edits");
                }
                if let Some(policy) = linux_isolation {
                    group = Some(policy.reserve(&mut cmd)?);
                }
                cmd
            }
            Engine::Node { node, package_dir } => {
                let mut cmd = Command::new(node);
                cmd.args([
                    "--experimental-wasm-jspi",
                    "--disable-warning=ExperimentalWarning",
                    "--permission",
                    "--max-old-space-size=128",
                    "--max-semi-space-size=16",
                ])
                .arg(format!("--allow-fs-read={}", package_dir.display()))
                .arg(package_dir.join("src/main.mjs"));
                cmd
            }
        };
        cmd.env_clear()
            .current_dir("/")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if tree {
            cmd.arg("--tree");
        }
        // Keep --tree first so an older runner reads just one request before
        // rejecting the unknown flag, even while the reply pipe is open.
        if let (Some(_), Some(tool)) = (&images, self.toolchain()) {
            cmd.arg(tool.deployment.block_flag());
            let seconds = tool.deployment.mount.profile.command_seconds();
            if seconds != 20 {
                cmd.arg(format!("--timeout-ms={}", seconds * 1000));
            }
        }
        if preboot {
            cmd.arg("--preboot");
        }
        #[cfg(target_os = "linux")]
        if matches!(self.engine, Engine::Native { .. }) {
            let seconds = mounts.install_seconds.unwrap_or(self.command_seconds());
            cmd.arg(format!("--timeout-ms={}", seconds * 1000));
        }
        if self.disable_jit {
            cmd.arg("--no-jit");
        }
        let measure =
            self.toolchain().is_some() && env::var_os("REGIONAL_WORKSPACE_METRICS").is_some();
        if measure {
            cmd.arg("--node-metrics");
        }
        // The native guest limits its own CPU time. Without a hook here the
        // standard library can spawn it without copying this process.
        #[cfg(target_os = "linux")]
        let limits_itself = matches!(self.engine, Engine::Native { .. });
        #[cfg(not(target_os = "linux"))]
        let limits_itself = false;
        #[cfg(unix)]
        if !limits_itself {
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
        if expired() {
            return Err("guest stopped or timed out".into());
        }
        let start = Instant::now();
        let child = cmd.spawn().map_err(|_| GuestError::Interrupted)?;
        Ok(Launch {
            process: Process {
                child,
                rss_limit,
                #[cfg(target_os = "linux")]
                group,
            },
            images,
            measure,
            start,
            spawn: start.elapsed(),
        })
    }
}

impl Shell {
    pub fn new(config: &Config, key: &str, shutdown: Arc<AtomicBool>) -> Self {
        Self {
            key: key.into(),
            config: config.clone(),
            shutdown,
            ticket: None,
        }
    }

    pub fn with_preboot(mut self, ticket: Option<preboot::Ticket>) -> Self {
        self.ticket = ticket;
        self
    }

    fn supervise(
        &self,
        child: &mut std::process::Child,
        pipe_closed: mpsc::Receiver<()>,
        rss_limit: Option<u64>,
        deadline: Instant,
        stop: &mut dyn FnMut() -> bool,
    ) -> std::result::Result<std::process::ExitStatus, GuestError> {
        let started = Instant::now();
        let mut next_inspection = started;
        let interval = Duration::from_millis(if rss_limit.is_some() { 20 } else { 100 });
        let mut recheck = Duration::ZERO;
        loop {
            if let Some(status) = child.try_wait().map_err(|_| GuestError::Interrupted)? {
                return Ok(status);
            }
            if Instant::now() >= deadline || self.shutdown.load(Ordering::Acquire) {
                return Err("guest stopped or timed out".into());
            }
            if let Some(limit) = rss_limit {
                let Some(bytes) = resident_bytes(child.id()) else {
                    // A process may have exited between try_wait and the sample.
                    return child
                        .try_wait()
                        .map_err(|_| GuestError::Interrupted)?
                        .ok_or(GuestError::Invalid("guest memory sample failed"));
                };
                if bytes > limit {
                    return Err("guest RSS limit exceeded".into());
                }
            }
            if Instant::now() >= next_inspection {
                if stop() {
                    return Err("guest stopped or timed out".into());
                }
                // Each check reads the owner. Ask a long command less often.
                let pause = (started.elapsed() / 20)
                    .clamp(Duration::from_millis(100), Duration::from_secs(1));
                next_inspection = Instant::now() + pause;
            }
            // A result normally closes the pipe just before process exit. Wake
            // promptly, but keep supervising a child that closes stdout early.
            let wait = interval.min(deadline.saturating_duration_since(Instant::now()));
            if !recheck.is_zero() {
                thread::sleep(recheck.min(wait));
                recheck = (recheck * 2).min(interval);
            } else if pipe_closed.recv_timeout(wait) != Err(mpsc::RecvTimeoutError::Timeout) {
                recheck = Duration::from_millis(1);
            }
        }
    }

    fn run(
        &mut self,
        request: Vec<u8>,
        workspace: Option<Mounted<'_>>,
        stop: &mut dyn FnMut() -> bool,
    ) -> std::result::Result<Output, GuestError> {
        // A maximum-size UTF-8 workspace may expand sixfold under JSON escaping.
        const MAX_WIRE: u64 = 2 * 1024 * 1024;
        let preparation = Instant::now();
        let mounted = workspace.is_some();
        let (tree, mounts) = match workspace {
            Some(Mounted { tree, mounts }) => (Some(tree), mounts),
            None => (None, Mounts::default()),
        };
        let limit = mounts
            .install_seconds
            .map(|seconds| Duration::from_secs(seconds + 10));
        let deadline = preparation + limit.unwrap_or(self.config.guest_limit());
        let expired = || self.shutdown.load(Ordering::Acquire) || Instant::now() >= deadline;
        let warm = self.ticket.as_mut().and_then(|ticket| ticket.take(mounted));
        let Launch {
            mut process,
            images,
            measure,
            start,
            spawn,
        } = match warm {
            Some(launch) => {
                if expired() || stop() {
                    return Err("guest stopped or timed out".into());
                }
                launch
            }
            None => self.config.launch(mounted, mounts, false, &expired, stop)?,
        };
        let indexed = images.as_ref().map_or(0, |i| i.indexed_bytes());
        let child = &mut process.child;
        let mut stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        thread::scope(|scope| {
            let (notify, pipe_closed) = mpsc::channel();
            let reader = scope.spawn(move || {
                // Dropping the only sender wakes the supervisor on every return.
                let _notify = notify;
                if let Some(tree) = tree {
                    return crate::tree::serve(tree, stdin, stdout, &request, images);
                }
                stdin.write_all(&request)?;
                drop(stdin);
                let mut bytes = Vec::new();
                stdout.take(MAX_WIRE + 1).read_to_end(&mut bytes)?;
                Ok::<_, std::io::Error>((bytes, None))
            });
            let status = self
                .supervise(child, pipe_closed, process.rss_limit, deadline, stop)
                .inspect_err(|_| {
                    let _ = child.kill();
                    let _ = child.wait();
                })?;
            #[cfg(target_os = "linux")]
            if let Some(group) = &process.group {
                if let Some(reason) = group
                    .check()
                    .map_err(|_| "guest cgroup accounting unavailable")?
                {
                    return Err(reason.into());
                }
            }
            // Shell exit codes travel inside successful JSON replies. Only the
            // runner's documented rejections may finish an attempt without one.
            match status.code() {
                Some(0) => {}
                Some(2 | 3) => return Err("guest rejected workspace or command".into()),
                _ => {
                    // ExitStatus includes the terminating signal on Unix. Keep
                    // commands, paths and guest output out of operator logs.
                    eprintln!(
                        "guest interrupted: {status}, elapsed_ms={}",
                        start.elapsed().as_millis()
                    );
                    // An explicit CPU limit is a completed failure, like the
                    // wall or RSS limit. Ambiguous crashes (including SIGKILL)
                    // still leave the attempt open for worker-loss recovery.
                    #[cfg(unix)]
                    if std::os::unix::process::ExitStatusExt::signal(&status) == Some(libc::SIGXCPU)
                    {
                        return Err("guest CPU limit exceeded".into());
                    }
                    return Err(GuestError::Interrupted);
                }
            }
            let (bytes, first_workspace) = reader
                .join()
                .map_err(|_| "guest output failed")?
                .map_err(|_| "guest output failed")?;
            if bytes.len() as u64 > MAX_WIRE {
                return Err("guest result too large".into());
            }
            let result: Output = serde_json::from_slice(&bytes)
                .map_err(|_| GuestError::Invalid("invalid guest response"))?;
            if measure != result.timings.is_some() {
                return Err("unexpected guest metrics".into());
            }
            #[cfg(target_os = "linux")]
            if matches!(self.config.engine, Engine::Native { .. })
                && env::var_os("REGIONAL_WORKSPACE_METRICS").is_some()
            {
                let record = json!({"supervisedMs":start.elapsed().as_millis()});
                eprintln!("workspace guest {record}");
            }
            if let Some(timings) = &result.timings {
                let mut record = json!(timings);
                record["indexedBytes"] = json!(indexed);
                record["toWorkspaceUs"] =
                    json!(first_workspace.map(|t| t.duration_since(preparation).as_micros()));
                record["prepareUs"] = json!(start.duration_since(preparation).as_micros());
                record["spawnUs"] = json!(spawn.as_micros());
                record["supervisedMs"] = json!(start.elapsed().as_millis());
                eprintln!("workspace guest {record}");
            }
            Ok(result)
        })
        .inspect(|_| {
            if let Some(ticket) = &self.ticket {
                ticket.completed(&self.config, mounted);
            }
        })
    }
}

/// Tell the caller about a problem without losing the end of the output.
fn with_note(note: &str, text: &str) -> String {
    const LIMIT: usize = 4096;
    let mut start = (note.len() + text.len()).saturating_sub(LIMIT);
    while !text.is_char_boundary(start) {
        start += 1;
    }
    format!("{note}{}", &text[start..])
}

#[cfg(target_os = "linux")]
#[derive(Default)]
struct Shared {
    lease: Option<crate::packages::Lease>,
    edits: Option<crate::packages::Edits>,
    note: Option<String>,
}

#[cfg(target_os = "linux")]
impl Shell {
    /// Find or install the packages this revision's lockfile asks for. A broken
    /// lockfile still lets the command run, since it may be there to fix it.
    fn shared_packages(
        &mut self,
        tree: &mut Tree,
        stop: &mut dyn FnMut() -> bool,
    ) -> Result<Shared> {
        use crate::packages::{Inputs, Outcome};
        let Engine::Native {
            system: System::Root(root),
            packages: Some(settings),
            installed: Some(installed),
            ..
        } = &self.config.engine
        else {
            return Ok(Shared::default());
        };
        let (profile, seconds) = (root.name, settings.install_seconds());
        let installed = installed.clone();
        let failed = |e: std::io::Error| format!("package cache unavailable: {e}");
        let mut shared = Shared {
            edits: Some(installed.edits().map_err(failed)?),
            ..Shared::default()
        };
        let Some(inputs) = Inputs::find(tree, profile).unwrap_or(None) else {
            return Ok(shared);
        };
        let start = Instant::now();
        let mut ran = false;
        let key = inputs.key(self.config.image_digest());
        let command = json!({"command":inputs.command,"files":{}}).to_string();
        let store = self.config.cache.clone().ok_or("missing workspace cache")?;
        let scope = self.key.clone();
        let outcome = installed
            .prepare(&key, &inputs, stop, &mut |project, output, stop| {
                ran = true;
                // An install returns files on disk, never workspace edits.
                let mut nothing = store
                    .open(&scope)
                    .map(Tree::empty)
                    .map_err(|e| e.to_string())?;
                let mounted = Mounted {
                    tree: &mut nothing,
                    mounts: Mounts {
                        checkout: Some(project),
                        edits: Some(output.path()),
                        install_seconds: Some(seconds),
                        ..Mounts::default()
                    },
                };
                let mut stop = || output.disk_is_low() || stop();
                match self.run(command.clone().into_bytes(), Some(mounted), &mut stop) {
                    Ok(out) if out.exit_code == 0 => Ok(()),
                    Ok(out) => Err(out.text),
                    Err(GuestError::Invalid(reason)) => Err(reason.into()),
                    Err(GuestError::Interrupted) => Err("the installer was interrupted".into()),
                }
            })
            .map_err(failed)?;
        match outcome {
            Outcome::Ready(lease) => shared.lease = Some(lease),
            Outcome::Stopped => return Err("stopped while installing packages".into()),
            Outcome::Failed(reason) => {
                let mut end = reason.len().min(1024);
                while !reason.is_char_boundary(end) {
                    end -= 1;
                }
                let reason = reason[..end].trim_end();
                shared.note = Some(format!("[packages were not installed]\n{reason}\n\n"));
            }
        }
        if env::var_os("REGIONAL_WORKSPACE_METRICS").is_some() {
            let ms = start.elapsed().as_millis();
            eprintln!("workspace packages {}", json!({"installed":ran,"ms":ms}));
        }
        Ok(shared)
    }
}

impl WorkspaceShell for Shell {
    fn supports_tree(&self) -> bool {
        self.config.cache.is_some()
    }

    fn command_limit(&self) -> Duration {
        self.config.turn_limit()
    }

    fn tree_tool(
        &mut self,
        tool: &Value,
        digest: &str,
        stop: &mut dyn FnMut() -> bool,
    ) -> Result<TreeResult> {
        let cache = self
            .config
            .cache
            .as_ref()
            .ok_or("tree workspace not configured")?;
        let tool: regional_agent::Tool =
            serde_json::from_value(tool.clone()).map_err(|_| "invalid workspace tool")?;
        let shell = matches!(tool, regional_agent::Tool::Exec { .. });
        let failed = |reason: &str| TreeResult {
            digest: digest.to_string(),
            result: if shell {
                json!({"exit_code":125,"text":reason})
            } else {
                json!({"ok":false,"error":reason})
            },
        };
        let mut tree = match cache.open(&self.key).and_then(|s| Tree::open(s, digest)) {
            Ok(tree) => tree,
            Err(_) => return Ok(failed("workspace unavailable or corrupt")),
        };
        let result = if let regional_agent::Tool::Exec { command } = tool {
            let data = serde_json::to_vec(&json!({"command":command,"files":{}}))
                .map_err(|e| e.to_string())?;
            #[cfg(target_os = "linux")]
            let slot = match &self.config.engine {
                Engine::Native {
                    checkouts: Some(checkouts),
                    ..
                } => Some((checkouts.clone(), checkouts.slot(&self.key))),
                _ => None,
            };
            // Keep the copy still until the command and its edits are done.
            #[cfg(target_os = "linux")]
            let copy = slot
                .as_ref()
                .map(|(checkouts, slot)| checkouts.prepare(slot, cache, &self.key, digest))
                .transpose()
                .map_err(|e| format!("workspace copy unavailable: {e}"))?;
            #[cfg(target_os = "linux")]
            let checkout = copy.as_ref().map(|copy| copy.path().to_owned());
            #[cfg(not(target_os = "linux"))]
            let checkout: Option<PathBuf> = None;
            #[cfg(target_os = "linux")]
            let shared = self.shared_packages(&mut tree, stop)?;
            #[cfg(target_os = "linux")]
            let (packages, edits, note) = (
                shared.lease.as_ref().map(|lease| lease.path()),
                shared.edits.as_ref().map(|edits| edits.path()),
                shared.note.as_deref(),
            );
            #[cfg(not(target_os = "linux"))]
            let (packages, edits, note) = (None, None, None::<&str>);
            let mounted = Mounted {
                tree: &mut tree,
                mounts: Mounts {
                    checkout: checkout.as_deref(),
                    packages,
                    edits,
                    install_seconds: None,
                },
            };
            #[cfg(target_os = "linux")]
            let result = self.run(data, Some(mounted), &mut || {
                let full = shared.edits.as_ref().is_some_and(|e| e.disk_is_low());
                full || stop()
            });
            #[cfg(not(target_os = "linux"))]
            let result = self.run(data, Some(mounted), stop);
            match result {
                Ok(out) if out.files.is_empty() => {
                    let text = match note {
                        Some(note) => with_note(note, &out.text),
                        None => out.text,
                    };
                    json!({"text":text,"exit_code":out.exit_code})
                }
                Err(GuestError::Interrupted) => return Err("offline runner unavailable".into()),
                _ if self.shutdown.load(Ordering::Acquire) => {
                    return Err("worker shutting down".into())
                }
                Err(GuestError::Invalid(reason)) => return Ok(failed(reason)),
                _ => return Ok(failed("tree guest failed, no changes committed")),
            }
        } else {
            let key = self.key.clone();
            let mut open = |digest: &str| cache.open(&key).and_then(|s| Tree::open(s, digest));
            match crate::tree::native(&mut tree, &tool, &mut open) {
                Ok(value) => value,
                Err("ENOENT") => return Ok(failed("missing_file")),
                Err(code) => return Ok(failed(code)),
            }
        };
        if self.shutdown.load(Ordering::Acquire) || stop() {
            return Err("tree attempt stopped".into());
        }
        let (digest, stats) = match tree.finish() {
            Ok(staged) => staged,
            Err(_) => return Ok(failed("workspace staging failed")),
        };
        if env::var_os("REGIONAL_WORKSPACE_METRICS").is_some() {
            eprintln!("workspace staging {}", json!(stats));
        }
        Ok(TreeResult { digest, result })
    }

    fn image_digest(&self) -> &str {
        self.config.image_digest()
    }

    fn execution_profile(&self) -> Option<&str> {
        Some(self.config.profile())
    }

    fn execute(
        &mut self,
        command: &str,
        files: &Value,
        expected_digest: &str,
        stop: &mut dyn FnMut() -> bool,
    ) -> Result<ShellResult> {
        let base: Files = serde_json::from_value(files.clone()).map_err(|_| "invalid workspace")?;
        let base_digest = regional_agent::workspace_digest(&base);
        if base_digest != expected_digest || self.shutdown.load(Ordering::Acquire) {
            return Err("offline input changed or worker shutting down".into());
        }
        let request = serde_json::to_vec(&json!({"command":command, "files":files}))
            .map_err(|e| e.to_string())?;
        // The disposable guest has no authority or external effects. If it fails to
        // return a complete result, all private writes are discarded.
        let result = match self.run(request, None, stop) {
            Ok(output) => output,
            Err(GuestError::Interrupted) => return Err("offline runner unavailable".into()),
            Err(_) if self.shutdown.load(Ordering::Acquire) => {
                return Err("offline worker shutting down".into())
            }
            Err(GuestError::Invalid(reason)) => {
                return Ok(ShellResult {
                    text: reason.into(),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn closing_stdout_does_not_authorize_completion_or_disable_cancellation() {
        let config = serde_json::from_value(json!({
            "tenants":["t"],"embedded_v8":"/bin/sleep"
        }))
        .unwrap();
        let shell = Shell::new(&config, "agent/t/a", Arc::new(AtomicBool::new(false)));
        let mut child = Command::new("/bin/sleep").arg("10").spawn().unwrap();
        let (notify, closed) = mpsc::channel();
        drop(notify);
        let mut checks = 0;
        let status = shell.supervise(
            &mut child,
            closed,
            None,
            Instant::now() + Duration::from_secs(2),
            &mut || {
                checks += 1;
                checks == 2
            },
        );
        let _ = child.kill();
        child.wait().unwrap();
        assert!(matches!(status, Err(GuestError::Invalid(_))));
        assert_eq!(checks, 2);
    }

    #[cfg(unix)]
    #[test]
    fn runner_crashes_leave_the_attempt_open_but_rejections_finish_it() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runner");
        let files = json!({});
        let digest = regional_agent::workspace_digest(&BTreeMap::new());
        for (script, reason) in [
            ("kill -KILL $$", None),
            ("kill -XCPU $$", Some("guest CPU limit exceeded")),
            ("exit 1", None),
            ("exit 2", Some("guest rejected workspace or command")),
            ("exit 3", Some("guest rejected workspace or command")),
        ] {
            fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
            let config =
                serde_json::from_value(json!({"tenants":["t"],"embedded_v8":path})).unwrap();
            let mut shell = Shell::new(&config, "agent/t/a", Arc::new(AtomicBool::new(false)));
            let result = shell.execute("true", &files, &digest, &mut || false);
            if let Some(reason) = reason {
                let result = result.unwrap();
                assert_eq!(result.exit_code, 125);
                assert_eq!(result.text, reason);
                assert!(result.changes.is_empty());
            } else {
                assert_eq!(result.err().as_deref(), Some("offline runner unavailable"));
            }
        }
    }

    #[test]
    fn exactly_one_guest_engine_and_no_extra_settings() {
        for config in [
            json!({"tenants":[]}),
            json!({"tenants":[],"node":"/node"}),
            json!({"tenants":[],"embedded_v8":"/bin","macos_isolation":{"rss_limit_mib":0}}),
            json!({"tenants":[],"node":"/node","package_dir":"/dir","macos_isolation":{"rss_limit_mib":128}}),
            json!({"tenants":[],"embedded_v8":"/bin","linux_isolation":{"cgroup_root":"/cg","memory_mib":0,"pids_max":32,"cpu_percent":100}}),
            json!({"tenants":[],"node":"/node","package_dir":"/dir","linux_isolation":{"cgroup_root":"/cg","memory_mib":128,"pids_max":32,"cpu_percent":100}}),
            json!({"tenants":[],"node":"/node","package_dir":"/dir","embedded_v8":"/bin"}),
            json!({"tenants":[],"embedded_v8":"/bin","network":true}),
            json!({"tenants":[],"node":"/node","package_dir":"/dir","network":true}),
            json!({"tenants":[],"node":"/node","package_dir":"/dir","wasm_baseline_only":true}),
            json!({"tenants":[],"node":"/node","package_dir":"/dir","bun_toolchain":"/tools"}),
            json!({"tenants":[],"node":"/node","package_dir":"/dir","python_toolchain":"/tools"}),
            json!({"tenants":[],"node":"/node","package_dir":"/dir","node_toolchain":"/tools"}),
            json!({"tenants":[],"node":"/node","package_dir":"/dir","eager_node_images":true}),
        ] {
            assert!(serde_json::from_value::<Config>(config).is_err());
        }
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("embedded");
        fs::write(&path, "one").unwrap();
        let config: Config =
            serde_json::from_value(json!({"tenants":["t"],"embedded_v8":path})).unwrap();
        let first = config.fingerprint().unwrap();
        let node = |dir| {
            let config: Config = serde_json::from_value(json!({
                "tenants":["t"], "embedded_v8":path, "node_toolchain":dir
            }))
            .unwrap();
            config.fingerprint().unwrap()
        };
        for extra in [
            json!({"bun_toolchain":"/tools"}),
            json!({"node_toolchain":"/tools"}),
            json!({"execution_profile":{"name":"bun","directory":"/tools"}}),
        ] {
            let mut value = json!({"tenants":["t"],"embedded_v8":path,"python_toolchain":"/tools"});
            value
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            assert!(serde_json::from_value::<Config>(value).is_err());
        }
        let invalid: Config = serde_json::from_value(json!({
            "tenants":["t"],"embedded_v8":path,"python_toolchain":"/tools","eager_node_images": true
        }))
        .unwrap();
        assert_eq!(
            invalid.validate_toolchain().unwrap_err(),
            "eager_node_images requires node_toolchain"
        );
        let python: Config = serde_json::from_value(json!({
            "tenants":["t"],"embedded_v8":path,"python_toolchain":temp.path()
        }))
        .unwrap();
        assert!(python.validate_toolchain().is_err());
        fs::write(temp.path().join("python.img"), "image").unwrap();
        fs::write(temp.path().join("debian.erofs"), "disk").unwrap();
        python.validate_toolchain().unwrap();
        let bun: Config = serde_json::from_value(json!({
            "tenants":["t"],"embedded_v8":path,"bun_toolchain":temp.path()
        }))
        .unwrap();
        assert!(bun.validate_toolchain().is_err());
        fs::write(temp.path().join("bun"), "binary").unwrap();
        bun.validate_toolchain().unwrap();
        assert_ne!(bun.fingerprint().unwrap(), python.fingerprint().unwrap());
        assert_ne!(bun.fingerprint().unwrap(), node("/tools"));
        assert_ne!(python.fingerprint().unwrap(), node("/tools"));
        assert_ne!(first, python.fingerprint().unwrap());
        assert_ne!(first, node("/tools"));
        assert_eq!(node("/tools"), node("/relocated"));
        let eager: Config = serde_json::from_value(json!({
            "tenants":["t"], "embedded_v8":path, "node_toolchain":"/tools", "eager_node_images":true
        }))
        .unwrap();
        assert_ne!(node("/tools"), eager.fingerprint().unwrap());
        let baseline: Config = serde_json::from_value(json!({
            "tenants":["t"],"embedded_v8":path,"wasm_baseline_only":true
        }))
        .unwrap();
        assert_ne!(first, baseline.fingerprint().unwrap());
        let isolated = |limit| {
            let cfg: Config = serde_json::from_value(json!({
                "tenants":["t"],"embedded_v8":path,"macos_isolation":{"rss_limit_mib":limit}
            }))
            .unwrap();
            cfg.fingerprint().unwrap()
        };
        assert_ne!(first, isolated(128));
        assert_ne!(isolated(128), isolated(160));
        fs::write(&path, "two").unwrap();
        assert_ne!(first, config.fingerprint().unwrap());
    }

    #[test]
    fn trusted_profiles_preserve_old_identities_and_bind_browser_pins() {
        let temp = tempfile::tempdir().unwrap();
        let runner = temp.path().join("runner");
        fs::write(&runner, "runner").unwrap();
        let parse = |profile: Value| {
            serde_json::from_value::<Config>(json!({
                "tenants":["t"], "embedded_v8":runner, "execution_profile":profile
            }))
        };
        for name in ["node", "python", "bun"] {
            let legacy: Config = serde_json::from_value(json!({
                "tenants":["t"], "embedded_v8":runner, (format!("{name}_toolchain")):"/tools"
            }))
            .unwrap();
            let profile = parse(json!({"name":name, "directory":"/other"})).unwrap();
            assert_eq!(profile.profile(), name);
            assert_eq!(
                legacy.fingerprint().unwrap(),
                profile.fingerprint().unwrap()
            );
        }
        let mut browser = json!({"name":"chromium","directory":temp.path()});
        assert!(parse(Value::Null).is_err());
        assert!(parse(browser.clone()).is_err());
        browser["runtime"] = json!({"size":2097152,"sha256":"ab".repeat(32)});
        let selected = parse(browser.clone()).unwrap();
        assert_eq!(selected.profile(), "chromium");
        assert!(selected
            .validate_toolchain()
            .unwrap_err()
            .contains("unsupported"));
        browser["runtime"]["sha256"] = json!("cd".repeat(32));
        assert_ne!(
            selected.fingerprint().unwrap(),
            parse(browser.clone()).unwrap().fingerprint().unwrap()
        );
        browser["name"] = json!("bun");
        assert!(parse(browser).is_err());
        assert!(parse(json!({"name":"unknown","directory":"/tools"})).is_err());
        assert!(parse(json!({"name":"bun","directory":"/tools","network":true})).is_err());
    }

    #[test]
    fn linux_policy_requires_cgroup_v2_and_pins_limits() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("embedded");
        fs::write(&path, "one").unwrap();
        let settings = json!({
            "tenants":["t"], "embedded_v8":path,
            "linux_isolation":{"cgroup_root":temp.path(),"memory_mib":128,"pids_max":32,"cpu_percent":100}
        });
        #[cfg(not(target_os = "linux"))]
        assert!(serde_json::from_value::<Config>(settings).is_err());
        #[cfg(target_os = "linux")]
        {
            let config: Config = serde_json::from_value(settings.clone()).unwrap();
            let Engine::Embedded {
                linux_isolation: Some(policy),
                ..
            } = &config.engine
            else {
                panic!("policy was ignored")
            };
            assert!(crate::linux::validate(policy).is_err());
            let pin = config.fingerprint().unwrap();
            let fingerprint = |field: &str, value: Value| {
                let mut changed = settings.clone();
                changed["linux_isolation"][field] = value;
                serde_json::from_value::<Config>(changed)
                    .unwrap()
                    .fingerprint()
                    .unwrap()
            };
            assert_eq!(pin, fingerprint("cgroup_root", json!("/other")));
            for key in ["memory_mib", "pids_max", "cpu_percent"] {
                assert_ne!(pin, fingerprint(key, json!(64)));
            }
        }
    }

    #[test]
    fn deployment_identity_tracks_inputs_and_ignores_install_location() {
        let make = |path: &std::path::Path| {
            let package = path.canonicalize().unwrap();
            fs::create_dir_all(package.join("src")).unwrap();
            fs::create_dir_all(package.join("node_modules/unkernel/dist/_chunks")).unwrap();
            for name in [
                "node",
                "package.json",
                "src/main.mjs",
                "node_modules/unkernel/package.json",
                "node_modules/unkernel/dist/unkernel.wasm",
                "node_modules/unkernel/dist/_chunks/core.mjs",
            ] {
                fs::write(package.join(name), name).unwrap();
            }
            Config {
                engine: Engine::Node {
                    node: package.join("node"),
                    package_dir: package,
                },
                tenants: HashSet::new(),
                disable_jit: false,
                image_digest: String::new(),
                cache: None,
                images: Default::default(),
            }
        };
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let pin = make(a.path()).fingerprint().unwrap();
        let mut other = make(b.path());
        other.tenants.insert("tenant".into());
        assert_eq!(pin, other.fingerprint().unwrap());
        other.disable_jit = true;
        assert_ne!(pin, other.fingerprint().unwrap());
        other.disable_jit = false;
        for name in [
            "node",
            "src/main.mjs",
            "node_modules/unkernel/dist/_chunks/core.mjs",
            "node_modules/unkernel/dist/unkernel.wasm",
        ] {
            let path = b.path().join(name);
            fs::write(&path, "changed").unwrap();
            assert_ne!(pin, other.fingerprint().unwrap());
            fs::write(path, name).unwrap();
        }
    }
}
