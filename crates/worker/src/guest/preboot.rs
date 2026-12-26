//! One speculative BusyBox child per worker. Only the scheduler can start one,
//! while all slots are free. The next admission takes it or synchronously reaps
//! it before starting any other work. No worker slot or RAM budget is added.
use super::{resident_bytes, Config, Launch};
use std::{
    env,
    io::Read,
    sync::{mpsc, Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

const READY: &[u8] = b"{\"ready\":true}\n";
const BOOT_LIMIT: Duration = Duration::from_secs(5);
// Checkout arrives on the channel and wakes the monitor immediately. The
// longer interval only applies while a ready child is idle, where checking
// liveness and the memory limit every 20 ms adds wakeups without improving
// request latency.
const IDLE_POLL: Duration = Duration::from_millis(100);
const BOOT_POLL: Duration = Duration::from_millis(1);

fn metric(event: &str) {
    if env::var_os("REGIONAL_WORKSPACE_METRICS").is_some() {
        eprintln!("workspace preboot {event}");
    }
}

// Only immutable deployment settings and mount mode can cross turns.
// In particular, never retain the shell, a claim or a workspace handle.
struct Demand {
    config: Config,
    tree: bool,
    until: Instant,
}

#[derive(Default)]
pub struct Pool {
    recent: Arc<Mutex<Option<Demand>>>,
    spare: Option<Spare>,
}

// Moves into exactly one turn. Unused tickets reap their child on drop.
pub struct Ticket {
    recent: Arc<Mutex<Option<Demand>>>,
    spare: Option<Spare>,
}

impl Pool {
    pub fn admit(&mut self, config: Option<&Config>) -> Option<Ticket> {
        let spare = self.spare.take();
        let cfg = config?;
        cfg.preboot_idle()?;
        Some(Ticket {
            recent: self.recent.clone(),
            spare: spare.filter(|s| Arc::ptr_eq(&s.deployment, &cfg.images)),
        })
    }

    pub fn idle(&mut self, paused: bool) {
        let demand = self.recent.lock().unwrap().take();
        if paused {
            self.spare = None;
        } else if let Some(demand) = demand.filter(|d| Instant::now() < d.until) {
            self.spare = None;
            self.spare = Spare::start(demand);
        }
    }
}

impl Ticket {
    pub(super) fn completed(&self, cfg: &Config, tree: bool) {
        if let Some(ttl) = cfg.preboot_idle() {
            *self.recent.lock().unwrap() = Some(Demand {
                config: cfg.clone(),
                tree,
                until: Instant::now() + ttl,
            });
        }
    }

    pub(super) fn take(&mut self, tree: bool) -> Option<Launch> {
        let child = self
            .spare
            .take()
            .filter(|s| s.tree == tree)
            .and_then(Spare::take);
        metric(if child.is_some() { "hit" } else { "miss" });
        child
    }
}

struct Spare {
    // Each config has a private image cache, shared only by clones. The
    // fingerprint alone omits host paths such as the cgroup root.
    deployment: Arc<crate::toolchain_image::Cache>,
    #[cfg(all(test, unix))]
    pid: u32,
    tree: bool,
    checkout: mpsc::Sender<bool>,
    monitor: Option<thread::JoinHandle<Option<Launch>>>,
}

impl Spare {
    fn start(demand: Demand) -> Option<Self> {
        let Demand {
            config,
            tree,
            until,
        } = demand;
        // Spawn on the long-lived scheduler thread. Linux parent-death signals
        // follow the thread that called fork, even after a handoff.
        let launch = config
            .launch(
                tree,
                Default::default(),
                true,
                &|| Instant::now() >= until,
                &mut || false,
            )
            .ok()?;
        #[cfg(all(test, unix))]
        let pid = launch.process.child.id();
        let (checkout, rx) = mpsc::channel();
        let monitor = thread::Builder::new()
            .name("guest-preboot".into())
            .spawn(move || {
                metric("started");
                let result = monitor(launch, until, rx);
                if result.is_none() {
                    metric("discarded");
                }
                result
            })
            .ok()?;
        Some(Self {
            deployment: config.images,
            #[cfg(all(test, unix))]
            pid,
            tree,
            checkout,
            monitor: Some(monitor),
        })
    }

    fn take(mut self) -> Option<Launch> {
        self.checkout.send(true).ok()?;
        self.monitor.take()?.join().ok()?
    }
}

impl Drop for Spare {
    fn drop(&mut self) {
        if let Some(handle) = self.monitor.take() {
            // Reap synchronously before another admission can use the slot.
            let _ = self.checkout.send(false);
            drop(handle.join());
        }
    }
}

// Never block on a partial greeting. This thread owns the only read end.
// Once ready, any further output before the claim is a protocol violation.
#[cfg(unix)]
fn pending(launch: &Launch) -> Option<usize> {
    use std::os::fd::AsRawFd;
    let fd = launch.process.child.stdout.as_ref()?.as_raw_fd();
    let mut bytes: libc::c_int = 0;
    // SAFETY: stdout owns fd throughout this call, and FIONREAD writes one int.
    if unsafe { libc::ioctl(fd, libc::FIONREAD, &mut bytes) } != 0 {
        return None;
    }
    bytes.try_into().ok()
}

#[cfg(not(unix))]
fn pending(_: &Launch) -> Option<usize> {
    None
}

fn monitor(mut launch: Launch, until: Instant, rx: mpsc::Receiver<bool>) -> Option<Launch> {
    let mut ready = false;
    let mut checkout = false;
    let mut deadline = until.min(launch.start + BOOT_LIMIT);
    loop {
        if Instant::now() >= deadline || launch.process.child.try_wait().ok()?.is_some() {
            return None;
        }
        if let Some(limit) = launch.process.rss_limit {
            if resident_bytes(launch.process.child.id())? > limit {
                return None;
            }
        }
        let bytes = pending(&launch)?;
        if ready && bytes != 0 || bytes > READY.len() {
            return None;
        }
        if !ready && bytes == READY.len() {
            let mut greeting = [0; READY.len()];
            launch
                .process
                .child
                .stdout
                .as_mut()?
                .read_exact(&mut greeting)
                .ok()?;
            if greeting != READY {
                return None;
            }
            ready = true;
            deadline = until;
            metric("ready");
        }
        if checkout {
            return ready.then_some(launch);
        }
        // Poll tightly while waiting for the child's ready greeting so a fast
        // boot isn't penalized. Once ready, checkout wakes immediately through
        // the channel. The slower idle poll bounds liveness, RSS and TTL
        // detection without burning a wakeup every 20 ms.
        let poll = if ready { IDLE_POLL } else { BOOT_POLL };
        let wait = poll.min(deadline.saturating_duration_since(Instant::now()));
        match rx.recv_timeout(wait) {
            Ok(true) => checkout = true,
            Ok(false) => return None,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => return None,
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::guest::Shell;
    use agent_driver::WorkspaceShell;
    use serde_json::json;
    use std::{fs, os::unix::fs::PermissionsExt, path::Path};

    fn fixture(dir: &Path, greeting: &str) -> Config {
        let runner = dir.join("runner");
        let script = format!(
            r#"#!/bin/sh
if [ "$1" = --wasm-baseline-only ] && [ "$2" = --preboot ]; then
  {greeting}
  echo "$$" > '{}/pid'
  mode=warm
else
  mode=cold
fi
while IFS= read -r line; do :; done
echo '{{"text":"'"$mode"'","exit_code":0,"files":{{}}}}'
"#,
            dir.display()
        );
        fs::write(&runner, script).unwrap();
        fs::set_permissions(&runner, fs::Permissions::from_mode(0o700)).unwrap();
        serde_json::from_value(json!({
            "tenants": ["a", "b"], "embedded_v8": runner, "preboot_idle_ms": 10000
        }))
        .unwrap()
    }

    fn boot(pool: &mut Pool, cfg: &Config) -> i32 {
        pool.admit(Some(cfg)).unwrap().completed(cfg, false);
        pool.idle(false);
        pool.spare.as_ref().unwrap().pid as i32
    }

    fn reaped(pid: i32) {
        // SAFETY: signal zero only checks existence, including zombie processes.
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
    }

    fn execute(pool: &mut Pool, cfg: &Config, cancel: bool) -> String {
        let mut shell =
            Shell::new(cfg, "agent/b/demo", Default::default()).with_preboot(pool.admit(Some(cfg)));
        shell
            .execute(
                "true",
                &json!({}),
                &regional_agent::workspace_digest(&Default::default()),
                &mut || cancel,
            )
            .unwrap()
            .text
    }

    const GOOD: &str = r#"echo '{"ready":true}'"#;

    #[test]
    fn one_demand_yields_at_most_one_child_and_cancel_reaps_it() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = fixture(dir.path(), GOOD);
        let mut pool = Pool::default();
        pool.idle(false);
        assert!(pool.spare.is_none());
        assert_eq!(execute(&mut pool, &cfg, false), "cold");
        pool.idle(false);
        let pid = dir.path().join("pid");
        let start = Instant::now();
        while !pid.exists() {
            assert!(start.elapsed() < Duration::from_secs(5));
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(execute(&mut pool, &cfg, false), "warm");
        assert_eq!(execute(&mut pool, &cfg, false), "cold");
        fs::remove_file(&pid).unwrap();
        let child = boot(&mut pool, &cfg);
        let start = Instant::now();
        while !pid.exists() {
            assert!(start.elapsed() < Duration::from_secs(5));
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(execute(&mut pool, &cfg, true), "guest stopped or timed out");
        reaped(child);
    }

    #[test]
    fn unready_wrong_mode_pause_and_wrong_deployment_release_the_slot() {
        let dir = tempfile::tempdir().unwrap();
        let mut pool = Pool::default();
        for line in [
            "printf '{'",
            "echo 'not-a-valid-reply'",
            "echo '{\"ready\":null}'",
            "echo '{\"ready\":true}'; echo extra",
        ] {
            let cfg = fixture(dir.path(), line);
            let marker = dir.path().join("pid");
            let _ = fs::remove_file(&marker);
            let pid = boot(&mut pool, &cfg);
            let start = Instant::now();
            while !marker.exists()
                && !pool
                    .spare
                    .as_ref()
                    .unwrap()
                    .monitor
                    .as_ref()
                    .unwrap()
                    .is_finished()
            {
                assert!(start.elapsed() < Duration::from_secs(5));
                thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(execute(&mut pool, &cfg, false), "cold");
            reaped(pid);
        }
        let cfg = fixture(dir.path(), GOOD);
        let other_dir = tempfile::tempdir().unwrap();
        let other = fixture(other_dir.path(), GOOD);
        let pid = boot(&mut pool, &cfg);
        assert!(pool.admit(Some(&cfg)).unwrap().take(true).is_none());
        reaped(pid);
        let pid = boot(&mut pool, &cfg);
        assert_eq!(execute(&mut pool, &other, false), "cold");
        reaped(pid);
        let pid = boot(&mut pool, &cfg);
        pool.idle(true);
        reaped(pid);
        let pid = boot(&mut pool, &cfg);
        drop(pool);
        reaped(pid);
    }

    #[test]
    fn ttl_reaps_idle_child_without_discovery_or_new_demand() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = fixture(dir.path(), GOOD);
        let mut pool = Pool::default();
        let mut short = cfg.clone();
        if let super::super::Engine::Embedded {
            preboot_idle_ms, ..
        } = &mut short.engine
        {
            *preboot_idle_ms = std::num::NonZeroU32::new(500);
        }
        let pid = boot(&mut pool, &short);
        let start = Instant::now();
        while !pool
            .spare
            .as_ref()
            .unwrap()
            .monitor
            .as_ref()
            .unwrap()
            .is_finished()
        {
            assert!(start.elapsed() < Duration::from_secs(3));
            thread::sleep(Duration::from_millis(10));
        }
        reaped(pid);
        pool.idle(false);
        assert_eq!(execute(&mut pool, &short, false), "cold");
    }

    #[test]
    fn limit_preboot_to_busybox_and_pin_effective_compiler_and_protocol() {
        let dir = tempfile::tempdir().unwrap();
        let warm = fixture(dir.path(), GOOD);
        let runner = dir.path().join("runner");
        let parse = |changes: serde_json::Value| {
            let mut v = json!({"tenants":["a"],"embedded_v8":runner});
            v.as_object_mut()
                .unwrap()
                .extend(changes.as_object().unwrap().clone());
            serde_json::from_value::<Config>(v)
        };
        assert!(parse(json!({"preboot_idle_ms":0})).is_err());
        assert!(parse(json!({"wasm_baseline_only":null})).is_err());
        assert!(parse(json!({"preboot_idle_ms":10001}))
            .unwrap()
            .validate_toolchain()
            .is_err());
        let bun = parse(json!({"preboot_idle_ms":1,"bun_toolchain":"/fixture"})).unwrap();
        assert!(bun.validate_toolchain().unwrap_err().contains("BusyBox"));
        assert!(serde_json::from_value::<Config>(json!({
            "tenants":[],"node":"/n","package_dir":"/p","preboot_idle_ms":500
        }))
        .is_err());
        let cold = parse(json!({"wasm_baseline_only":true})).unwrap();
        let explicit = parse(json!({"wasm_baseline_only":true,"preboot_idle_ms":1000})).unwrap();
        let tiered = parse(json!({"wasm_baseline_only":false,"preboot_idle_ms":1000})).unwrap();
        assert!(warm.baseline_only());
        assert!(!tiered.baseline_only());
        assert_eq!(warm.fingerprint().unwrap(), explicit.fingerprint().unwrap());
        assert_ne!(warm.fingerprint().unwrap(), cold.fingerprint().unwrap());
        assert_ne!(warm.fingerprint().unwrap(), tiered.fingerprint().unwrap());
    }
}
