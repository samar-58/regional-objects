// Both deployable binaries use the same backend configuration.
#[path = "../../server/src/backend.rs"]
mod backend;
#[cfg(target_os = "linux")]
mod checkout;
mod discovery;
mod effects;
#[cfg(feature = "github")]
mod github;
mod guest;
mod heartbeat;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
mod packages;
mod routing;
mod runtime;
mod schedule;
#[cfg(any(test, feature = "scripted-model"))]
mod scripted_model;
#[cfg(test)]
mod tests;
mod toolchain_image;
mod tree;

use agent_driver::{Driver, Receipt, Result, Runtime as DriverRuntime};
use effects::Mode;
use runtime::{RuntimeConfig, WorkerRuntime};
use serde_json::Value;
use std::{
    env,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn event_id() -> Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|e| e.to_string())?;
    Ok(format!("{:032x}", u128::from_be_bytes(bytes)))
}

#[derive(Clone)]
struct Object {
    runtime: Arc<dyn WorkerRuntime>,
    key: String,
}
impl Object {
    #[cfg(test)]
    fn open(db: &std::path::Path, key: &str) -> Result<Self> {
        Ok(Self {
            runtime: Arc::new(runtime::Local(
                regional_runtime::Runtime::open(db).map_err(|e| e.to_string())?,
            )),
            key: key.into(),
        })
    }
}
impl DriverRuntime for Object {
    fn inspect(&mut self) -> Result<Value> {
        self.runtime
            .inspect(&self.key)?
            .ok_or_else(|| "agent is unpublished".into())
    }
    fn send(&mut self, id: &str, mut cmd: Value) -> Result<Receipt> {
        // No private guest writes are visible yet. A patch that cannot fit in a
        // single turn must report failure without applying a prefix of the edits.
        if cmd["op"] == "workspace_result"
            && serde_json::to_vec(&cmd).map_err(|e| e.to_string())?.len()
                > self.runtime.max_command_bytes()
        {
            cmd["changes"] = serde_json::json!({});
            cmd["exit_code"] = 125.into();
            cmd["text"] =
                "Workspace changes exceed the atomic result limit. No files were committed.".into();
        }
        let (fresh, result) = self.runtime.send_fresh(&self.key, id, cmd)?;
        Ok(if fresh {
            Receipt::Fresh(result.get("reply").ok_or("missing applied reply")?.clone())
        } else {
            Receipt::Replayed
        })
    }
}
#[derive(Default)]
struct NativeTools<'a> {
    guest: Option<&'a guest::Config>,
    preboot: Option<guest::preboot::Ticket>,
    #[cfg(feature = "github")]
    github: Option<&'a Arc<regional_github::Github>>,
    assigned: bool,
}
/// Whether the turn advanced the queue. Discovery defers idle keys until reconciliation.
fn turn(
    runtime: &Arc<dyn WorkerRuntime>,
    key: &str,
    mode: &Mode,
    tools: NativeTools,
    shutdown: Arc<AtomicBool>,
) -> Result<bool> {
    let tenant = key.split('/').nth(1).ok_or("invalid object key")?;
    let mut object = Object {
        runtime: runtime.clone(),
        key: key.into(),
    };
    let guest = tools.guest.filter(|cfg| cfg.tenants.contains(tenant));
    let state = object.inspect()?;
    if shutdown.load(Ordering::Acquire) {
        return Ok(false);
    }
    // Select the model capability by tenant before any claim.
    let capability = mode.capability(tenant);
    let (max_requests, sandbox_budget) = capability
        .as_ref()
        .map_or((0, None), |c| (c.max_requests, c.max_sandbox_calls));
    #[cfg(feature = "github")]
    let github_enabled = tools.github.is_some();
    #[cfg(not(feature = "github"))]
    let github_enabled = false;
    let mut model = mode.model(tenant, guest.is_some(), github_enabled)?;
    model.shutdown = shutdown.clone();
    let mut driver = Driver::new(object.clone(), model, max_requests, Duration::from_secs(90));
    #[cfg(feature = "github")]
    if let Some(client) = tools.github {
        driver = driver.with_github(github::Bound {
            object,
            client: client.clone(),
        });
    }
    if let Some(limit) = sandbox_budget {
        driver = driver.with_sandbox_budget(limit);
    }
    if let Some(config) = guest {
        driver = driver.with_workspace_shell(
            guest::Shell::new(config, key, shutdown.clone()).with_preboot(tools.preboot),
        );
    }
    // Count the first file operation against the budget. Every subsequent
    // operation still inspects committed state and makes its own fenced claim.
    let started = Instant::now();
    let first = driver.step()?;
    if first == agent_driver::Step::Tool {
        if let Some(run) = state["runs"]
            .as_array()
            .and_then(|runs| runs.iter().find(|r| r["status"] == "active"))
            .and_then(|r| r["run_id"].as_str())
        {
            for _ in 1..4 {
                if shutdown.load(Ordering::Acquire)
                    || started.elapsed() >= Duration::from_millis(50)
                    || driver.step_host_tool(run)? != agent_driver::Step::Tool
                {
                    break;
                }
            }
        }
    }
    if let agent_driver::Step::Blocked { call_id, reason } = first {
        let reason = if capability.is_none() && reason == "model request budget exhausted" {
            "tenant has no model capability"
        } else {
            reason
        };
        let Some(call) = state["calls"].as_array().and_then(|calls| {
            calls
                .iter()
                .find(|c| c["call_id"] == call_id && c["status"] == "pending")
        }) else {
            return Ok(false);
        };
        // A revoked guest has no shell attached to the driver. Check the
        // deployment itself before allowing even an assigned pool to deny a retry.
        let pin = &call["offline"];
        let tree = state["workspace"].is_object();
        let storage_ready = !tree || tools.guest.is_some_and(|cfg| cfg.artifacts().is_ok());
        if pin.is_object()
            && (!storage_ready
                || !tools
                    .guest
                    .is_some_and(|cfg| pin["image_digest"] == cfg.image_digest()))
        {
            return Ok(false);
        }
        // A missing local grant is only authoritative in the selected pool.
        // Workers with a grant still enforce the corresponding run budget.
        let granted = match call["kind"].as_str() {
            Some("model") => capability.is_some(),
            Some("github") => github_enabled,
            Some("sandbox") => guest.is_some() && storage_ready,
            _ => false,
        };
        if tools.assigned || granted {
            let previous = pin["attempt"].as_u64().unwrap_or(0);
            let cmd = serde_json::json!({"op":"cancel_pending","call_id":call_id,
                "previous_attempt":previous});
            if matches!(driver.runtime.send(&event_id()?, cmd)?, Receipt::Fresh(v) if v["accepted"] == true)
            {
                eprintln!("{key} cancelled at {call_id}: {reason}");
                return Ok(true);
            }
        }
        return Ok(false);
    }
    Ok(first != agent_driver::Step::Idle)
}
fn run() -> Result<()> {
    // Refuse old deployments before reading any retired config or opening the queue.
    if env::var_os("REGIONAL_DAYTONA_CONFIG").is_some() {
        return Err("remote command execution has been retired. Remove REGIONAL_DAYTONA_CONFIG and configure an offline guest with REGIONAL_GUEST_CONFIG".into());
    }
    let runtime_config = RuntimeConfig::from_env()?;
    let db = PathBuf::from(env::var_os("REGIONAL_DB").unwrap_or_else(|| "authority.sqlite".into()));
    let args: Vec<_> = env::args().skip(1).collect();
    if let [op, tenant, source] = args.as_slice() {
        #[cfg(feature = "s3")]
        if op == "migrate-workspace-artifacts" {
            let cfg = guest::Config::load()?.ok_or("missing guest configuration")?;
            if !cfg.tenants.contains(tenant) {
                return Err("migration requires a guest grant for this tenant".into());
            }
            let stats = cfg
                .artifacts()?
                .migrate_sqlite(std::path::Path::new(source), tenant)?;
            println!("{}", serde_json::json!({"tenant":tenant,"artifacts":stats}));
            return Ok(());
        }
        if op == "import-layer" {
            let cfg = guest::Config::load()?.ok_or("missing guest configuration")?;
            return tree::import_layer(&cfg, tenant, std::path::Path::new(source));
        }
    }
    if let [op, key, rest @ ..] = args.as_slice() {
        if op == "import-workspace" {
            let cfg = guest::Config::load()?.ok_or("missing guest configuration")?;
            let mut object = Object {
                runtime: runtime_config.open(&db)?,
                key: key.clone(),
            };
            return tree::import(&mut object, &cfg, rest);
        }
    }
    #[cfg(feature = "github")]
    if let [op, key, call] = args.as_slice() {
        if op != "recover-github-pr" {
            return Err("unknown subcommand".into());
        }
        let clients = github::load()?;
        let client = clients.get(key).ok_or("no GitHub grant for this object")?;
        let mut object = Object {
            runtime: runtime_config.open(&db)?,
            key: key.clone(),
        };
        println!("{}", github::recover_pr(&mut object, call, client)?);
        return Ok(());
    }
    if let [op, key, call, actor, reason] = args.as_slice() {
        if op != "mark-unknown" {
            return Err("unknown subcommand".into());
        }
        let mut object = Object {
            runtime: runtime_config.open(&db)?,
            key: key.clone(),
        };
        let id = event_id()?;
        match object.send(&id, serde_json::json!({"op":"operator_mark_unknown","call_id":call,"actor":actor,"reason":reason}))? {
            Receipt::Fresh(v) => println!("{v}"),
            Receipt::Replayed => return Err("event replayed".into()),
        }
        return Ok(());
    }
    #[cfg(not(feature = "github"))]
    if args.first().is_some_and(|op| op == "recover-github-pr") {
        return Err("recover-github-pr requires the github feature".into());
    }
    if !args.is_empty() {
        return Err(
            "usage: regional-worker [migrate-workspace-artifacts TENANT SQLITE | import-layer TENANT DIR | import-workspace agent/TENANT/NAME [DIR [--layer NAME DIGEST]...] | mark-unknown agent/TENANT/NAME CALL_ID ACTOR REASON]".into(),
        );
    }
    let stop = Arc::new(AtomicBool::new(false));
    for signal in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
        signal_hook::flag::register(signal, stop.clone()).map_err(|e| e.to_string())?;
    }
    let parallel: usize = env::var("REGIONAL_WORKERS")
        .unwrap_or_else(|_| "4".into())
        .parse()
        .map_err(|_| "invalid REGIONAL_WORKERS")?;
    if !(1..=64).contains(&parallel) {
        return Err("REGIONAL_WORKERS must be 1..64".into());
    }
    let pause = env::var_os("REGIONAL_PAUSE_FILE").map(PathBuf::from);
    let mode = Mode::load()?;
    let dispatch = routing::Dispatch::load()?;
    let mut scheduler = schedule::Schedule::load(&dispatch, parallel)?;
    #[cfg(feature = "github")]
    let github = github::load()?;
    #[cfg(not(feature = "github"))]
    if env::var_os("REGIONAL_GITHUB_CONFIG").is_some() {
        return Err("REGIONAL_GITHUB_CONFIG requires the github feature".into());
    }
    let runtime = runtime_config.open(&db)?;
    let mut reporter =
        heartbeat::Reporter::start(runtime.heartbeat_target()?, &dispatch, parallel)?;
    thread::scope(|scope| -> Result<()> {
        let mut active = discovery::Active::new();
        let mut preboot = guest::preboot::Pool::default();
        let mut discovery = discovery::Discovery::new();
        discovery.watch(runtime.as_ref(), &db, &stop);
        while !stop.load(Ordering::Acquire) {
            let periodic = discovery.begin(&mut active);
            let paused = pause
                .as_ref()
                .is_some_and(|p| p.try_exists().unwrap_or(true));
            let sample = reporter.due();
            if paused {
                reporter.observe(
                    true,
                    active.values().map(|(key, _)| key),
                    None,
                    scheduler.available_mib(&active),
                );
            } else if active.len() < parallel || sample {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|e| e.to_string())?
                    .as_secs() as i64;
                let ready = if active.len() == parallel || !periodic {
                    runtime.observe_queue(now)
                } else {
                    runtime.ready_agents(now)
                };
                match ready {
                    Ok(mut keys) => {
                        keys.retain(|key| dispatch.select(key).is_some());
                        let queue = reporter.queue(&keys);
                        // A telemetry-only read must not alter scheduling order.
                        let batch = if active.len() < parallel {
                            keys.retain(|key| discovery.eligible(key));
                            scheduler.dispatch(keys, parallel, &active)
                        } else {
                            Vec::new()
                        };
                        for key in batch {
                            if stop.load(Ordering::Acquire) {
                                break;
                            }
                            let tenant = key.split('/').nth(1).unwrap().to_owned();
                            let (runtime, mode) = (&runtime, &mode);
                            // Placement is immutable. Unmatched objects never enter this batch.
                            let Some(mut tools) = dispatch.select(&key) else {
                                continue;
                            };
                            tools.preboot =
                                preboot.admit(tools.guest.filter(|c| c.tenants.contains(&tenant)));
                            #[cfg(feature = "github")]
                            let tools = NativeTools {
                                github: github.get(&key),
                                ..tools
                            };
                            let shutdown = stop.clone();
                            let finish = discovery.track(&mut active, key.clone());
                            scope.spawn(move || {
                                let progress = turn(runtime, &key, mode, tools, shutdown)
                                    .unwrap_or_else(|e| {
                                        eprintln!("worker turn {key}: {e}");
                                        false
                                    });
                                finish(progress);
                            });
                        }
                        if reporter.due() {
                            reporter.observe(
                                false,
                                active.values().map(|(key, _)| key),
                                queue,
                                scheduler.available_mib(&active),
                            );
                        }
                    }
                    Err(e) => eprintln!("worker discovery: {e}"),
                }
            }
            if active.is_empty() && !stop.load(Ordering::Acquire) {
                preboot.idle(paused);
            }
            discovery.wait();
        }
        Ok(())
    })?;
    Ok(())
}
fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1)
    }
}
