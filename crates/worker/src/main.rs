// Both deployable binaries use the same backend configuration.
#[path = "../../server/src/backend.rs"]
mod backend;
mod effects;
mod github;
mod guest;
#[cfg(target_os = "linux")]
mod linux;
mod routing;
mod runtime;
mod schedule;
#[cfg(test)]
mod tests;
mod toolchain_image;
mod tree;

use agent_driver::{Driver, Receipt, Result, Runtime as DriverRuntime};
use effects::{Mode, Remote};
use regional_sandbox::{Daytona, Deployment};
use runtime::{RuntimeConfig, WorkerRuntime};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    env, fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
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
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Capability {
    api: String,
    toolbox: String,
    snapshot: String,
    target: String,
    token_env: String,
}
fn service() -> Result<Arc<Daytona>> {
    let mut deployments = HashMap::new();
    if let Some(path) = env::var_os("REGIONAL_DAYTONA_CONFIG") {
        let config: HashMap<String, Capability> =
            serde_json::from_reader(fs::File::open(path).map_err(|e| e.to_string())?)
                .map_err(|e| e.to_string())?;
        for (tenant, c) in config {
            deployments.insert(
                tenant,
                Deployment {
                    api: c.api,
                    toolbox: c.toolbox,
                    snapshot: c.snapshot,
                    target: c.target,
                    token: effects::setting(&c.token_env)?,
                },
            );
        }
    }
    Daytona::new(deployments)
        .map(Arc::new)
        .map_err(|e| format!("{e:?}"))
}
type Timers = Mutex<HashMap<(String, String), Instant>>;
#[derive(Default)]
struct CleanupRetries {
    retry: Timers,
    observed_since: Timers,
}
impl CleanupRetries {
    fn observation_expired(&self, key: &str, id: &str) -> bool {
        // Five-minute provider TTL plus one minute for allocation visibility.
        self.observed_since
            .lock()
            .unwrap()
            .entry((key.into(), id.into()))
            .or_insert_with(Instant::now)
            .elapsed()
            >= Duration::from_secs(360)
    }

    fn admit(&self, key: &str, id: &str) -> bool {
        let mut retries = self.retry.lock().unwrap();
        let now = Instant::now();
        retries.retain(|_, after| *after > now);
        let slot = (key.to_owned(), id.to_owned());
        if retries.contains_key(&slot) {
            return false;
        }
        retries.insert(slot, now + Duration::from_secs(30));
        true
    }
}
#[derive(Default, Clone, Copy)]
struct NativeTools<'a> {
    guest: Option<&'a guest::Config>,
    github: Option<&'a Arc<regional_github::Github>>,
    assigned: bool,
}
fn turn(
    runtime: &Arc<dyn WorkerRuntime>,
    key: &str,
    mode: &Mode,
    service: Arc<Daytona>,
    retries: &CleanupRetries,
    tools: NativeTools,
    shutdown: Arc<AtomicBool>,
) -> Result<()> {
    let tenant = key
        .split('/')
        .nth(1)
        .ok_or("invalid object key")?
        .to_owned();
    let mut object = Object {
        runtime: runtime.clone(),
        key: key.into(),
    };
    let guest = tools.guest.filter(|cfg| cfg.tenants.contains(&tenant));
    // An explicitly routed guest must never fall back to a remote executor.
    let remote_allowed = (!tools.assigned || tools.guest.is_none()) && service.authorized(&tenant);
    let authorized = remote_allowed || guest.is_some();
    let mut remote = Remote {
        object: object.clone(),
        tenant,
        service,
        shutdown: shutdown.clone(),
    };

    let state = object.inspect()?;
    for c in state["calls"].as_array().ok_or("missing calls")? {
        if c["cleanup_pending"] == true
            && matches!(
                c["status"].as_str(),
                Some("completed" | "unknown" | "cancelled")
            )
        {
            let id = c["call_id"].as_str().ok_or("missing id")?;
            if !retries.admit(key, id) {
                continue;
            }
            let e = serde_json::from_value(c["execution"].clone())
                .map_err(|_| "invalid execution identity")?;
            let cancelled = state["runs"]
                .as_array()
                .ok_or("missing runs")?
                .iter()
                .any(|run| run["run_id"] == c["run_id"] && run["status"] == "cancelled");
            if let Err(err) = remote.cleanup(id, &e, c, cancelled, retries) {
                eprintln!("sandbox cleanup pending for {key}: {err}");
            } else {
                retries
                    .observed_since
                    .lock()
                    .unwrap()
                    .remove(&(key.into(), id.into()));
            }
            break;
        }
    }
    if shutdown.load(Ordering::Acquire) {
        return Ok(());
    }
    // Select the model capability by tenant before any claim.
    let capability = mode.capability(&remote.tenant);
    let (max_requests, sandbox_budget) = capability
        .as_ref()
        .map_or((0, None), |c| (c.max_requests, c.max_sandbox_calls));
    let mut model = mode.model(&remote.tenant, authorized, tools.github.is_some())?;
    model.shutdown = shutdown.clone();
    let mut driver = Driver::new(object.clone(), model, max_requests, Duration::from_secs(90));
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
        driver = driver.with_workspace_shell(guest::Shell::new(config, key, shutdown.clone()));
    } else if authorized {
        driver = driver.with_sandbox(remote);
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
            return Ok(());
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
            return Ok(());
        }
        // A missing local grant is only authoritative in the selected pool.
        // Workers with a grant still enforce the corresponding run budget.
        let granted = match call["kind"].as_str() {
            Some("model") => capability.is_some(),
            Some("github") => tools.github.is_some(),
            Some("sandbox") if tree || pin.is_object() => guest.is_some() && storage_ready,
            Some("sandbox") => authorized,
            _ => false,
        };
        if tools.assigned || granted {
            let previous = pin["attempt"].as_u64().unwrap_or(0);
            let cmd = serde_json::json!({"op":"cancel_pending","call_id":call_id,
                "previous_attempt":previous});
            if matches!(driver.runtime.send(&event_id()?, cmd)?, Receipt::Fresh(v) if v["accepted"] == true)
            {
                eprintln!("{key} cancelled at {call_id}: {reason}");
            }
        }
    }
    Ok(())
}
fn run() -> Result<()> {
    let runtime_config = RuntimeConfig::from_env()?;
    let db = PathBuf::from(env::var_os("REGIONAL_DB").unwrap_or_else(|| "authority.sqlite".into()));
    let args: Vec<_> = env::args().skip(1).collect();
    if let [op, tenant, source] = args.as_slice() {
        #[cfg(feature = "s3")]
        if op == "migrate-workspace-artifacts" {
            let cfg =
                guest::Config::load(service()?.as_ref())?.ok_or("missing guest configuration")?;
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
            let cfg =
                guest::Config::load(service()?.as_ref())?.ok_or("missing guest configuration")?;
            return tree::import_layer(&cfg, tenant, std::path::Path::new(source));
        }
    }
    if let [op, key, rest @ ..] = args.as_slice() {
        if op == "import-workspace" {
            let cfg =
                guest::Config::load(service()?.as_ref())?.ok_or("missing guest configuration")?;
            let mut object = Object {
                runtime: runtime_config.open(&db)?,
                key: key.clone(),
            };
            return tree::import(&mut object, &cfg, rest);
        }
    }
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
    if !args.is_empty() {
        return Err(
            "usage: regional-worker [migrate-workspace-artifacts TENANT SQLITE | import-layer TENANT DIR | import-workspace agent/TENANT/NAME [DIR [--layer NAME DIGEST]...] | mark-unknown agent/TENANT/NAME CALL_ID ACTOR REASON | recover-github-pr agent/TENANT/NAME CALL_ID]".into(),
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
    let service = service()?;
    let guest = guest::Config::load(&service)?;
    let routes = routing::Routes::load(guest.as_ref())?;
    let github = github::load()?;
    let runtime = runtime_config.open(&db)?;
    let retries = CleanupRetries::default();
    let mut scheduler = schedule::Schedule::default();
    thread::scope(|scope| -> Result<()> {
        let mut active = HashMap::<String, thread::ScopedJoinHandle<'_, ()>>::new();
        while !stop.load(Ordering::Acquire) {
            active.retain(|_, task| !task.is_finished());
            if active.len() < parallel
                && !pause
                    .as_ref()
                    .is_some_and(|p| p.try_exists().unwrap_or(true))
            {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|e| e.to_string())?
                    .as_secs() as i64;
                match runtime.ready_agents(now) {
                    Ok(mut keys) => {
                        if let Some(routes) = &routes {
                            keys.retain(|key| routes.selects(key));
                        }
                        // Another worker can finish cleanup between discovery passes.
                        let ready: HashSet<_> = keys.iter().map(String::as_str).collect();
                        retries
                            .observed_since
                            .lock()
                            .unwrap()
                            .retain(|(key, _), _| ready.contains(key.as_str()));
                        retries
                            .retry
                            .lock()
                            .unwrap()
                            .retain(|_, until| *until > Instant::now());

                        for key in scheduler
                            .batch(keys, parallel - active.len(), |t| active.contains_key(t))
                        {
                            if stop.load(Ordering::Acquire) {
                                break;
                            }
                            let tenant = key.split('/').nth(1).unwrap().to_owned();
                            let (runtime, mode, service, retries) =
                                (&runtime, &mode, service.clone(), &retries);
                            let tools = NativeTools {
                                guest: guest.as_ref(),
                                github: github.get(&key),
                                assigned: routes.is_some(),
                            };
                            let shutdown = stop.clone();
                            active.insert(
                                tenant,
                                scope.spawn(move || {
                                    if let Err(e) =
                                        turn(runtime, &key, mode, service, retries, tools, shutdown)
                                    {
                                        eprintln!("worker turn {key}: {e}");
                                    }
                                }),
                            );
                        }
                    }
                    Err(e) => eprintln!("worker discovery: {e}"),
                }
            }
            thread::sleep(Duration::from_millis(500));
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
