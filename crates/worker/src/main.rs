mod effects;
mod schedule;
#[cfg(test)]
mod tests;

use agent_driver::{Driver, Receipt, Result, Runtime as DriverRuntime};
use effects::{Mode, Remote};
use regional_runtime::Runtime;
use regional_sandbox::{Daytona, Deployment};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::HashMap,
    env, fs,
    path::{Path, PathBuf},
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
    runtime: Arc<Runtime>,
    key: String,
}
impl Object {
    #[cfg(test)]
    fn open(db: &Path, key: &str) -> Result<Self> {
        Ok(Self {
            runtime: Arc::new(Runtime::open(db).map_err(|e| e.to_string())?),
            key: key.into(),
        })
    }
}
impl DriverRuntime for Object {
    fn inspect(&mut self) -> Result<Value> {
        self.runtime
            .inspect(&self.key)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "agent is unpublished".into())
    }
    fn send(&mut self, id: &str, cmd: Value) -> Result<Receipt> {
        let (fresh, result) = self
            .runtime
            .send_fresh(&self.key, id, cmd)
            .map_err(|e| e.to_string())?;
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
#[derive(Default)]
struct CleanupRetries(Mutex<HashMap<(String, String), Instant>>);
impl CleanupRetries {
    fn admit(&self, key: &str, id: &str) -> bool {
        let mut retries = self.0.lock().unwrap();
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
fn turn(
    runtime: &Arc<Runtime>,
    key: &str,
    mode: &Mode,
    service: Arc<Daytona>,
    retries: &CleanupRetries,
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
    let mut remote = Remote {
        object: object.clone(),
        tenant,
        service,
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
            if let Err(err) = remote.cleanup(id, &e, c["sandbox_id"].is_string()) {
                eprintln!("sandbox cleanup pending for {key}: {err}");
            }
            break;
        }
    }
    let mut driver =
        Driver::new(object, mode.model()?, 16, Duration::from_secs(90)).with_sandbox(remote);
    driver.step().map(|_| ())
}
fn authority(db: &Path) -> Result<Arc<Runtime>> {
    match env::var("REGIONAL_BACKEND")
        .unwrap_or_else(|_| "sqlite".into())
        .as_str()
    {
        "sqlite" => Runtime::open(db).map(Arc::new).map_err(|e| e.to_string()),
        #[cfg(feature = "s3")]
        "s3" => {
            let bucket = effects::setting("REGIONAL_S3_BUCKET")?;
            let prefix = effects::setting("REGIONAL_S3_PREFIX")?;
            let store = regional_store::RegionalStore::from_s3_env(&bucket, &prefix)
                .map_err(|e| e.to_string())?;
            let backend = regional_runtime::RegionalStoreBackend::new(store, 2, 16)
                .map_err(|e| e.to_string())?;
            let cache = PathBuf::from(
                env::var_os("REGIONAL_CACHE_DIR").unwrap_or_else(|| "regional-cache".into()),
            );
            Runtime::open_with_backend(Arc::new(backend), &cache, Default::default())
                .map(Arc::new)
                .map_err(|e| e.to_string())
        }
        _ => Err("unsupported REGIONAL_BACKEND (build with --features s3 for S3)".into()),
    }
}
fn run() -> Result<()> {
    let db = PathBuf::from(env::var_os("REGIONAL_DB").unwrap_or_else(|| "authority.sqlite".into()));
    let args: Vec<_> = env::args().skip(1).collect();
    if let [op, key, call, actor, reason] = args.as_slice() {
        if op != "mark-unknown" {
            return Err("unknown subcommand".into());
        }
        let mut object = Object {
            runtime: authority(&db)?,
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
            "usage: regional-worker [mark-unknown agent/TENANT/NAME CALL_ID ACTOR REASON]".into(),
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
    let _ = mode.model()?;
    let service = service()?;
    let runtime = authority(&db)?;
    let retries = CleanupRetries::default();
    let mut scheduler = schedule::Schedule::default();
    while !stop.load(Ordering::Acquire) {
        if !pause
            .as_ref()
            .is_some_and(|p| p.try_exists().unwrap_or(true))
        {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|e| e.to_string())?
                .as_secs() as i64;
            match runtime.ready_agents(now) {
                Ok(keys) => thread::scope(|scope| {
                    for key in scheduler.batch(keys, parallel) {
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                        let (runtime, mode, service, retries) =
                            (&runtime, &mode, service.clone(), &retries);
                        scope.spawn(move || {
                            if let Err(e) = turn(runtime, &key, mode, service, retries) {
                                eprintln!("worker turn {key}: {e}")
                            }
                        });
                    }
                }),
                Err(e) => eprintln!("worker discovery: {e}"),
            }
        }
        thread::sleep(Duration::from_millis(500));
    }
    Ok(())
}
fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1)
    }
}
