//! One benchmark cell: N agents with H prior completed runs, placed on
//! shared or disjoint authority shards, driven through the real agent
//! transitions on RegionalStore. See README.md for the trace and outputs.

mod meter;
mod provider;
mod stats;
mod traced;

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use agent_driver::{Driver, Model, Receipt, Reply, Sandbox, Step};
use futures::TryStreamExt;
use object_store::{memory::InMemory, ObjectStore};
use regional_runtime::{Config, RegionalStoreBackend, Runtime};
use regional_store::RegionalStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use meter::{Metered, Tally};
use provider::{post, Delays, Provider};
use stats::summary;
use traced::{tagged, Trace, Traced};

type R<T> = std::result::Result<T, String>;
const CRASH: &str = "injected worker crash after provider accepted the submission";
const PREFIX: &str = "bench";

#[derive(Clone)]
struct Args {
    agents: usize,
    history: usize,
    shared: bool,
    idle_secs: u64,
    store_delay_ms: u64,
    store_ms_per_mib: u64,
    store_threads: usize,
    store_permits: usize,
    model_delay_ms: u64,
    sandbox_delay_ms: u64,
    out: Option<PathBuf>,
}

fn parse() -> R<Args> {
    let mut a = Args {
        agents: 1,
        history: 0,
        shared: false,
        idle_secs: 30,
        store_delay_ms: 0,
        store_ms_per_mib: 0,
        store_threads: 2,
        store_permits: 16,
        model_delay_ms: 10,
        sandbox_delay_ms: 10,
        out: None,
    };
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut it = argv.iter();
    while let Some(flag) = it.next() {
        let mut val = || it.next().cloned().ok_or(format!("{flag} needs a value"));
        let num = |s: String| s.parse::<u64>().map_err(|e| format!("{flag}: {e}"));
        match flag.as_str() {
            "--agents" => a.agents = num(val()?)? as usize,
            "--history" => a.history = num(val()?)? as usize,
            "--placement" => {
                a.shared = match val()?.as_str() {
                    "shared" => true,
                    "disjoint" => false,
                    _ => return Err("--placement shared|disjoint".into()),
                }
            }
            "--idle-secs" => a.idle_secs = num(val()?)?,
            "--store-delay-ms" => a.store_delay_ms = num(val()?)?,
            "--store-ms-per-mib" => a.store_ms_per_mib = num(val()?)?,
            "--store-threads" => a.store_threads = num(val()?)? as usize,
            "--store-permits" => a.store_permits = num(val()?)? as usize,
            "--model-delay-ms" => a.model_delay_ms = num(val()?)?,
            "--sandbox-delay-ms" => a.sandbox_delay_ms = num(val()?)?,
            "--out" => a.out = Some(val()?.into()),
            _ => return Err(format!("unknown flag {flag}")),
        }
    }
    if !(1..=64).contains(&a.agents) || a.history > 30 {
        return Err("agents 1..=64, history 0..=30 (32 lifetime runs per agent)".into());
    }
    Ok(a)
}

fn shard(key: &str) -> u16 {
    let h = Sha256::digest(key.as_bytes());
    u16::from_be_bytes([h[0], h[1]]) >> 4
}

/// Agent keys on one shared shard or on pairwise distinct shards.
fn keys(n: usize, shared: bool) -> Vec<String> {
    let mut used = BTreeSet::new();
    let mut target = None;
    (0..n)
        .map(|i| {
            (0u64..)
                .map(|s| format!("agent/t{}/a{i}-{s}", i % 4))
                .find(|k| {
                    let id = shard(k);
                    if shared {
                        *target.get_or_insert(id) == id
                    } else {
                        used.insert(id)
                    }
                })
                .unwrap()
        })
        .collect()
}

// ---------------------------------------------------------------- recording

#[derive(Default)]
struct Turns {
    /// (phase, turn type) -> latency samples (us) of fresh commits.
    fresh: BTreeMap<(&'static str, &'static str), Vec<u32>>,
    /// (phase, turn type, outcome) -> count for non-fresh outcomes.
    other: BTreeMap<(&'static str, &'static str, String), u64>,
}

struct Ctx {
    store: Arc<dyn ObjectStore>,
    raw: Arc<InMemory>,
    tally: Arc<Mutex<Tally>>,
    trace: Arc<Mutex<Trace>>,
    turns: Mutex<Turns>,
    provider: Provider,
    phase: Mutex<&'static str>,
    cache: PathBuf,
    workers: AtomicU64,
    /// RegionalStoreBackend I/O threads and in-flight operations.
    adapter: (usize, usize),
}

impl Ctx {
    fn phase(&self) -> &'static str {
        *self.phase.lock().unwrap()
    }
    fn fresh(&self, kind: &'static str, us: u128) {
        let p = self.phase();
        self.turns
            .lock()
            .unwrap()
            .fresh
            .entry((p, kind))
            .or_default()
            .push(us.min(u32::MAX as u128) as u32);
    }
    fn other(&self, kind: &'static str, outcome: String) {
        let p = self.phase();
        *self
            .turns
            .lock()
            .unwrap()
            .other
            .entry((p, kind, outcome))
            .or_default() += 1;
    }

    /// A replacement worker: fresh RegionalStore handle (empty alarm-hint
    /// cache), CAS qualification probe, and a fresh local object cache.
    fn worker(&self) -> R<Arc<Runtime>> {
        let store = RegionalStore::new(self.store.clone(), PREFIX).map_err(|e| e.to_string())?;
        let backend = RegionalStoreBackend::new(store, self.adapter.0, self.adapter.1)
            .map_err(|e| e.to_string())?;
        let traced = Traced::new(Arc::new(backend), self.trace.clone());
        let n = self.workers.fetch_add(1, Ordering::Relaxed);
        let rt = Runtime::open_with_backend(
            Arc::new(traced),
            &self.cache.join(format!("worker-{n}")),
            Config::default(),
        )
        .map_err(|e| e.to_string())?;
        Ok(Arc::new(rt))
    }
}

fn op_kind(op: &str, call_kind: Option<&str>) -> &'static str {
    match (op, call_kind) {
        ("claim", Some("model")) => "claim_model",
        ("claim", Some("tool")) => "claim_tool",
        ("claim", Some("sandbox")) => "claim_sandbox",
        ("claim", _) => "claim_other",
        ("start", _) => "start",
        ("cancel", _) => "cancel",
        ("decide_approval", _) => "decide_approval",
        ("model_result", _) => "model_result",
        ("sandbox_result", _) => "sandbox_result",
        ("sandbox_plan", _) => "sandbox_plan",
        ("sandbox_submit_attempt", _) => "sandbox_submit_attempt",
        ("sandbox_handle", _) => "sandbox_handle",
        ("sandbox_cleaned", _) => "sandbox_cleaned",
        ("operator_mark_unknown", _) => "operator_mark_unknown",
        ("resolve_sandbox", _) => "resolve_sandbox",
        ("resolve", _) => "resolve",
        _ => "other",
    }
}

/// The driver's view of one object, timing every turn and inspection.
#[derive(Clone)]
struct Obj {
    ctx: Arc<Ctx>,
    rt: Arc<Runtime>,
    key: String,
    last: Arc<Mutex<Value>>,
}

impl Obj {
    fn new(ctx: &Arc<Ctx>, rt: &Arc<Runtime>, key: &str) -> Self {
        Self {
            ctx: ctx.clone(),
            rt: rt.clone(),
            key: key.into(),
            last: Arc::new(Mutex::new(Value::Null)),
        }
    }

    /// Send with a caller-chosen event ID. Returns (fresh, full receipt).
    fn send_raw(&self, id: &str, cmd: Value) -> R<(bool, Value)> {
        let op = cmd["op"].as_str().unwrap_or_default().to_owned();
        let call_kind = cmd["call_id"].as_str().and_then(|c| {
            self.last.lock().unwrap()["calls"]
                .as_array()?
                .iter()
                .find(|x| x["call_id"] == c)?["kind"]
                .as_str()
                .map(str::to_owned)
        });
        let kind = op_kind(&op, call_kind.as_deref());
        let start = Instant::now();
        let r = tagged(kind, || self.rt.send_fresh(&self.key, id, cmd));
        let us = start.elapsed().as_micros();
        match &r {
            Ok((true, _)) => self.ctx.fresh(kind, us),
            Ok((false, _)) => self.ctx.other(kind, "replayed".into()),
            Err(e) => self.ctx.other(kind, format!("error:{}", e.code())),
        }
        r.map_err(|e| e.to_string())
    }

    fn inspect_tagged(&self, tag: &'static str) -> R<Value> {
        let start = Instant::now();
        let r = tagged(tag, || self.rt.inspect(&self.key));
        let us = start.elapsed().as_micros();
        match &r {
            Ok(Some(_)) => self.ctx.fresh(tag, us),
            Ok(None) => self.ctx.other(tag, "missing".into()),
            Err(e) => self.ctx.other(tag, format!("error:{}", e.code())),
        }
        let v = r
            .map_err(|e| e.to_string())?
            .ok_or("agent is unpublished")?;
        *self.last.lock().unwrap() = v.clone();
        Ok(v)
    }
}

fn event_id() -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("ev-{}-{nanos:x}", N.fetch_add(1, Ordering::Relaxed))
}

impl agent_driver::Runtime for Obj {
    fn inspect(&mut self) -> R<Value> {
        self.inspect_tagged("inspect")
    }
    fn send(&mut self, id: &str, cmd: Value) -> R<Receipt> {
        let (fresh, receipt) = self.send_raw(id, cmd)?;
        Ok(if fresh {
            Receipt::Fresh(receipt.get("reply").ok_or("missing reply")?.clone())
        } else {
            Receipt::Replayed
        })
    }
}

/// Model adapter: every request is a loopback provider submission.
struct LoopbackModel {
    ctx: Arc<Ctx>,
    key: String,
    obj: Obj,
}

impl Model for LoopbackModel {
    fn complete(&mut self, transcript: &Value, stop: &mut dyn FnMut() -> bool) -> R<Reply> {
        if stop() {
            return Err("stopped".into());
        }
        // The claim reply names the call; the driver just claimed the first
        // started model call of the active run.
        let state = self.obj.last.lock().unwrap().clone();
        let call = state["calls"]
            .as_array()
            .and_then(|c| {
                c.iter()
                    .find(|x| x["kind"] == "model" && x["status"] == "started")
            })
            .and_then(|c| c["call_id"].as_str())
            .unwrap_or("unknown")
            .to_owned();
        let (status, reply) = post(
            self.ctx.provider.addr,
            "/model",
            &json!({"key": self.key, "call_id": call, "transcript": transcript}),
        )?;
        if status != 200 {
            return Err(format!("provider status {status}"));
        }
        Ok(Reply {
            text: reply["text"].as_str().unwrap_or_default().into(),
            tools: reply["tools"].as_array().cloned().unwrap_or_default(),
        })
    }
}

/// Sandbox adapter following the worker's durable dispatch sequence: plan,
/// allocate, record the submit attempt, submit. With `crash`, the worker dies
/// right after the provider accepts the command and before anything about
/// the accepted submission is recorded.
struct LoopbackSandbox {
    obj: Obj,
    tenant: String,
    crash: bool,
}

fn execution_name(key: &str, call_id: &str) -> String {
    format!(
        "{}-{}",
        key.rsplit('/').next().unwrap(),
        call_id.replace(':', "-")
    )
}

impl Sandbox for LoopbackSandbox {
    fn execute(&mut self, id: &str, cmd: &str, stop: &mut dyn FnMut() -> bool) -> R<(String, i32)> {
        let addr = self.obj.ctx.provider.addr;
        let name = execution_name(&self.obj.key, id);
        let execution = json!({"tenant": self.tenant, "name": name});
        let record = |obj: &Obj, cmd: Value| -> R<()> {
            match obj.send_raw(&event_id(), cmd)? {
                (true, r) if r["reply"]["accepted"] == true => Ok(()),
                _ => Err("ledger rejected transition".into()),
            }
        };
        if stop() {
            return Err("stopped".into());
        }
        record(
            &self.obj,
            json!({"op":"sandbox_plan","call_id":id,"execution":execution}),
        )?;
        let (_, alloc) = post(addr, "/sandbox/allocate", &execution)?;
        let sandbox_id = alloc["sandbox_id"]
            .as_str()
            .ok_or("no sandbox id")?
            .to_owned();
        record(
            &self.obj,
            json!({"op":"sandbox_submit_attempt","call_id":id,"sandbox_id":sandbox_id}),
        )?;
        if stop() {
            return Err("stopped".into());
        }
        let (status, sub) = post(
            addr,
            "/sandbox/submit",
            &json!({"tenant": self.tenant, "name": name, "key": self.obj.key, "call_id": id, "command": cmd}),
        )?;
        if status != 200 {
            return Err(format!("submit status {status}"));
        }
        if self.crash {
            std::panic::panic_any(CRASH);
        }
        let handle = sub["command_id"].as_str().ok_or("no command id")?;
        record(
            &self.obj,
            json!({"op":"sandbox_handle","call_id":id,"command_id":handle}),
        )?;
        let (_, look) = post(addr, "/sandbox/lookup", &execution)?;
        Ok((look["logs"].as_str().unwrap_or_default().into(), 0))
    }
}

#[derive(Default)]
struct DriveOutcome {
    steps: u64,
    errors: Vec<String>,
    unknown: u64,
}

/// Step the real driver until it reports Idle (parked or finished).
fn drive(ctx: &Arc<Ctx>, rt: &Arc<Runtime>, key: &str, crash: bool) -> DriveOutcome {
    let obj = Obj::new(ctx, rt, key);
    let tenant = key.split('/').nth(1).unwrap().to_owned();
    let model = LoopbackModel {
        ctx: ctx.clone(),
        key: key.into(),
        obj: obj.clone(),
    };
    let sandbox = LoopbackSandbox {
        obj: obj.clone(),
        tenant,
        crash,
    };
    let mut driver = Driver::new(obj, model, 16, Duration::from_secs(90)).with_sandbox(sandbox);
    let mut out = DriveOutcome::default();
    loop {
        match driver.step() {
            Ok(Step::Idle) => return out,
            Ok(Step::Unknown) => {
                out.unknown += 1;
                return out;
            }
            Ok(Step::Stopped) => return out,
            Ok(Step::Blocked { call_id, reason }) => {
                out.errors.push(format!("blocked {call_id}: {reason}"));
                return out;
            }
            Ok(_) => out.steps += 1,
            Err(e) => {
                out.errors.push(e);
                if out.errors.len() > 50 {
                    return out;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

/// Public command with a fixed event ID, retried on retryable errors.
fn public(obj: &Obj, id: &str, cmd: Value) -> R<Value> {
    let mut last = String::new();
    for attempt in 0..20 {
        let kind = op_kind(cmd["op"].as_str().unwrap_or_default(), None);
        let start = Instant::now();
        let r = tagged(kind, || obj.rt.send_fresh(&obj.key, id, cmd.clone()));
        let us = start.elapsed().as_micros();
        match r {
            Ok((fresh, receipt)) => {
                if fresh {
                    obj.ctx.fresh(kind, us)
                } else {
                    obj.ctx.other(kind, "replayed".into())
                }
                return Ok(receipt);
            }
            Err(e) if e.retryable() => {
                obj.ctx.other(kind, format!("error:{}", e.code()));
                last = e.to_string();
                std::thread::sleep(Duration::from_millis(2 << attempt.min(5)));
            }
            Err(e) => {
                obj.ctx.other(kind, format!("error:{}", e.code()));
                return Err(e.to_string());
            }
        }
    }
    Err(format!("retries exhausted: {last}"))
}

// ---------------------------------------------------------------- scheduler

/// The worker's discovery cadence (ready_agents every 500 ms) and the
/// server's alarm cadence (tick every second) against one runtime.
struct Scheduler {
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<Value>>,
}

impl Scheduler {
    fn start(rt: Arc<Runtime>) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let s = stop.clone();
        let handle = std::thread::spawn(move || {
            let mut scans = Vec::new();
            let mut ticks = Vec::new();
            let mut ready_max = 0usize;
            let mut errors = 0u64;
            let mut n = 0u64;
            while !s.load(Ordering::Acquire) {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64;
                let t = Instant::now();
                match tagged("discovery", || rt.ready_agents(now)) {
                    Ok(k) => ready_max = ready_max.max(k.len()),
                    Err(_) => errors += 1,
                }
                scans.push(t.elapsed().as_micros() as u32);
                if n.is_multiple_of(2) {
                    let t = Instant::now();
                    if tagged("tick", || rt.tick_report(now)).is_err() {
                        errors += 1;
                    }
                    ticks.push(t.elapsed().as_micros() as u32);
                }
                n += 1;
                let deadline = Instant::now() + Duration::from_millis(500);
                while Instant::now() < deadline && !s.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            json!({"discovery_scans": summary(&scans), "ticks": summary(&ticks),
                   "max_ready": ready_max, "errors": errors,
                   "first_scan_ms": scans.first().map(|&u| u as f64 / 1000.0)})
        });
        Self {
            stop,
            handle: Some(handle),
        }
    }
    fn finish(mut self) -> Value {
        self.stop.store(true, Ordering::Release);
        self.handle.take().unwrap().join().unwrap_or(Value::Null)
    }
}

// ---------------------------------------------------------------- phases

struct PhaseMark {
    name: &'static str,
    start: Instant,
    totals: meter::Totals,
    samples: BTreeMap<(&'static str, &'static str), usize>,
}

fn mark(ctx: &Ctx, name: &'static str) -> PhaseMark {
    *ctx.phase.lock().unwrap() = name;
    let t = ctx.tally.lock().unwrap();
    PhaseMark {
        name,
        start: Instant::now(),
        totals: t.totals(),
        samples: t.samples_len(),
    }
}

/// Provider-boundary requests during a phase, by verb and object class.
fn phase_report(ctx: &Ctx, m: &PhaseMark) -> Value {
    let wall = m.start.elapsed().as_secs_f64();
    let t = ctx.tally.lock().unwrap();
    let mut by = serde_json::Map::new();
    let (mut requests, mut put_bytes, mut get_bytes, mut conflicts) = (0, 0, 0, 0);
    for ((verb, class), c) in &t.by {
        let (r0, b0, x0, l0) = m
            .totals
            .0
            .get(&(*verb, *class))
            .copied()
            .unwrap_or_default();
        let from = m.samples.get(&(*verb, *class)).copied().unwrap_or(0);
        let (r, b, x, l) = (
            c.requests - r0,
            c.bytes - b0,
            c.conflicts - x0,
            c.listed - l0,
        );
        if r == 0 {
            continue;
        }
        requests += r;
        conflicts += x;
        match *verb {
            "PUT" => put_bytes += b,
            "GET" => get_bytes += b,
            _ => (),
        }
        by.insert(
            format!("{verb} {class}"),
            json!({"requests": r, "bytes": b, "conflicts": x, "listed": l,
                   "latency": summary(&c.micros[from..])}),
        );
    }
    json!({"phase": m.name, "wall_s": stats::round(wall), "requests": requests,
           "put_bytes": put_bytes, "get_bytes": get_bytes, "conflicts": conflicts,
           "by_verb_class": by})
}

fn retained(ctx: &Ctx, rt: &tokio::runtime::Runtime) -> Value {
    let objects: Vec<_> = rt
        .block_on(ctx.raw.list(None).try_collect::<Vec<_>>())
        .unwrap_or_default();
    let mut by: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
    for o in &objects {
        let e = by.entry(meter::class(&o.location)).or_default();
        e.0 += 1;
        e.1 += o.size;
    }
    let total: u64 = by.values().map(|v| v.1).sum();
    json!({"total_bytes": total, "by_class": by.iter().map(|(k, (n, b))| (k.to_string(), json!({"objects": n, "bytes": b}))).collect::<serde_json::Map<_,_>>()})
}

fn run_parallel<T: Send + 'static>(
    keys: &[String],
    f: impl Fn(String) -> T + Send + Sync + 'static,
) -> Vec<std::thread::Result<T>> {
    let f = Arc::new(f);
    let handles: Vec<_> = keys
        .iter()
        .map(|k| {
            let (f, k) = (f.clone(), k.clone());
            std::thread::spawn(move || catch_unwind(AssertUnwindSafe(|| f(k))))
        })
        .collect();
    handles
        .into_iter()
        .map(|h| h.join().unwrap_or_else(Err))
        .collect()
}

fn find<'a>(state: &'a Value, call: &str) -> Option<&'a Value> {
    state["calls"]
        .as_array()?
        .iter()
        .find(|c| c["call_id"] == call)
}

fn main() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if info.payload().downcast_ref::<&str>() != Some(&CRASH) {
            default_hook(info);
        }
    }));
    match run() {
        Ok(v) => println!("{}", serde_json::to_string_pretty(&v).unwrap()),
        Err(e) => {
            eprintln!("benchmark failed: {e}");
            std::process::exit(1);
        }
    }
}

fn run() -> R<Value> {
    let args = parse()?;
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let raw = Arc::new(InMemory::new());
    let (metered, tally) = Metered::new(
        raw.clone(),
        Duration::from_millis(args.store_delay_ms),
        Duration::from_millis(args.store_ms_per_mib),
    );
    let cache = std::env::temp_dir().join(format!("regional-agent-bench-{}", std::process::id()));
    let ctx = Arc::new(Ctx {
        store: Arc::new(metered),
        raw,
        tally,
        trace: Arc::default(),
        turns: Mutex::default(),
        provider: Provider::start(Delays {
            model: Duration::from_millis(args.model_delay_ms),
            sandbox: Duration::from_millis(args.sandbox_delay_ms),
        })
        .map_err(|e| e.to_string())?,
        phase: Mutex::new("setup"),
        cache: cache.clone(),
        workers: AtomicU64::new(0),
        adapter: (args.store_threads, args.store_permits),
    });
    let keys = keys(args.agents, args.shared);
    let shards: BTreeSet<u16> = keys.iter().map(|k| shard(k)).collect();
    let mut phases = Vec::new();
    let mut scheds = serde_json::Map::new();
    let mut failures: Vec<String> = Vec::new();

    // Worker A: build history, run to the approval park, idle baseline.
    let m = mark(&ctx, "setup");
    let a = ctx.worker()?;
    phases.push(phase_report(&ctx, &m));

    let sched = Scheduler::start(a.clone());
    let m = mark(&ctx, "history");
    let history = args.history;
    let results = run_parallel(&keys, {
        let (ctx, a) = (ctx.clone(), a.clone());
        move |key| {
            let obj = Obj::new(&ctx, &a, &key);
            let mut errs = Vec::new();
            for h in 0..history {
                let run = format!("h{h}");
                if let Err(e) = public(
                    &obj,
                    &format!("{run}-start"),
                    json!({"op":"start","run_id":run,"prompt":format!("history:{h}")}),
                ) {
                    errs.push(e);
                    continue;
                }
                let o = drive(&ctx, &a, &key, false);
                errs.extend(o.errors);
            }
            errs
        }
    });
    for r in results {
        match r {
            Ok(errs) => failures.extend(errs.into_iter().map(|e| format!("history: {e}"))),
            Err(_) => failures.push("history: thread panicked".into()),
        }
    }
    phases.push(phase_report(&ctx, &m));
    let retained_after_history = retained(&ctx, &io);
    let turns_before_measured = committed(&ctx);

    let m = mark(&ctx, "park");
    let starts = Arc::new(Mutex::new(BTreeMap::new()));
    let results = run_parallel(&keys, {
        let (ctx, a, starts) = (ctx.clone(), a.clone(), starts.clone());
        move |key| {
            let obj = Obj::new(&ctx, &a, &key);
            let receipt = public(
                &obj,
                "m-start",
                json!({"op":"start","run_id":"m","prompt":"deploy"}),
            )?;
            starts.lock().unwrap().insert(key.clone(), receipt);
            let o = drive(&ctx, &a, &key, false);
            let state = obj.inspect_tagged("verify")?;
            let parked = find(&state, "m:3").is_some_and(|c| c["status"] == "awaiting");
            if !parked || !o.errors.is_empty() {
                return Err(format!("not parked: {:?}", o.errors));
            }
            Ok::<_, String>(())
        }
    });
    for r in results {
        match r {
            Ok(Err(e)) => failures.push(format!("park: {e}")),
            Err(_) => failures.push("park: thread panicked".into()),
            _ => (),
        }
    }
    phases.push(phase_report(&ctx, &m));
    scheds.insert("worker_a_active".into(), sched.finish());

    // Parked-only baseline with the same scheduler cadence.
    // One warm-up second lets the scanner re-read shards changed by the
    // active phase, so the window measures steady-state idle discovery.
    if args.idle_secs > 0 {
        let sched = Scheduler::start(a.clone());
        std::thread::sleep(Duration::from_secs(1));
        let m = mark(&ctx, "idle_parked");
        std::thread::sleep(Duration::from_secs(args.idle_secs));
        scheds.insert("idle_parked".into(), sched.finish());
        phases.push(phase_report(&ctx, &m));
    }
    *ctx.phase.lock().unwrap() = "verify_parked";
    let ready_while_parked = tagged("verify", || a.ready_agents(1)).map_err(|e| e.to_string())?;
    if !ready_while_parked.is_empty() {
        failures.push(format!(
            "parked agents reported ready: {ready_while_parked:?}"
        ));
    }
    drop(a); // Worker A is replaced (planned deploy); its local cache is removed.

    // Worker B: approve, continue, interrupt the sandbox call after the
    // provider accepts it.
    let m = mark(&ctx, "replace_approve_interrupt");
    let t_b = Instant::now();
    let b = ctx.worker()?;
    let worker_b_start_ms = t_b.elapsed().as_secs_f64() * 1000.0;
    let sched = Scheduler::start(b.clone());
    let approvals = Arc::new(Mutex::new(BTreeMap::new()));
    let crashed = Arc::new(AtomicU64::new(0));
    let results = run_parallel(&keys, {
        let (ctx, b, approvals, crashed) =
            (ctx.clone(), b.clone(), approvals.clone(), crashed.clone());
        move |key| {
            let obj = Obj::new(&ctx, &b, &key);
            let receipt = public(
                &obj,
                "m-approve",
                json!({"op":"decide_approval","call_id":"m:3","approved":true}),
            )?;
            if receipt["reply"]["accepted"] != true {
                return Err(format!("approval not accepted: {receipt}"));
            }
            approvals.lock().unwrap().insert(key.clone(), receipt);
            let c = crashed.clone();
            // The crash unwinds out of the driver mid-dispatch.
            match catch_unwind(AssertUnwindSafe(|| drive(&ctx, &b, &key, true))) {
                Err(p) if p.downcast_ref::<&str>() == Some(&CRASH) => {
                    c.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }
                Err(_) => Err("unexpected panic".into()),
                Ok(o) => Err(format!("driver finished without crash: {:?}", o.errors)),
            }
        }
    });
    for r in results {
        match r {
            Ok(Err(e)) => failures.push(format!("interrupt: {e}")),
            Err(_) => failures.push("interrupt: thread panicked".into()),
            _ => (),
        }
    }
    scheds.insert("worker_b".into(), sched.finish());
    drop(b); // Worker B dies with N accepted, unrecorded submissions.
    phases.push(phase_report(&ctx, &m));

    // Cold recovery on replacement worker C. Clock starts before the store
    // handle exists (CAS probe and empty local cache included).
    let m = mark(&ctx, "recovery");
    let t0 = Instant::now();
    let c = ctx.worker()?;
    let worker_c_start_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let sched = Scheduler::start(c.clone());
    let timeline = Arc::new(Mutex::new(Vec::new()));
    let results = run_parallel(&keys, {
        let (ctx, c, timeline) = (ctx.clone(), c.clone(), timeline.clone());
        move |key| {
            let ms = |t: Instant| t.duration_since(t0).as_secs_f64() * 1000.0;
            let obj = Obj::new(&ctx, &c, &key);
            let state = obj.inspect_tagged("recovery_inspect")?;
            let readable = ms(Instant::now());
            // Diagnosis: the run is active and its sandbox call is started
            // with a recorded execution and submit attempt but no handle.
            let call = find(&state, "m:5").ok_or("missing m:5")?.clone();
            let identified = call["status"] == "started"
                && call["kind"] == "sandbox"
                && call["execution"]["name"].is_string()
                && call["sandbox_id"].is_string()
                && call["command_id"].is_null();
            if !identified {
                return Err(format!("unexpected interrupted call {call}"));
            }
            let marked = obj.send_raw(
                &event_id(),
                json!({"op":"operator_mark_unknown","call_id":"m:5","actor":"ops",
                       "reason":"worker process lost after provider submission"}),
            )?;
            if marked.1["reply"]["status"] != "unknown" {
                return Err(format!("mark unknown: {}", marked.1));
            }
            let (_, look) = post(ctx.provider.addr, "/sandbox/lookup", &call["execution"])?;
            let diagnosed = ms(Instant::now());
            if look["state"] != "finished" {
                return Err(format!("provider lookup {look}"));
            }
            let handle = look["command_id"].as_str().ok_or("no handle")?;
            for cmd in [
                json!({"op":"sandbox_handle","call_id":"m:5","command_id":handle}),
                json!({"op":"resolve_sandbox","call_id":"m:5","actor":"ops",
                       "reason":"Sole command in the dedicated provider session finished",
                       "text": look["logs"], "exit_code": look["exit_code"]}),
            ] {
                let (_, r) = obj.send_raw(&event_id(), cmd)?;
                if r["reply"]["accepted"] != true {
                    return Err(format!("reconcile rejected: {r}"));
                }
            }
            post(ctx.provider.addr, "/sandbox/delete", &call["execution"])?;
            let (status, _) = post(ctx.provider.addr, "/sandbox/lookup", &call["execution"])?;
            if status != 404 {
                return Err("sandbox not absent".into());
            }
            let (_, r) =
                obj.send_raw(&event_id(), json!({"op":"sandbox_cleaned","call_id":"m:5"}))?;
            if r["reply"]["accepted"] != true {
                return Err(format!("cleanup rejected: {r}"));
            }
            let reconciled = ms(Instant::now());
            let o = drive(&ctx, &c, &key, false);
            let completed = ms(Instant::now());
            if !o.errors.is_empty() {
                return Err(format!("continue: {:?}", o.errors));
            }
            timeline
                .lock()
                .unwrap()
                .push((readable, diagnosed, reconciled, completed));
            Ok::<_, String>(())
        }
    });
    let recovery_all_ms = t0.elapsed().as_secs_f64() * 1000.0;
    for r in results {
        match r {
            Ok(Err(e)) => failures.push(format!("recovery: {e}")),
            Err(_) => failures.push("recovery: thread panicked".into()),
            _ => (),
        }
    }
    scheds.insert("worker_c".into(), sched.finish());
    phases.push(phase_report(&ctx, &m));

    // Verification on worker C.
    let m = mark(&ctx, "verify");
    let mut unresolved = 0u64;
    let mut receipts_ok = 0u64;
    let mut completed_runs = 0u64;
    for key in &keys {
        let obj = Obj::new(&ctx, &c, key);
        let state = obj.inspect_tagged("verify")?;
        unresolved += state["calls"].as_array().map_or(0, |cs| {
            cs.iter()
                .filter(|x| x["status"] == "unknown" || x["status"] == "started")
                .count()
        }) as u64;
        let run_m = state["runs"]
            .as_array()
            .and_then(|r| r.iter().find(|r| r["run_id"] == "m"))
            .cloned()
            .unwrap_or_default();
        completed_runs += (run_m["status"] == "completed") as u64;
        let approval_ok = find(&state, "m:3").is_some_and(|x| {
            x["status"] == "completed" && x["result"] == json!({"approved": true})
        });
        let start_r = tagged("verify", || c.receipt(key, "m-start")).map_err(|e| e.to_string())?;
        let appr_r = tagged("verify", || c.receipt(key, "m-approve")).map_err(|e| e.to_string())?;
        let same = start_r.as_ref() == starts.lock().unwrap().get(key)
            && appr_r.as_ref() == approvals.lock().unwrap().get(key);
        if same && approval_ok {
            receipts_ok += 1;
        } else {
            failures.push(format!("{key}: receipts or approval differ"));
        }
    }
    phases.push(phase_report(&ctx, &m));
    let sandbox_subs = ctx.provider.submissions("sandbox");
    let model_subs = ctx.provider.submissions("model");
    let dup_sandbox = sandbox_subs.iter().filter(|(_, n)| *n != 1).count();
    let dup_model = model_subs.iter().filter(|(_, n)| *n != 1).count();
    let m5_ok = keys
        .iter()
        .filter(|k| {
            sandbox_subs
                .iter()
                .any(|((kk, c), n)| kk == *k && c == "m:5" && *n == 1)
        })
        .count();
    if dup_sandbox + dup_model > 0 || m5_ok != keys.len() || sandbox_subs.len() != keys.len() {
        failures.push("provider did not see exactly one submission per call".into());
    }

    // Final head sizes, read without instrumentation.
    let plain = RegionalStore::new(ctx.raw.clone(), PREFIX).map_err(|e| e.to_string())?;
    let mut head_bytes = Vec::new();
    for k in &keys {
        if let Ok(Some((_, snap, _))) = io.block_on(plain.load(k)) {
            head_bytes.push(snap.len() as u64);
        }
    }
    let retained_end = retained(&ctx, &io);
    drop(c);
    let _ = std::fs::remove_dir_all(&cache);

    let turns = ctx.turns.lock().unwrap();
    let mut latency = serde_json::Map::new();
    for ((phase, kind), v) in &turns.fresh {
        latency
            .entry(phase.to_string())
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .unwrap()
            .insert(kind.to_string(), summary(v));
    }
    let mut raw_turns = serde_json::Map::new();
    for ((phase, kind), v) in &turns.fresh {
        raw_turns.insert(format!("{phase}/{kind}"), json!(v));
    }
    let mut other = serde_json::Map::new();
    for ((phase, kind, outcome), n) in &turns.other {
        other.insert(format!("{phase}/{kind}/{outcome}"), json!(n));
    }
    let commit_kinds = |phase: &str| -> u64 {
        turns
            .fresh
            .iter()
            .filter(|((p, k), _)| *p == phase && !k.contains("inspect") && *k != "verify")
            .map(|(_, v)| v.len() as u64)
            .sum()
    };
    let mut committed_by_phase = serde_json::Map::new();
    for p in ["history", "park", "replace_approve_interrupt", "recovery"] {
        committed_by_phase.insert(p.into(), json!(commit_kinds(p)));
    }
    drop(turns);

    let trace = ctx.trace.lock().unwrap();
    let mut authority = serde_json::Map::new();
    let mut raw_authority = serde_json::Map::new();
    for ((tag, method), s) in trace.iter() {
        raw_authority.insert(format!("{tag}/{method}"), json!(s.micros));
        authority.insert(
            format!("{tag}/{method}"),
            json!({"calls": s.calls, "snapshot_bytes": s.bytes, "rejected": s.rejected,
                   "busy": s.busy, "unavailable": s.unavailable, "invalid": s.invalid,
                   "unchanged": s.unchanged, "latency": summary(&s.micros)}),
        );
    }
    let tally = ctx.tally.lock().unwrap();
    let shards_written = tally.shards_written.len();
    let raw_store: serde_json::Map<String, Value> = tally
        .by
        .iter()
        .map(|((verb, class), c)| (format!("{verb} {class}"), json!(c.micros)))
        .collect();
    drop(tally);

    let tl = timeline.lock().unwrap();
    let col = |i: usize| -> Vec<u32> {
        tl.iter()
            .map(|t| ([t.0, t.1, t.2, t.3][i] * 1000.0) as u32)
            .collect()
    };
    let measured_turns = committed(&ctx) - turns_before_measured;
    Ok(json!({
        "cell": {"agents": args.agents, "history": args.history,
                 "placement": if args.shared {"shared"} else {"disjoint"},
                 "idle_secs": args.idle_secs, "store_delay_ms": args.store_delay_ms, "store_ms_per_mib": args.store_ms_per_mib,
                 "store_threads": args.store_threads, "store_permits": args.store_permits,
                 "model_delay_ms": args.model_delay_ms, "sandbox_delay_ms": args.sandbox_delay_ms,
                 "agent_shards": shards.len(), "shards_written": shards_written},
        "ok": failures.is_empty(),
        "failures": failures,
        "committed_turns": {"by_phase": committed_by_phase, "measured_total": measured_turns},
        "turn_latency": latency,
        "non_fresh_outcomes": other,
        "phases": phases,
        "authority": authority,
        "schedulers": scheds,
        "retained": {"after_history": retained_after_history, "end": retained_end,
                     "final_head_bytes": {"min": head_bytes.iter().min(), "max": head_bytes.iter().max(),
                                          "mean": head_bytes.iter().sum::<u64>() as f64 / head_bytes.len().max(1) as f64}},
        "recovery": {
            "worker_b_start_ms": stats::round(worker_b_start_ms),
            "worker_c_start_ms": stats::round(worker_c_start_ms),
            "crashed_after_accept": crashed.load(Ordering::Relaxed),
            "readable_ms": summary(&col(0)),
            "diagnosed_ms": summary(&col(1)),
            "reconciled_ms": summary(&col(2)),
            "completed_ms": summary(&col(3)),
            "all_agents_ms": stats::round(recovery_all_ms),
        },
        "raw_us": {"turns": raw_turns, "authority": raw_authority,
                   "recovery": {"readable": col(0), "diagnosed": col(1), "reconciled": col(2), "completed": col(3)},
                   "store": raw_store},
        "verification": {
            "receipts_and_approval_match": receipts_ok,
            "runs_completed": completed_runs,
            "unresolved_outcomes": unresolved,
            "provider_sandbox_submissions": sandbox_subs.iter().map(|(_, n)| n).sum::<u64>(),
            "provider_model_submissions": model_subs.iter().map(|(_, n)| n).sum::<u64>(),
            "duplicate_submissions": dup_sandbox + dup_model,
            "provider_requests": ctx.provider.ledger.lock().unwrap().requests.clone(),
        },
    }))
}

fn committed(ctx: &Ctx) -> u64 {
    ctx.turns
        .lock()
        .unwrap()
        .fresh
        .iter()
        .filter(|((_, k), _)| !k.contains("inspect") && *k != "verify")
        .map(|(_, v)| v.len() as u64)
        .sum()
}
