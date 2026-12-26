//! Synchronous effect driver for one regional agent object.
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

pub type Result<T> = std::result::Result<T, String>;

/// Only map a newly published, non-replayed commit to Fresh.
pub enum Receipt {
    Fresh(Value),
    Replayed,
}
pub trait Runtime {
    fn inspect(&mut self) -> Result<Value>;
    fn send(&mut self, event_id: &str, command: Value) -> Result<Receipt>;
}

pub struct Local<I, S>(pub I, pub S);
impl<I, S> Runtime for Local<I, S>
where
    I: FnMut() -> Result<Value>,
    S: FnMut(&str, Value) -> Result<Receipt>,
{
    fn inspect(&mut self) -> Result<Value> {
        (self.0)()
    }
    fn send(&mut self, id: &str, cmd: Value) -> Result<Receipt> {
        (self.1)(id, cmd)
    }
}

#[derive(Debug, Clone)]
pub struct Reply {
    pub text: String,
    pub tools: Vec<Value>,
}
/// Provider adapters must disable automatic retries, enforce their output/cost
/// cap before submission, and poll stop while awaiting the response.
pub trait Model {
    fn complete(&mut self, transcript: &Value, stop: &mut dyn FnMut() -> bool) -> Result<Reply>;
}

/// A configurable provider transport. Configure credentials, endpoint and
/// per-request token/cost limits in the supplied closure.
pub struct Provider<F>(pub F);
impl<F> Model for Provider<F>
where
    F: FnMut(&Value, &mut dyn FnMut() -> bool) -> Result<Reply>,
{
    fn complete(&mut self, input: &Value, stop: &mut dyn FnMut() -> bool) -> Result<Reply> {
        (self.0)(input, stop)
    }
}
pub struct Scripted(VecDeque<Reply>);
impl Scripted {
    pub fn new(script: Vec<Reply>) -> Result<Self> {
        if script.len() > 256 {
            return Err("script exceeds 256 responses".into());
        }
        Ok(Self(script.into()))
    }
}
impl Model for Scripted {
    fn complete(&mut self, _: &Value, stop: &mut dyn FnMut() -> bool) -> Result<Reply> {
        if stop() {
            return Err("stopped".into());
        }
        self.0.pop_front().ok_or_else(|| "script exhausted".into())
    }
}

/// A synchronous GitHub capability. The adapter must bound blocking time
/// externally and avoid retrying ambiguous effects.
pub trait GithubTool {
    fn execute(&mut self, run_id: &str, call_id: &str, tool: &Value) -> Result<Value>;
}

const MAX_GITHUB_CALLS: usize = 16;

fn is_github_tool(tool: &Value) -> bool {
    matches!(
        tool["op"].as_str(),
        Some(
            "github_read_file"
                | "github_checks"
                | "github_create_branch"
                | "github_write_file"
                | "github_open_pr"
        )
    )
}

fn valid_github_result(result: &Value) -> bool {
    fn fits_depth(value: &Value, remaining: usize) -> bool {
        let Some(child_depth) = remaining.checked_sub(1) else {
            return false;
        };
        match value {
            Value::Array(items) => items.iter().all(|item| fits_depth(item, child_depth)),
            Value::Object(fields) => fields.values().all(|item| fits_depth(item, child_depth)),
            _ => true,
        }
    }

    fits_depth(result, 32) && serde_json::to_vec(result).is_ok_and(|bytes| bytes.len() <= 16 * 1024)
}

pub trait Sandbox {
    fn execute(
        &mut self,
        call_id: &str,
        command: &str,
        stop: &mut dyn FnMut() -> bool,
    ) -> Result<(String, i32)>;
}

/// An offline shell returns a patch derived from the inspected workspace.
pub struct ShellResult {
    pub text: String,
    pub exit_code: u8,
    pub base_digest: String,
    pub changes: std::collections::BTreeMap<String, Option<String>>,
}
pub struct TreeResult {
    pub digest: String,
    pub result: Value,
}

pub trait WorkspaceShell {
    /// Only runners that identify their deployed profile can claim a typed job.
    fn execution_profile(&self) -> Option<&str> {
        None
    }

    fn supports_tree(&self) -> bool {
        false
    }

    /// Longest time one command may take, including starting and stopping it.
    /// Anything over 30 seconds makes the driver renew its lease meanwhile.
    fn command_limit(&self) -> Duration {
        Duration::from_secs(30)
    }
    fn tree_tool(
        &mut self,
        _tool: &Value,
        _digest: &str,
        _stop: &mut dyn FnMut() -> bool,
    ) -> Result<TreeResult> {
        Err("tree workspace unavailable".into())
    }
    /// Stable SHA-256 of the deployed offline execution environment.
    fn image_digest(&self) -> &str;
    /// Verify the mounted files against base_digest before starting the guest.
    fn execute(
        &mut self,
        command: &str,
        files: &Value,
        base_digest: &str,
        stop: &mut dyn FnMut() -> bool,
    ) -> Result<ShellResult>;
}

enum Executor {
    Remote(Box<dyn Sandbox>),
    Workspace(Box<dyn WorkspaceShell>),
}

pub struct Driver<R, M> {
    pub runtime: R,
    pub model: M,
    sandbox: Option<Executor>,
    github: Option<Box<dyn GithubTool>>,
    max_requests: usize,
    max_sandbox_calls: usize,
    timeout: Duration,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Step {
    Idle,
    Tool,
    Sandbox,
    Github,
    Model,
    Unknown,
    Stopped,
    Blocked {
        call_id: String,
        reason: &'static str,
    },
}
fn send(r: &mut impl Runtime, cmd: Value) -> Result<Receipt> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| e.to_string())?;
    let id = u128::from_be_bytes(bytes);
    r.send(&format!("{id:032x}"), cmd)
}
// The runtime transitions only started calls and returns the actual status.
fn uncertain(runtime: &mut impl Runtime, id: &str, reason: &str) -> Result<Step> {
    let receipt = send(
        runtime,
        json!({"op":"operator_mark_unknown","call_id":id,
        "actor":"driver","reason":reason}),
    )
    .map_err(|e| format!("{reason}: {e}"))?;
    let Receipt::Fresh(body) = receipt else {
        return Err(format!("{reason}: ambiguous unknown receipt"));
    };
    match (body["accepted"].as_bool(), body["status"].as_str()) {
        (Some(true), Some("unknown")) => Ok(Step::Unknown),
        // Already unknown: a cancellation (which turns started calls unknown)
        // stays a stop; any other earlier transition stays unknown.
        (Some(false), Some("unknown")) => Ok(if run_cancelled(runtime, id) {
            Step::Stopped
        } else {
            Step::Unknown
        }),
        (Some(false), Some("cancelled")) => Ok(Step::Stopped),
        (Some(false), Some("completed")) => Ok(Step::Idle),
        _ => Err(format!("{reason}: unexpected unknown receipt")),
    }
}
fn run_cancelled(runtime: &mut impl Runtime, id: &str) -> bool {
    let Ok(state) = runtime.inspect() else {
        return false;
    };
    let find = |key: &str, field: &str, value: &str| {
        state[key]
            .as_array()?
            .iter()
            .find(|v| v[field] == value)
            .cloned()
    };
    find("calls", "call_id", id)
        .and_then(|c| find("runs", "run_id", c["run_id"].as_str()?))
        .is_some_and(|r| r["status"] == "cancelled")
}

/// The owner's lease lasts 35 seconds. Leave room for clock rounding and a
/// slow reply before assuming that it might have expired.
const LEASE_CERTAIN: Duration = Duration::from_secs(33);
const RENEW_EVERY: Duration = Duration::from_secs(15);
/// A command this short finishes within its first lease.
const UNRENEWED: Duration = Duration::from_secs(30);

fn unix_seconds() -> Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|t| t.as_secs())
        .map_err(|e| e.to_string())
}

fn renewal(id: &str, attempt: &Value, now: u64) -> Value {
    json!({"op":"offline_renew","call_id":id,"attempt":attempt,"now":now})
}

enum Interrupt {
    Cancelled,
    Completed,
    Uncertain(&'static str),
}
impl Interrupt {
    fn finish(self, runtime: &mut impl Runtime, id: &str) -> Result<Step> {
        match self {
            Self::Cancelled => Ok(Step::Stopped),
            Self::Completed => Ok(Step::Idle),
            Self::Uncertain(reason) => uncertain(runtime, id, reason),
        }
    }
}
impl<R: Runtime, M: Model> Driver<R, M> {
    pub fn new(runtime: R, model: M, max_requests: usize, timeout: Duration) -> Self {
        Self {
            runtime,
            model,
            max_requests,
            max_sandbox_calls: 4,
            timeout,
            sandbox: None,
            github: None,
        }
    }
    /// Limit sandbox executions per run, counting the persisted call ledger.
    pub fn with_sandbox_budget(mut self, limit: usize) -> Self {
        self.max_sandbox_calls = limit;
        self
    }
    pub fn with_sandbox(mut self, sandbox: impl Sandbox + 'static) -> Self {
        self.sandbox = Some(Executor::Remote(Box::new(sandbox)));
        self
    }
    pub fn with_github(mut self, adapter: impl GithubTool + 'static) -> Self {
        self.github = Some(Box::new(adapter));
        self
    }
    pub fn with_workspace_shell(mut self, shell: impl WorkspaceShell + 'static) -> Self {
        self.sandbox = Some(Executor::Workspace(Box::new(shell)));
        self
    }
    pub fn mark_unknown(&mut self, id: &str) -> Result<Receipt> {
        send(&mut self.runtime, json!({"op":"mark_unknown","call_id":id}))
    }
    pub fn resolve(&mut self, id: &str, actor: &str, reason: &str, r: Reply) -> Result<Receipt> {
        send(
            &mut self.runtime,
            json!({"op":"resolve","call_id":id,"actor":actor,"reason":reason,"text":r.text,"tools":r.tools}),
        )
    }
    pub fn resolve_sandbox(
        &mut self,
        id: &str,
        actor: &str,
        reason: &str,
        text: &str,
        exit_code: i32,
    ) -> Result<Receipt> {
        send(
            &mut self.runtime,
            json!({"op":"resolve_sandbox","call_id":id,"actor":actor,"reason":reason,"text":text,"exit_code":exit_code}),
        )
    }
    pub fn start(&mut self, run: &str, prompt: &str) -> Result<Receipt> {
        send(
            &mut self.runtime,
            json!({"op":"start","run_id":run,"prompt":prompt}),
        )
    }
    pub fn cancel(&mut self, run: &str) -> Result<Receipt> {
        send(&mut self.runtime, json!({"op":"cancel","run_id":run}))
    }
    /// Execute at most one pending call. Inspect again after an I/O error.
    pub fn step(&mut self) -> Result<Step> {
        self.step_selected(None)
    }

    /// Continue an admitted run with one host file operation. All external
    /// effects and other runs remain pending for ordinary scheduler admission.
    pub fn step_host_tool(&mut self, run_id: &str) -> Result<Step> {
        self.step_selected(Some(run_id))
    }

    // An ambiguous reply is safe to leave alone. Either the result was
    // published or the durable alarm will make the next decision.
    fn step_offline(&mut self, call: &Value, state: &Value) -> Result<Step> {
        let id = call["call_id"].as_str().ok_or("missing call id")?;
        let previous = call["offline"]["attempt"].as_u64().unwrap_or(0);
        let Some(Executor::Workspace(shell)) = &mut self.sandbox else {
            return Err("missing offline grant".into());
        };
        let image = shell.image_digest();
        let limit = shell.command_limit();
        let mut held = Instant::now();
        let now = unix_seconds()?;
        let runtime = &mut self.runtime;
        let root = &state["workspace"];
        let mut request = json!({"op":"offline_claim",
            "call_id":id, "previous_attempt":previous,"image_digest":image,"now":now});
        if let Some(job) = call.get("job") {
            request["profile"] = job["profile"].clone();
        }
        if !root.is_null() {
            request["base"] = root.clone();
        }
        let Receipt::Fresh(claim) = send(runtime, request)? else {
            return Ok(Step::Idle);
        };
        if claim["claimed"] == false {
            return Ok(if claim["status"] == "cancelled" {
                Step::Stopped
            } else {
                Step::Idle
            });
        }
        let pin = &claim["offline"];
        if claim["claimed"] != true
            || claim["kind"] != "sandbox"
            || claim["call_id"] != id
            || claim["run_id"] != call["run_id"]
            || claim["command"] != call["tool"]["command"]
            || &pin["base"] != root
            || pin["attempt"] != previous + 1
            || pin["image_digest"] != image
        {
            return Err("offline claim does not match selected call".into());
        }
        let base = pin["base_digest"]
            .as_str()
            .ok_or("missing workspace digest")?;
        let command = claim["command"].as_str().ok_or("missing command")?;
        let start = Instant::now();
        let deadline = self.timeout.max(limit);
        let mut stopped = false;
        let mut stop = || {
            stopped = stopped || start.elapsed() >= deadline;
            if stopped {
                return true;
            }
            match runtime.inspect() {
                // Renewals move the expiry. The attempt number identifies the claim.
                Ok(view) => {
                    stopped = view["version"] != 1
                        || !view["calls"].as_array().is_some_and(|calls| {
                            calls.iter().any(|c| {
                                c["call_id"] == id
                                    && c["status"] == "started"
                                    && c["offline"]["attempt"] == pin["attempt"]
                            })
                        });
                }
                // A long command can outlast a server restart. Its result is
                // fenced either way, so carry on while the lease is certain.
                Err(_) => stopped = limit <= UNRENEWED,
            }
            if !stopped && limit > UNRENEWED && held.elapsed() >= RENEW_EVERY {
                let sent = Instant::now();
                stopped = match unix_seconds()
                    .and_then(|now| send(runtime, renewal(id, &pin["attempt"], now)))
                {
                    Ok(Receipt::Fresh(reply)) if reply["renewed"] == true => {
                        held = sent;
                        false
                    }
                    Ok(Receipt::Fresh(_)) => true,
                    _ => false,
                };
            }
            // Stop before the owner can hand the call to another worker.
            stopped = stopped || held.elapsed() >= LEASE_CERTAIN;
            stopped
        };
        if stop() {
            return Ok(Step::Stopped);
        }
        let cmd = if root.is_object() {
            if root["digest"] != base {
                return Err("tree claim digest mismatch".into());
            }
            let result = shell.tree_tool(&call["tool"], base, &mut stop)?;
            json!({"op":"tree_result","call_id":id,"attempt":pin["attempt"],"base":root,
                "digest":result.digest,"result":result.result})
        } else {
            let result = shell.execute(command, &state["files"], base, &mut stop)?;
            if result.base_digest != base {
                return Err("offline result came from the wrong workspace".into());
            }
            json!({"op":"workspace_result","call_id":id,"attempt":pin["attempt"],
                "base_digest":base,"text":result.text,"exit_code":result.exit_code,"changes":result.changes})
        };
        if stop() {
            return Ok(Step::Stopped);
        }
        match send(runtime, cmd)? {
            Receipt::Fresh(body) if body["accepted"] == true => Ok(Step::Sandbox),
            _ => Ok(Step::Idle),
        }
    }

    fn step_selected(&mut self, host_run: Option<&str>) -> Result<Step> {
        let state = self.runtime.inspect()?;
        if state["version"] != 1 {
            return Err("unsupported agent inspection version".into());
        }
        let calls = state["calls"].as_array().ok_or("missing calls")?;
        let runs = state["runs"].as_array().ok_or("missing runs")?;
        let tree = &state["workspace"];
        let tree_blocked = tree.is_object()
            && !matches!(&self.sandbox, Some(Executor::Workspace(s)) if s.supports_tree());
        let mut blocked = None;
        let Some((_, call)) = calls.iter().enumerate().find(|(index, c)| {
            let run = &c["run_id"];
            if host_run.is_some_and(|id| run != id || c["kind"] != "tool")
                || c["status"] != "pending"
                || !runs
                    .iter()
                    .any(|r| &r["run_id"] == run && r["status"] == "active")
            {
                return false;
            }
            let mut dispatched = 0;
            for previous in calls[..*index].iter().filter(|p| &p["run_id"] == run) {
                if previous["status"] != "completed" {
                    return false;
                }
                if previous["kind"] == c["kind"] {
                    dispatched += 1
                }
            }
            // Check the pinned executor before applying this worker's budgets.
            // A different image is a placement miss, even with a zero budget.
            if let Some(job) = c.get("job") {
                let Some(Executor::Workspace(shell)) = &self.sandbox else {
                    return false;
                };
                if tree_blocked
                    || shell
                        .execution_profile()
                        .is_none_or(|p| job["profile"] != p)
                    || job["image_digest"]
                        .as_str()
                        .is_some_and(|pin| pin != shell.image_digest())
                {
                    return false;
                }
            }
            let offline = c["offline"].is_object();
            if offline
                && matches!(&self.sandbox, Some(Executor::Workspace(s))
                if c["offline"]["image_digest"] != s.image_digest())
            {
                return false;
            }
            let (limit, exhausted) = match c["kind"].as_str() {
                Some("sandbox")
                    if offline && !matches!(self.sandbox, Some(Executor::Workspace(_))) =>
                {
                    (0, "offline capability disabled")
                }
                Some("tool" | "sandbox") if tree_blocked => (0, "tree workspace unavailable"),
                Some("tool") => return true,
                Some("sandbox") if self.sandbox.is_none() => (0, "sandbox capability disabled"),
                Some("github") if self.github.is_none() => (0, "github capability disabled"),
                Some("model") => (self.max_requests, "model request budget exhausted"),
                Some("sandbox") => (self.max_sandbox_calls, "sandbox call budget exhausted"),
                Some("github") => (MAX_GITHUB_CALLS, "github call budget exhausted"),
                _ => return false,
            };
            if dispatched < limit {
                return true;
            }
            blocked = Some(Step::Blocked {
                call_id: c["call_id"].as_str().unwrap_or_default().into(),
                reason: exhausted,
            });
            false
        }) else {
            return Ok(blocked.unwrap_or(Step::Idle));
        };
        let id = call["call_id"].as_str().ok_or("missing call id")?;
        let run = call["run_id"].as_str().ok_or("missing run id")?;
        // Native tools have no external effects. Concurrent workers may prepare
        // the same edit, but only a pending call on this exact root can publish.
        if tree.is_object() && call["kind"] == "tool" {
            let Some(Executor::Workspace(shell)) = &mut self.sandbox else {
                return Err("tree workspace unavailable".into());
            };
            let digest = tree["digest"].as_str().ok_or("missing tree digest")?;
            let result = shell.tree_tool(&call["tool"], digest, &mut || false)?;
            let cmd = json!({"op":"tree_result","call_id":id,"base":tree,"digest":result.digest,"result":result.result});
            return match send(&mut self.runtime, cmd)? {
                Receipt::Fresh(body) if body["accepted"] == true => Ok(Step::Tool),
                _ => Ok(Step::Idle),
            };
        }
        if call["kind"] == "sandbox" && matches!(self.sandbox, Some(Executor::Workspace(_))) {
            return self.step_offline(call, &state);
        }
        // Until a fresh receipt confirms this worker owns the claim, another
        // worker may hold it: never dispatch and never mark it unknown.
        let claim = match send(&mut self.runtime, json!({"op":"claim","call_id":id}))? {
            Receipt::Replayed => return Ok(Step::Idle),
            Receipt::Fresh(body) if body["claimed"] == false => return Ok(Step::Idle),
            Receipt::Fresh(body) if body["claimed"] == true => body,
            Receipt::Fresh(_) => return Err("unexpected claim receipt".into()),
        };
        if claim["kind"] != call["kind"] || claim["call_id"] != id || claim["run_id"] != run {
            return Err("claim does not match selected call".into());
        }
        if claim["kind"] == "github" && call.get("tool").is_some_and(|tool| tool != &claim["tool"])
        {
            return Err("github claim tool does not match selected call".into());
        }
        if claim["kind"] == "tool" {
            return Ok(Step::Tool);
        }
        if claim["kind"] == "model" && !claim["transcript"].is_array() {
            return uncertain(&mut self.runtime, id, "unexpected claim receipt");
        }
        let start = Instant::now();
        let runtime = &mut self.runtime;
        let timeout = self.timeout;
        let mut interruption = None;
        let mut stop = || {
            if interruption.is_none() {
                interruption = if start.elapsed() >= timeout {
                    Some(Interrupt::Uncertain("dispatch deadline exceeded"))
                } else {
                    let state = runtime.inspect().ok();
                    let state = state.as_ref().filter(|s| s["version"] == 1);
                    let lookup = |key: &str, field: &str, value: &str| {
                        state?[key].as_array()?.iter().find(|v| v[field] == value)?["status"]
                            .as_str()
                    };
                    match (
                        lookup("runs", "run_id", run),
                        lookup("calls", "call_id", id),
                    ) {
                        (_, Some("completed")) => Some(Interrupt::Completed),
                        (Some("cancelled"), _) | (_, Some("cancelled")) => {
                            Some(Interrupt::Cancelled)
                        }
                        (Some("active"), Some("started")) if start.elapsed() < timeout => None,
                        _ => Some(Interrupt::Uncertain("cannot confirm active claim")),
                    }
                };
            }
            interruption.is_some()
        };
        if stop() {
            return interruption.unwrap().finish(runtime, id);
        }
        let result = if claim["kind"] == "sandbox" {
            let (Some(command), Some(sandbox)) = (claim["command"].as_str(), self.sandbox.as_mut())
            else {
                return uncertain(runtime, id, "missing sandbox command or capability");
            };
            match sandbox {
                Executor::Workspace(_) => {
                    return Err("offline dispatch requires an offline claim".into())
                }
                Executor::Remote(sandbox) => match sandbox.execute(id, command, &mut stop) {
                    Ok((text, code)) if text.len() <= 4096 && u8::try_from(code).is_ok() => Ok((
                        json!({"op":"sandbox_result","call_id":id,"text":text,"exit_code":code}),
                        Step::Sandbox,
                    )),
                    Ok(_) => Err("invalid sandbox result"),
                    Err(_) => Err("sandbox execution failed"),
                },
            }
        } else if claim["kind"] == "github" {
            let tool = &claim["tool"];
            let Some(adapter) = self.github.as_mut().filter(|_| is_github_tool(tool)) else {
                return uncertain(runtime, id, "invalid github claim or missing capability");
            };
            match adapter.execute(run, id, tool) {
                Ok(result) if valid_github_result(&result) => Ok((
                    json!({"op":"github_result","call_id":id,"result":result}),
                    Step::Github,
                )),
                Ok(_) => Err("invalid github result"),
                Err(_) => Err("github execution failed"),
            }
        } else {
            match self.model.complete(&claim["transcript"], &mut stop) {
                Ok(r) if self.sandbox.is_none() && r.tools.iter().any(|t| t["op"] == "exec") => {
                    Ok((
                        json!({"op":"model_result","call_id":id,"text":"Run stopped because the requested sandbox capability is disabled.","tools":[]}),
                        Step::Model,
                    ))
                }
                Ok(r) if self.github.is_none() && r.tools.iter().any(is_github_tool) => Ok((
                    json!({"op":"model_result","call_id":id,"text":"Run stopped because the requested GitHub capability is disabled.","tools":[]}),
                    Step::Model,
                )),
                Ok(r) => Ok((
                    json!({"op":"model_result","call_id":id,"text":r.text,"tools":r.tools}),
                    Step::Model,
                )),
                Err(_) => Err("model request failed"),
            }
        };
        if stop() {
            return interruption.unwrap().finish(runtime, id);
        }
        let (cmd, outcome) = match result {
            Ok(result) => result,
            Err(reason) => return uncertain(runtime, id, reason),
        };
        match send(runtime, cmd) {
            Ok(Receipt::Fresh(body)) if body["accepted"] == true => Ok(outcome),
            _ => uncertain(runtime, id, "result rejected or publication unconfirmed"),
        }
    }
}

#[cfg(feature = "http-model")]
pub mod http;
