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

pub trait Sandbox {
    fn execute(
        &mut self,
        call_id: &str,
        command: &str,
        stop: &mut dyn FnMut() -> bool,
    ) -> Result<(String, i32)>;
}

pub struct Driver<R, M> {
    pub runtime: R,
    pub model: M,
    sandbox: Option<Box<dyn Sandbox>>,
    max_requests: usize,
    timeout: Duration,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Step {
    Idle,
    Tool,
    Sandbox,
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
impl<R: Runtime, M: Model> Driver<R, M> {
    pub fn new(runtime: R, model: M, max_requests: usize, timeout: Duration) -> Self {
        Self {
            runtime,
            model,
            max_requests,
            timeout,
            sandbox: None,
        }
    }
    pub fn with_sandbox(mut self, sandbox: impl Sandbox + 'static) -> Self {
        self.sandbox = Some(Box::new(sandbox));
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
        let state = self.runtime.inspect()?;
        if state["version"] != 1 {
            return Err("unsupported agent inspection version".into());
        }
        let calls = state["calls"].as_array().ok_or("missing calls")?;
        let runs = state["runs"].as_array().ok_or("missing runs")?;
        let mut blocked = None;
        let Some((_, call)) = calls.iter().enumerate().find(|(index, c)| {
            let run = &c["run_id"];
            if c["status"] != "pending"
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
                if previous["kind"] == "model" {
                    dispatched += 1
                }
            }
            match c["kind"].as_str() {
                Some("tool") => true,
                Some("sandbox") if self.sandbox.is_none() => {
                    blocked = Some(Step::Blocked {
                        call_id: c["call_id"].as_str().unwrap_or_default().into(),
                        reason: "sandbox capability disabled",
                    });
                    false
                }
                Some("sandbox") => true,
                Some("model") => dispatched < self.max_requests,
                _ => false,
            }
        }) else {
            return Ok(blocked.unwrap_or(Step::Idle));
        };
        let id = call["call_id"].as_str().ok_or("missing call id")?;
        let run = call["run_id"].as_str().ok_or("missing run id")?;
        let Receipt::Fresh(claim) = send(&mut self.runtime, json!({"op":"claim","call_id":id}))?
        else {
            return Ok(Step::Idle);
        };
        if claim["claimed"] != true {
            return Ok(Step::Idle);
        }
        if claim["kind"] != call["kind"] || claim["call_id"] != id || claim["run_id"] != run {
            return Err("claim does not match selected call".into());
        }
        if claim["kind"] == "tool" {
            return Ok(Step::Tool);
        }
        if claim["kind"] == "model" && !claim["transcript"].is_array() {
            return Err("unexpected claim receipt".into());
        }
        let start = Instant::now();
        let runtime = &mut self.runtime;
        let timeout = self.timeout;
        let mut stopped = false;
        let mut stop = || {
            stopped = stopped
                || start.elapsed() >= timeout
                || runtime.inspect().map_or(true, |s| {
                    !s["calls"].as_array().is_some_and(|cs| {
                        cs.iter()
                            .any(|c| c["call_id"] == id && c["status"] == "started")
                    })
                });
            stopped
        };
        let unknown = || (json!({"op":"mark_unknown","call_id":id}), Step::Unknown);
        if stop() {
            return Ok(Step::Stopped);
        }
        let (cmd, outcome) = if claim["kind"] == "sandbox" {
            let command = claim["command"].as_str().ok_or("missing sandbox command")?;
            match self
                .sandbox
                .as_mut()
                .ok_or("sandbox unavailable")?
                .execute(id, command, &mut stop)
            {
                Ok((text, code)) if text.len() <= 4096 && u8::try_from(code).is_ok() => (
                    json!({"op":"sandbox_result","call_id":id,"text":text,"exit_code":code}),
                    Step::Sandbox,
                ),
                _ => unknown(),
            }
        } else {
            match self.model.complete(&claim["transcript"], &mut stop) {
                Ok(r) if self.sandbox.is_none() && r.tools.iter().any(|t| t["op"] == "exec") => (
                    json!({"op":"model_result","call_id":id,"text":"Run stopped because the requested sandbox capability is disabled.","tools":[]}),
                    Step::Model,
                ),
                Ok(r) => (
                    json!({"op":"model_result","call_id":id,"text":r.text,"tools":r.tools}),
                    Step::Model,
                ),
                Err(_) => unknown(),
            }
        };
        if stop() {
            if start.elapsed() >= timeout {
                send(runtime, unknown().0)?;
                return Ok(Step::Unknown);
            }
            return Ok(Step::Stopped);
        }
        match send(runtime, cmd)? {
            Receipt::Fresh(body) if body["accepted"] == false => Ok(Step::Stopped),
            Receipt::Fresh(body) if outcome == Step::Unknown && body["status"] == "unknown" => {
                Ok(outcome)
            }
            Receipt::Fresh(body) if body["accepted"] == true => Ok(outcome),
            Receipt::Fresh(_) => Err("unexpected completion receipt".into()),
            Receipt::Replayed => Ok(Step::Idle),
        }
    }
}

#[cfg(feature = "http-model")]
pub mod http;
