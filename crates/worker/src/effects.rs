use crate::Object;
use agent_driver::{Model, Reply, Result, Sandbox};
use regional_sandbox::{Daytona, Execution, Outcome};
use serde_json::{json, Value};
use std::{
    env,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::Duration,
};

pub struct Models {
    inner: Box<dyn Model>,
    pub shutdown: Arc<AtomicBool>,
}
impl Model for Models {
    fn complete(&mut self, t: &Value, stop: &mut dyn FnMut() -> bool) -> Result<Reply> {
        self.inner
            .complete(t, &mut || self.shutdown.load(Ordering::Acquire) || stop())
    }
}

pub enum Mode {
    Demo,
    #[cfg(feature = "http-model")]
    Http {
        endpoint: String,
        token: String,
        model: String,
    },
}
impl Mode {
    pub fn load() -> Result<Self> {
        match env::var("REGIONAL_MODEL").as_deref() {
            Ok("scripted") => Ok(Self::Demo),
            #[cfg(feature = "http-model")]
            Ok("http") => Ok(Self::Http {
                endpoint: setting("REGIONAL_MODEL_ENDPOINT")?,
                token: setting("REGIONAL_MODEL_TOKEN")?,
                model: setting("REGIONAL_MODEL_NAME")?,
            }),
            _ => Err(
                "set REGIONAL_MODEL=scripted or configure the http-model feature and provider"
                    .into(),
            ),
        }
    }
    pub fn model(&self, _sandbox_tools: bool) -> Result<Models> {
        Ok(Models {
            shutdown: Default::default(),
            inner: match self {
                Self::Demo => Box::new(agent_driver::Provider(
                    |t: &Value, stop: &mut dyn FnMut() -> bool| {
                        if stop() {
                            return Err("stopped".into());
                        }
                        let tools = if t.as_array().is_some_and(|a| a.len() == 1) {
                            match t[0]["text"].as_str() {
                                Some("demo:file") => vec![
                                    json!({"op":"write_file","path":"demo.txt","content":"hello"}),
                                    json!({"op":"read_file","path":"demo.txt"}),
                                ],
                                Some("demo:sandbox") => {
                                    vec![json!({"op":"exec","command":"echo hello"})]
                                }
                                Some("demo:approval") => vec![
                                    json!({"op":"request_approval","prompt":"Approve the demo deploy?"}),
                                ],
                                _ => vec![],
                            }
                        } else {
                            vec![]
                        };
                        Ok(Reply {
                            text: "Scripted reply".into(),
                            tools,
                        })
                    },
                )),
                #[cfg(feature = "http-model")]
                Self::Http {
                    endpoint,
                    token,
                    model,
                } => Box::new(
                    agent_driver::http::ChatModel::new(
                        endpoint,
                        token.clone(),
                        model.clone(),
                        1024,
                    )?
                    .with_sandbox_tools(_sandbox_tools),
                ),
            },
        })
    }
}
pub fn setting(key: &str) -> Result<String> {
    env::var(key).map_err(|_| format!("missing {key}"))
}
pub struct Remote {
    pub object: Object,
    pub tenant: String,
    pub service: Arc<Daytona>,
    pub shutdown: Arc<AtomicBool>,
}
fn ioerr<T: std::fmt::Debug>(e: T) -> String {
    format!("{e:?}")
}
impl Remote {
    fn record(&mut self, cmd: Value) -> Result<()> {
        let id = super::event_id()?;
        use agent_driver::{Receipt, Runtime};
        if matches!(self.object.send(&id,cmd)?, Receipt::Fresh(v) if v["accepted"]==true) {
            Ok(())
        } else {
            Err("ledger rejected transition".into())
        }
    }
    pub(super) fn reconcile(
        &mut self,
        id: &str,
        call: &Value,
        outcome: Outcome,
        logs: impl FnOnce(&str) -> Result<Vec<u8>>,
    ) -> Result<bool> {
        let (handle, exit) = match outcome {
            Outcome::Unknown => return Ok(false),
            Outcome::Running(handle) => (handle, None),
            Outcome::Finished {
                command_id,
                exit_code,
            } => (command_id, Some(exit_code)),
        };
        match call["command_id"].as_str() {
            Some(saved) if saved != handle => return Ok(false),
            None => self.record(json!({"op":"sandbox_handle","call_id":id,"command_id":handle}))?,
            _ => {}
        }
        let Some(exit) = exit else {
            return Ok(false);
        };
        let (text, code) = command_result(&logs(&handle)?, exit)?;
        self.record(json!({"op":"resolve_sandbox","call_id":id,"text":text,"exit_code":code,
            "actor":"regional-worker","reason":"Verified the sole command in the dedicated provider session and retrieved its exit code and logs."}))?;
        Ok(true)
    }

    pub fn cleanup(
        &mut self,
        id: &str,
        e: &Execution,
        call: &Value,
        cancelled: bool,
        retries: &super::CleanupRetries,
    ) -> Result<()> {
        if e.tenant != self.tenant {
            return Err("execution tenant mismatch".into());
        }
        // A just-issued allocation can appear after a 404. Retain its ledger
        // marker for operator inspection and provider TTL in that case.
        if self.service.absent(e).map_err(ioerr)? {
            if !call["sandbox_id"].is_string() && !retries.observation_expired(&self.object.key, id)
            {
                return Err("allocation outcome unknown; retain identity through TTL".into());
            }
        } else {
            if !cancelled && call["status"] == "unknown" && call["sandbox_id"].is_string() {
                let outcome = self.service.lookup(e).map_err(ioerr)?;
                let service = self.service.clone();
                let recovered = self.reconcile(id, call, outcome, |handle| {
                    service.logs(e, handle).map_err(ioerr)
                })?;
                if !recovered && !retries.observation_expired(&self.object.key, id) {
                    return Err(
                        "submission unresolved; recheck dedicated session before TTL".into(),
                    );
                }
            }
            self.service.cleanup(e).map_err(ioerr)?;
        }
        if !self.service.absent(e).map_err(ioerr)? {
            return Err("deletion unconfirmed".into());
        }
        self.record(json!({"op":"sandbox_cleaned","call_id":id}))
    }
}
impl Sandbox for Remote {
    fn execute(
        &mut self,
        id: &str,
        cmd: &str,
        stop: &mut dyn FnMut() -> bool,
    ) -> Result<(String, i32)> {
        use agent_driver::Runtime;
        let mut state = self.object.inspect()?;
        let inputs = match regional_sandbox::Workspace::new(
            serde_json::from_value(state["files"].take()).map_err(ioerr)?,
        ) {
            Ok(inputs) => inputs,
            Err(err) => return Ok((format!("Sandbox workspace rejected before allocation: {err:?}. Check logical file paths, count and byte limits."), 126)),
        };
        let e = match self.service.plan(&self.tenant) {
            Ok(e) => e,
            Err(regional_sandbox::Error::Denied) => {
                return Ok(("Tenant sandbox capability disabled".into(), 126))
            }
            Err(x) => return Err(ioerr(x)),
        };
        let shutdown = self.shutdown.clone();
        let check = |s: &mut dyn FnMut() -> bool| {
            if shutdown.load(Ordering::Acquire) || s() {
                Err("stopped".to_string())
            } else {
                Ok(())
            }
        };
        check(stop)?;
        self.record(json!({"op":"sandbox_plan","call_id":id,"execution":e}))?;
        check(stop)?;
        self.service.allocate(&e).map_err(ioerr)?;
        let prepared = loop {
            check(stop)?;
            if let Some(p) = self.service.prepare(&e).map_err(ioerr)? {
                break p;
            }
            thread::sleep(Duration::from_millis(300));
        };
        self.record(
            json!({"op":"sandbox_submit_attempt","call_id":id,"sandbox_id":prepared.sandbox_id()}),
        )?;
        check(stop)?;
        let handle = self
            .service
            .submit_workspace(prepared, cmd, &inputs, &Default::default())
            .map_err(ioerr)?;
        self.record(json!({"op":"sandbox_handle","call_id":id,"command_id":handle}))?;
        loop {
            check(stop)?;
            match self.service.lookup(&e).map_err(ioerr)? {
                Outcome::Running(h) if h == handle => thread::sleep(Duration::from_millis(300)),
                Outcome::Finished {
                    command_id,
                    exit_code,
                } if command_id == handle => {
                    let bytes = self.service.logs(&e, &handle).map_err(ioerr)?;
                    return command_result(&bytes, exit_code);
                }
                _ => return Err("uncertain command identity".into()),
            }
        }
    }
}

fn command_result(bytes: &[u8], exit_code: i64) -> Result<(String, i32)> {
    let text = String::from_utf8_lossy(bytes);
    let mut end = text.len().min(4096);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    Ok((
        text[..end].into(),
        u8::try_from(exit_code).map_err(ioerr)?.into(),
    ))
}
