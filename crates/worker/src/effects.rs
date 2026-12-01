use crate::Object;
use agent_driver::{Model, Reply, Result, Sandbox};
use regional_sandbox::{Daytona, Execution, Outcome};
use serde_json::{json, Value};
use std::{env, sync::Arc, thread, time::Duration};

pub struct Models(pub Box<dyn Model>);
impl Model for Models {
    fn complete(&mut self, t: &Value, stop: &mut dyn FnMut() -> bool) -> Result<Reply> {
        self.0.complete(t, stop)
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
    pub fn model(&self) -> Result<Models> {
        Ok(Models(match self {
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
            } => Box::new(agent_driver::http::ChatModel::new(
                endpoint,
                token.clone(),
                model.clone(),
                1024,
            )?),
        }))
    }
}
pub fn setting(key: &str) -> Result<String> {
    env::var(key).map_err(|_| format!("missing {key}"))
}
pub struct Remote {
    pub object: Object,
    pub tenant: String,
    pub service: Arc<Daytona>,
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
    pub fn cleanup(&mut self, id: &str, e: &Execution, allocated: bool) -> Result<()> {
        if e.tenant != self.tenant {
            return Err("execution tenant mismatch".into());
        }
        // A just-issued allocation can appear after a 404. Retain its ledger
        // marker for operator inspection and provider TTL in that case.
        if self.service.absent(e).map_err(ioerr)? {
            if !allocated {
                return Err("allocation outcome unknown; retain identity through TTL".into());
            }
        } else {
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
        let e = match self.service.plan(&self.tenant) {
            Ok(e) => e,
            Err(regional_sandbox::Error::Denied) => {
                return Ok(("Tenant sandbox capability disabled".into(), 126))
            }
            Err(x) => return Err(ioerr(x)),
        };
        let check = |s: &mut dyn FnMut() -> bool| {
            if s() {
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
        let handle = self.service.submit(prepared, cmd).map_err(ioerr)?;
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
                    let text = String::from_utf8_lossy(&bytes);
                    let mut end = text.len().min(4096);
                    while !text.is_char_boundary(end) {
                        end -= 1
                    }
                    return Ok((
                        text[..end].into(),
                        u8::try_from(exit_code).map_err(ioerr)?.into(),
                    ));
                }
                _ => return Err("uncertain command identity".into()),
            }
        }
    }
}
