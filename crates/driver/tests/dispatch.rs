use agent_driver::*;
use serde_json::{json, Value};
use std::{cell::Cell, collections::HashSet, rc::Rc, time::Duration};

struct Fake {
    state: Value,
    mode: &'static str,
    ids: HashSet<String>,
    cancelled: Rc<Cell<bool>>,
}
impl Fake {
    fn new(mode: &'static str) -> Self {
        Self {
            mode,
            state: json!({"version":1,"runs":[{"run_id":"r","status":"active"}],"calls":[{"call_id":"r:1","run_id":"r","kind":"model","status":"pending"}]}),
            ids: HashSet::new(),
            cancelled: Rc::default(),
        }
    }
}
impl Runtime for Fake {
    fn inspect(&mut self) -> Result<Value> {
        if self.cancelled.get() {
            self.state["calls"][0]["status"] = json!("cancelled")
        }
        Ok(self.state.clone())
    }
    fn send(&mut self, id: &str, cmd: Value) -> Result<Receipt> {
        assert!(self.ids.insert(id.into()));
        match cmd["op"].as_str().unwrap() {
            "claim" => {
                self.state["calls"][0]["status"] = json!("started");
                match self.mode {
                    "lost" => Err("claim committed then connection closed".into()),
                    "replay" => Ok(Receipt::Replayed),
                    _ => Ok(Receipt::Fresh(
                        json!({"claimed":true,"kind":"model","call_id":"r:1","run_id":"r","transcript":[]}),
                    )),
                }
            }
            "model_result" => {
                self.state["reply"] = cmd;
                self.state["calls"][0]["status"] = json!("completed");
                Ok(Receipt::Fresh(json!({"accepted":true})))
            }
            _ => panic!("unexpected command {cmd}"),
        }
    }
}

#[test]
fn lost_or_replayed_claim_never_dispatches_even_after_restart() {
    for mode in ["lost", "replay"] {
        let unused = || {
            Provider(|_: &Value, _: &mut dyn FnMut() -> bool| -> Result<Reply> {
                panic!("duplicate dispatch")
            })
        };
        let mut d = Driver::new(Fake::new(mode), unused(), 3, Duration::from_secs(1));
        let result = d.step();
        if mode == "lost" {
            assert!(result.is_err())
        } else {
            assert_eq!(result.unwrap(), Step::Idle)
        }
        let mut recovered = Driver::new(d.runtime, unused(), 3, Duration::from_secs(1));
        assert_eq!(recovered.step().unwrap(), Step::Idle);
        assert_eq!(recovered.runtime.ids.len(), 1);
    }
}
#[test]
fn provider_finishing_after_cancellation_cannot_publish_reply() {
    let rt = Fake::new("ok");
    let cancelled = rt.cancelled.clone();
    let model = Provider(move |_: &Value, _: &mut dyn FnMut() -> bool| {
        cancelled.set(true);
        Ok(Reply {
            text: "late".into(),
            tools: vec![],
        })
    });
    let mut d = Driver::new(rt, model, 1, Duration::from_secs(2));
    assert_eq!(d.step().unwrap(), Step::Stopped);
    assert_eq!(d.runtime.ids.len(), 1);
}

#[test]
fn persisted_calls_limit_new_driver() {
    let model = || {
        Scripted::new(vec![Reply {
            text: "done".into(),
            tools: vec![],
        }])
        .unwrap()
    };
    let mut d = Driver::new(Fake::new("ok"), model(), 1, Duration::from_secs(1));
    assert_eq!(d.step().unwrap(), Step::Model);
    d.runtime.state["calls"]
        .as_array_mut()
        .unwrap()
        .push(json!({"call_id":"r:2","run_id":"r","kind":"model","status":"pending"}));
    let mut restarted = Driver::new(d.runtime, model(), 1, Duration::from_secs(1));
    assert_eq!(restarted.step().unwrap(), Step::Idle);
    assert_eq!(restarted.runtime.ids.len(), 2);
}

#[test]
fn sandbox_requires_capability_before_claim() {
    let mut rt = Fake::new("ok");
    rt.state["calls"][0]["kind"] = json!("sandbox");
    let mut d = Driver::new(
        rt,
        Scripted::new(vec![]).unwrap(),
        1,
        Duration::from_secs(1),
    );
    assert!(matches!(
        d.step().unwrap(),
        Step::Blocked {
            reason: "sandbox capability disabled",
            ..
        }
    ));
    assert!(d.runtime.ids.is_empty());
}

#[test]
fn denied_model_tool_finishes_without_enqueuing_sandbox() {
    let script = Scripted::new(vec![Reply {
        text: "run it".into(),
        tools: vec![json!({"op":"exec","command":"example"})],
    }])
    .unwrap();
    let mut d = Driver::new(Fake::new("ok"), script, 1, Duration::from_secs(1));
    assert_eq!(d.step().unwrap(), Step::Model);
    assert_eq!(d.runtime.state["reply"]["tools"], json!([]));
    assert!(d.runtime.state["reply"]["text"]
        .as_str()
        .unwrap()
        .contains("disabled"));
    assert_eq!(d.step().unwrap(), Step::Idle);
}
