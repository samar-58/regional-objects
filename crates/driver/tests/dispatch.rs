use agent_driver::*;
use serde_json::{json, Value};
use std::{cell::Cell, collections::HashSet, rc::Rc, time::Duration};

/// Mirrors the agent state machine: cancel turns started calls unknown,
/// results apply only to started calls, and operator_mark_unknown only
/// transitions started calls and otherwise reports the actual status.
struct Fake {
    state: Value,
    claim: &'static str,
    result: &'static str,
    ids: HashSet<String>,
    ops: Vec<Value>,
    inspects: usize,
    failing_inspects: Vec<usize>,
    cancel: Rc<Cell<bool>>,
    cancel_before: Option<&'static str>,
}
impl Fake {
    fn new(claim: &'static str) -> Self {
        Self {
            claim,
            result: "ok",
            state: json!({"version":1,"runs":[{"run_id":"r","status":"active"}],"calls":[{"call_id":"r:1","run_id":"r","kind":"model","status":"pending"}]}),
            ids: HashSet::new(),
            ops: vec![],
            inspects: 0,
            failing_inspects: vec![],
            cancel: Rc::default(),
            cancel_before: None,
        }
    }
    fn with_result(mut self, result: &'static str) -> Self {
        self.result = result;
        self
    }
    fn call(&mut self) -> &mut Value {
        &mut self.state["calls"][0]
    }
    fn status(&self) -> &str {
        self.state["calls"][0]["status"].as_str().unwrap()
    }
    fn ops(&self) -> Vec<&str> {
        self.ops.iter().map(|c| c["op"].as_str().unwrap()).collect()
    }
    fn reason(&self) -> &str {
        self.ops
            .iter()
            .find(|c| c["op"] == "operator_mark_unknown")
            .and_then(|c| c["reason"].as_str())
            .unwrap()
    }
    fn push_call(&mut self, call_id: &str, kind: &str, status: &str) {
        self.state["calls"]
            .as_array_mut()
            .unwrap()
            .push(json!({"call_id":call_id,"run_id":"r","kind":kind,"status":status}));
    }
    fn apply_cancel(&mut self) {
        if self.cancel.replace(false) {
            self.state["runs"][0]["status"] = json!("cancelled");
            for c in self.state["calls"].as_array_mut().unwrap() {
                match c["status"].as_str() {
                    Some("pending") => c["status"] = json!("cancelled"),
                    Some("started") => c["status"] = json!("unknown"),
                    _ => {}
                }
            }
        }
    }
}
impl Runtime for Fake {
    fn inspect(&mut self) -> Result<Value> {
        self.apply_cancel();
        self.inspects += 1;
        if self.failing_inspects.contains(&self.inspects) {
            return Err("inspect connection reset".into());
        }
        Ok(self.state.clone())
    }
    fn send(&mut self, id: &str, cmd: Value) -> Result<Receipt> {
        assert!(self.ids.insert(id.into()));
        if self.cancel_before == cmd["op"].as_str() {
            self.cancel.set(true);
        }
        self.apply_cancel();
        self.ops.push(cmd.clone());
        match cmd["op"].as_str().unwrap() {
            "claim" => {
                self.call()["status"] = json!("started");
                let kind = self.call()["kind"].clone();
                let mut body = json!({"claimed":true,"kind":kind,"call_id":"r:1","run_id":"r","transcript":[],"command":"true"});
                if kind == "github" {
                    body["tool"] = self.call()["tool"].clone();
                }
                match self.claim {
                    "lost" => Err("claim committed then connection closed".into()),
                    "replay" => Ok(Receipt::Replayed),
                    "wrong tool" => {
                        body["tool"] = json!({"op":"github_create_branch"});
                        Ok(Receipt::Fresh(body))
                    }
                    "mismatch" => {
                        body["call_id"] = json!("r:9");
                        Ok(Receipt::Fresh(body))
                    }
                    _ => Ok(Receipt::Fresh(body)),
                }
            }
            "model_result" | "sandbox_result" | "github_result" => {
                if self.status() != "started" || self.result == "reject" {
                    return Ok(Receipt::Fresh(json!({"accepted":false})));
                }
                if self.result == "refused" {
                    return Err("connection refused".into());
                }
                self.state["reply"] = cmd;
                self.call()["status"] = json!("completed");
                match self.result {
                    "lost" => Err("result committed then connection closed".into()),
                    "replay" => Ok(Receipt::Replayed),
                    _ => Ok(Receipt::Fresh(json!({"accepted":true}))),
                }
            }
            "operator_mark_unknown" => {
                assert_eq!(cmd["actor"], "driver");
                assert!(cmd["reason"].as_str().is_some_and(|r| !r.is_empty()));
                let status = self.call()["status"].clone();
                if status != "started" {
                    return Ok(Receipt::Fresh(json!({"accepted":false,"status":status})));
                }
                self.call()["status"] = json!("unknown");
                Ok(Receipt::Fresh(json!({"accepted":true,"status":"unknown"})))
            }
            _ => panic!("unexpected command {cmd}"),
        }
    }
}

type Complete = dyn FnMut(&Value, &mut dyn FnMut() -> bool) -> Result<Reply>;
fn unused() -> Provider<Box<Complete>> {
    Provider(Box::new(|_, _| panic!("duplicate dispatch")))
}
fn done() -> Reply {
    Reply {
        text: "done".into(),
        tools: vec![],
    }
}
fn counting(calls: Rc<Cell<usize>>, reply: Result<Reply>) -> Provider<Box<Complete>> {
    Provider(Box::new(move |_, _| {
        calls.set(calls.get() + 1);
        reply.clone()
    }))
}
fn driver(rt: Fake, model: Provider<Box<Complete>>) -> Driver<Fake, Provider<Box<Complete>>> {
    Driver::new(rt, model, 1, Duration::from_secs(2))
}

struct Shell(Rc<Cell<usize>>);
impl Sandbox for Shell {
    fn execute(
        &mut self,
        _: &str,
        _: &str,
        stop: &mut dyn FnMut() -> bool,
    ) -> Result<(String, i32)> {
        self.0.set(self.0.get() + 1);
        if stop() {
            return Err("stopped".into());
        }
        Ok(("ok".into(), 0))
    }
}

#[test]
fn only_the_pinned_image_can_enforce_a_retry_budget() {
    struct Offline(String);
    impl WorkspaceShell for Offline {
        fn supports_tree(&self) -> bool {
            true
        }
        fn execution_profile(&self) -> Option<&str> {
            Some("python")
        }
        fn image_digest(&self) -> &str {
            &self.0
        }
        fn execute(
            &mut self,
            _: &str,
            _: &Value,
            _: &str,
            _: &mut dyn FnMut() -> bool,
        ) -> Result<ShellResult> {
            panic!("no retry should launch")
        }
    }
    let mut rt = Fake::new("ok");
    rt.call()["kind"] = json!("sandbox");
    rt.call()["offline"] = json!({"attempt":1, "image_digest":"a".repeat(64)});
    let mut other = driver(rt, unused())
        .with_sandbox_budget(0)
        .with_workspace_shell(Offline("b".repeat(64)));
    assert_eq!(other.step().unwrap(), Step::Idle);
    let mut matching = other.with_workspace_shell(Offline("a".repeat(64)));
    assert_eq!(
        matching.step().unwrap(),
        Step::Blocked {
            call_id: "r:1".into(),
            reason: "sandbox call budget exhausted",
        }
    );
    assert!(matching.runtime.ops().is_empty());

    // A first attempt has a profile and possibly an operator pin, but no
    // previous executor. An unrelated pool has no authority to deny it.
    matching.runtime.state["workspace"] = json!({"digest":"b".repeat(64),"generation":0});
    matching.runtime.call()["offline"] = Value::Null;
    matching.runtime.call()["job"] = json!({"profile":"bun"});
    assert_eq!(matching.step().unwrap(), Step::Idle);
    matching.runtime.call()["job"] = json!({"profile":"python","image_digest":"c".repeat(64)});
    assert_eq!(matching.step().unwrap(), Step::Idle);
    matching.runtime.call()["job"]["image_digest"] = json!("a".repeat(64));
    assert!(matches!(matching.step().unwrap(), Step::Blocked { .. }));
    assert!(matching.runtime.ops().is_empty());
}

#[test]
fn lost_replayed_or_mismatched_claim_never_dispatches_or_marks_unknown() {
    for mode in ["lost", "replay", "mismatch"] {
        let mut d = driver(Fake::new(mode), unused());
        let result = d.step();
        if mode == "replay" {
            assert_eq!(result.unwrap(), Step::Idle)
        } else {
            assert!(result.is_err(), "{mode}")
        }
        // Another worker may own this claim, so it must stay started.
        assert_eq!(d.runtime.status(), "started", "{mode}");
        let mut recovered = driver(d.runtime, unused());
        assert_eq!(recovered.step().unwrap(), Step::Idle);
        assert_eq!(recovered.runtime.ops(), ["claim"], "{mode}");
    }
}

#[test]
fn provider_finishing_after_cancellation_cannot_publish_reply() {
    let rt = Fake::new("ok");
    let cancel = rt.cancel.clone();
    let model = Provider(Box::new(move |_: &Value, _: &mut dyn FnMut() -> bool| {
        cancel.set(true);
        Ok(done())
    }) as Box<Complete>);
    let mut d = driver(rt, model);
    assert_eq!(d.step().unwrap(), Step::Stopped);
    assert_eq!(d.runtime.ops(), ["claim"]);
    assert!(d.runtime.state.get("reply").is_none());
    assert_eq!(d.runtime.status(), "unknown");
}

#[test]
fn cancellation_racing_publication_stays_stopped() {
    let mut rt = Fake::new("ok");
    rt.cancel_before = Some("model_result");
    let calls = Rc::default();
    let mut d = driver(rt, counting(Rc::clone(&calls), Ok(done())));
    assert_eq!(d.step().unwrap(), Step::Stopped);
    assert_eq!(
        d.runtime.ops(),
        ["claim", "model_result", "operator_mark_unknown"]
    );
    assert!(d.runtime.state.get("reply").is_none());
    assert_eq!(d.runtime.state["runs"][0]["status"], "cancelled");
    assert_eq!(calls.get(), 1);
}

#[test]
fn transient_inspect_failure_after_claim_marks_unknown_without_dispatch() {
    let mut rt = Fake::new("ok");
    // Inspect 1 selects the call; inspect 2 confirms ownership after claim.
    rt.failing_inspects = vec![2];
    let mut d = driver(rt, unused());
    assert_eq!(d.step().unwrap(), Step::Unknown);
    assert_eq!(d.runtime.ops(), ["claim", "operator_mark_unknown"]);
    assert_eq!(d.runtime.reason(), "cannot confirm active claim");
    assert_eq!(d.runtime.status(), "unknown");
    assert_eq!(d.step().unwrap(), Step::Idle);
    assert_eq!(d.runtime.ops().len(), 2);
}

#[test]
fn transient_inspect_failure_after_provider_marks_unknown_without_publishing() {
    let mut rt = Fake::new("ok");
    rt.failing_inspects = vec![3];
    let calls = Rc::default();
    let mut d = driver(rt, counting(Rc::clone(&calls), Ok(done())));
    assert_eq!(d.step().unwrap(), Step::Unknown);
    assert_eq!(d.runtime.ops(), ["claim", "operator_mark_unknown"]);
    assert_eq!(d.runtime.reason(), "cannot confirm active claim");
    assert_eq!(d.step().unwrap(), Step::Idle);
    assert_eq!(calls.get(), 1);
}

#[test]
fn failed_or_rejected_publication_marks_unknown_once_without_redispatch() {
    for mode in ["refused", "reject"] {
        let calls = Rc::default();
        let rt = Fake::new("ok").with_result(mode);
        let mut d = driver(rt, counting(Rc::clone(&calls), Ok(done())));
        assert_eq!(d.step().unwrap(), Step::Unknown, "{mode}");
        assert_eq!(
            d.runtime.ops(),
            ["claim", "model_result", "operator_mark_unknown"]
        );
        assert_eq!(
            d.runtime.reason(),
            "result rejected or publication unconfirmed"
        );
        assert_eq!(d.runtime.status(), "unknown");
        let mut restarted = driver(d.runtime, unused());
        assert_eq!(restarted.step().unwrap(), Step::Idle);
        assert_eq!(calls.get(), 1);
    }
}

#[test]
fn ambiguous_publication_that_committed_keeps_completed_outcome() {
    for mode in ["lost", "replay"] {
        let rt = Fake::new("ok").with_result(mode);
        let mut d = driver(rt, counting(Rc::default(), Ok(done())));
        assert_eq!(d.step().unwrap(), Step::Idle, "{mode}");
        assert_eq!(d.runtime.status(), "completed");
        assert_eq!(d.runtime.state["reply"]["text"], "done");
        assert_eq!(
            d.runtime.ops(),
            ["claim", "model_result", "operator_mark_unknown"]
        );
    }
}

#[test]
fn provider_failure_marks_unknown_with_reason() {
    let calls = Rc::default();
    let mut d = driver(
        Fake::new("ok"),
        counting(Rc::clone(&calls), Err("timeout".into())),
    );
    assert_eq!(d.step().unwrap(), Step::Unknown);
    assert_eq!(d.runtime.ops(), ["claim", "operator_mark_unknown"]);
    assert_eq!(d.runtime.reason(), "model request failed");
    assert_eq!(d.step().unwrap(), Step::Idle);
    assert_eq!(calls.get(), 1);
}

#[test]
fn dispatch_deadline_marks_unknown() {
    let model = Provider(Box::new(|_: &Value, _: &mut dyn FnMut() -> bool| {
        std::thread::sleep(Duration::from_millis(30));
        Ok(done())
    }) as Box<Complete>);
    let mut d = Driver::new(Fake::new("ok"), model, 1, Duration::from_millis(10));
    assert_eq!(d.step().unwrap(), Step::Unknown);
    assert_eq!(d.runtime.reason(), "dispatch deadline exceeded");
    assert!(d.runtime.state.get("reply").is_none());
}

#[test]
fn persisted_model_calls_block_new_driver() {
    let model = || Scripted::new(vec![done()]).unwrap();
    let mut d = Driver::new(Fake::new("ok"), model(), 1, Duration::from_secs(1));
    assert_eq!(d.step().unwrap(), Step::Model);
    d.runtime.push_call("r:2", "model", "pending");
    let mut restarted = Driver::new(d.runtime, model(), 1, Duration::from_secs(1));
    assert_eq!(
        restarted.step().unwrap(),
        Step::Blocked {
            call_id: "r:2".into(),
            reason: "model request budget exhausted"
        }
    );
    assert_eq!(restarted.runtime.ops(), ["claim", "model_result"]);
}

#[test]
fn persisted_sandbox_calls_block_new_driver() {
    let mut rt = Fake::new("ok");
    rt.call()["kind"] = json!("sandbox");
    let runs = Rc::new(Cell::new(0));
    let mut d = driver(rt, unused())
        .with_sandbox(Shell(Rc::clone(&runs)))
        .with_sandbox_budget(1);
    assert_eq!(d.step().unwrap(), Step::Sandbox);
    assert_eq!(runs.get(), 1);
    d.runtime.push_call("r:2", "sandbox", "pending");
    let mut restarted = driver(d.runtime, unused())
        .with_sandbox(Shell(Rc::clone(&runs)))
        .with_sandbox_budget(1);
    assert_eq!(
        restarted.step().unwrap(),
        Step::Blocked {
            call_id: "r:2".into(),
            reason: "sandbox call budget exhausted"
        }
    );
    assert_eq!(runs.get(), 1);
    assert_eq!(restarted.runtime.ops(), ["claim", "sandbox_result"]);
}

#[test]
fn sandbox_requires_capability_before_claim() {
    let mut rt = Fake::new("ok");
    rt.call()["kind"] = json!("sandbox");
    let mut d = driver(rt, unused());
    assert_eq!(
        d.step().unwrap(),
        Step::Blocked {
            call_id: "r:1".into(),
            reason: "sandbox capability disabled"
        }
    );
    assert!(d.runtime.ops.is_empty());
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

fn github_runtime(claim: &'static str) -> Fake {
    let mut rt = Fake::new(claim);
    rt.call()["kind"] = json!("github");
    rt.call()["tool"] = json!({"op":"github_read_file","path":"README.md"});
    rt
}

struct Github {
    calls: Rc<Cell<usize>>,
    result: Value,
    cancel: Option<Rc<Cell<bool>>>,
}

impl GithubTool for Github {
    fn execute(&mut self, run_id: &str, call_id: &str, tool: &Value) -> Result<Value> {
        assert_eq!(run_id, "r");
        assert_eq!(call_id, "r:1");
        assert_eq!(tool, &json!({"op":"github_read_file","path":"README.md"}));
        self.calls.set(self.calls.get() + 1);
        if let Some(cancel) = &self.cancel {
            cancel.set(true);
        }
        Ok(self.result.clone())
    }
}

fn github(calls: &Rc<Cell<usize>>) -> Github {
    Github {
        calls: calls.clone(),
        result: json!({"content":"hello"}),
        cancel: None,
    }
}

#[test]
fn github_requires_capability_and_persisted_budget() {
    let mut disabled = driver(github_runtime("ok"), unused());
    assert_eq!(
        disabled.step().unwrap(),
        Step::Blocked {
            call_id: "r:1".into(),
            reason: "github capability disabled"
        }
    );
    assert!(disabled.runtime.ops.is_empty());

    let calls = Rc::default();
    let mut first = driver(disabled.runtime, unused()).with_github(github(&calls));
    assert_eq!(first.step().unwrap(), Step::Github);
    assert_eq!(
        first.runtime.state["reply"],
        json!({"op":"github_result","call_id":"r:1","result":{"content":"hello"}})
    );
    for index in 2..=16 {
        first
            .runtime
            .push_call(&format!("r:{index}"), "github", "completed");
    }
    first.runtime.push_call("r:17", "github", "pending");
    let mut restarted = driver(first.runtime, unused()).with_github(github(&calls));
    assert_eq!(
        restarted.step().unwrap(),
        Step::Blocked {
            call_id: "r:17".into(),
            reason: "github call budget exhausted"
        }
    );
    assert_eq!(restarted.runtime.ops(), ["claim", "github_result"]);
    assert_eq!(calls.get(), 1);
}

#[test]
fn github_ambiguous_claim_or_result_never_replays_effect() {
    let calls = Rc::default();
    for mode in ["lost", "replay", "mismatch", "wrong tool"] {
        let mut first = driver(github_runtime(mode), unused()).with_github(github(&calls));
        if mode == "replay" {
            assert_eq!(first.step().unwrap(), Step::Idle);
        } else {
            assert!(first.step().is_err());
        }
        let mut restarted = driver(first.runtime, unused()).with_github(github(&calls));
        assert_eq!(restarted.step().unwrap(), Step::Idle);
        assert_eq!(restarted.runtime.ops(), ["claim"]);
        assert_eq!(calls.get(), 0);
    }

    for (index, (mode, outcome)) in [
        ("lost", Step::Idle),
        ("refused", Step::Unknown),
        ("replay", Step::Idle),
    ]
    .into_iter()
    .enumerate()
    {
        let mut first =
            driver(github_runtime("ok").with_result(mode), unused()).with_github(github(&calls));
        assert_eq!(first.step().unwrap(), outcome);
        let mut restarted = driver(first.runtime, unused()).with_github(github(&calls));
        assert_eq!(restarted.step().unwrap(), Step::Idle);
        assert_eq!(
            restarted.runtime.ops(),
            ["claim", "github_result", "operator_mark_unknown"]
        );
        assert_eq!(calls.get(), index + 1);
    }
}

#[test]
fn github_discards_result_after_cancellation_or_when_invalid() {
    let calls = Rc::default();
    let rt = github_runtime("ok");
    let mut adapter = github(&calls);
    adapter.cancel = Some(rt.cancel.clone());
    let mut cancelled = driver(rt, unused()).with_github(adapter);
    assert_eq!(cancelled.step().unwrap(), Step::Stopped);
    assert_eq!(cancelled.runtime.ops(), ["claim"]);

    let mut adapter = github(&calls);
    adapter.result = json!("x".repeat(16 * 1024));
    let mut invalid = driver(github_runtime("ok"), unused()).with_github(adapter);
    assert_eq!(invalid.step().unwrap(), Step::Unknown);
    assert_eq!(invalid.runtime.ops(), ["claim", "operator_mark_unknown"]);
    assert_eq!(invalid.runtime.reason(), "invalid github result");
}
