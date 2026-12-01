use super::*;
use agent_driver::{Sandbox, Step};
use serde_json::json;
use tempfile::tempdir;

struct Fixture;
impl Sandbox for Fixture {
    fn execute(
        &mut self,
        id: &str,
        command: &str,
        stop: &mut dyn FnMut() -> bool,
    ) -> Result<(String, i32)> {
        assert_eq!((id, command), ("r:2", "echo hello"));
        assert!(!stop());
        Ok(("fixture response".into(), 0))
    }
}

#[test]
fn published_runs_through_driver() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("authority.sqlite");
    for (name, prompt, steps) in [
        ("text", "hello", vec![Step::Model]),
        (
            "file",
            "demo:file",
            vec![Step::Model, Step::Tool, Step::Tool, Step::Model],
        ),
        (
            "remote",
            "demo:sandbox",
            vec![Step::Model, Step::Sandbox, Step::Model],
        ),
        ("cancel", "demo:sandbox", vec![]),
    ] {
        let key = format!("agent/t/{name}");
        let mut d = Driver::new(
            Object::open(&db, &key).unwrap(),
            Mode::Demo.model().unwrap(),
            16,
            Duration::from_secs(10),
        )
        .with_sandbox(Fixture);
        d.start("r", prompt).unwrap();
        assert!(d.runtime.runtime.ready_agents(1).unwrap().contains(&key));
        if name == "cancel" {
            d.cancel("r").unwrap();
        }
        for step in steps {
            assert_eq!(d.step().unwrap(), step);
        }
        assert_eq!(d.step().unwrap(), Step::Idle);
        let state = d.runtime.inspect().unwrap();
        assert_eq!(
            state["runs"][0]["status"],
            if name == "cancel" {
                "cancelled"
            } else {
                "completed"
            }
        );
        if name == "file" {
            assert_eq!(state["files"]["demo.txt"], "hello");
        }
        assert!(!d.runtime.runtime.ready_agents(1).unwrap().contains(&key));
    }
}
#[test]
fn replay_and_active_claim_are_inert() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("authority.sqlite");
    let key = "agent/t/test";
    let mut r = Object::open(&db, key).unwrap();
    let command = json!({"op":"start","run_id":"r","prompt":"hello"});
    assert!(matches!(
        r.send("same", command.clone()).unwrap(),
        Receipt::Fresh(_)
    ));
    assert!(matches!(
        r.send("same", command).unwrap(),
        Receipt::Replayed
    ));
    r.send("claim", json!({"op":"claim","call_id":"r:1"}))
        .unwrap();
    let svc = Arc::new(Daytona::new(HashMap::new()).unwrap());
    turn(
        &r.runtime,
        key,
        &Mode::Demo,
        svc,
        &CleanupRetries::default(),
    )
    .unwrap();
    assert_eq!(r.inspect().unwrap()["calls"][0]["status"], "started");
}
#[test]
fn fair_batches() {
    let keys = vec![
        "agent/a/x",
        "agent/a/y",
        "agent/b/x",
        "agent/c/x",
        "approval/d/x",
    ]
    .into_iter()
    .map(String::from)
    .collect::<Vec<_>>();
    let mut s = schedule::Schedule::default();
    assert_eq!(s.batch(keys.clone(), 2), ["agent/a/x", "agent/b/x"]);
    assert_eq!(s.batch(keys, 2), ["agent/c/x", "agent/a/y"]);
}
#[test]
fn denied_tenant_gets_tool_receipt() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("authority.sqlite");
    let key = "agent/t/demo";
    let mut r = Object::open(&db, key).unwrap();
    r.send(
        "start",
        json!({"op":"start","run_id":"r","prompt":"demo:sandbox"}),
    )
    .unwrap();
    let svc = Arc::new(Daytona::new(HashMap::new()).unwrap());
    for _ in 0..3 {
        turn(
            &r.runtime,
            key,
            &Mode::Demo,
            svc.clone(),
            &CleanupRetries::default(),
        )
        .unwrap();
    }
    let state = r.inspect().unwrap();
    assert_eq!(state["runs"][0]["status"], "completed");
    assert_eq!(state["calls"][1]["result"]["exit_code"], 126);
}

#[test]
fn stale_claim_cannot_dispatch_after_another_owner_claims() {
    use agent_driver::{Local, Provider};
    let dir = tempdir().unwrap();
    let db = dir.path().join("authority.sqlite");
    let key = "agent/t/race";
    let mut object = Object::open(&db, key).unwrap();
    object
        .send("start", json!({"op":"start","run_id":"r","prompt":"hello"}))
        .unwrap();
    let stale = object.inspect().unwrap();
    let original = object
        .send("first", json!({"op":"claim","call_id":"r:1"}))
        .unwrap();
    assert!(matches!(original,Receipt::Fresh(v) if v["claimed"]==true));
    for replay in [false, true] {
        let mut writer = object.clone();
        let target = Local(
            || Ok(stale.clone()),
            move |id: &str, cmd: Value| writer.send(if replay { "first" } else { id }, cmd),
        );
        let never = Provider(|_: &Value, _: &mut dyn FnMut() -> bool| {
            panic!("stale or replayed claim dispatched")
        });
        let mut driver = Driver::new(target, never, 16, Duration::from_secs(5));
        assert_eq!(driver.step().unwrap(), Step::Idle);
    }
    let state = object.inspect().unwrap();
    assert_eq!(state["calls"][0]["status"], "started");
}
