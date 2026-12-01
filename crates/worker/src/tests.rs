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
            Mode::Demo.model(true).unwrap(),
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
        Default::default(),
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
    assert_eq!(
        s.batch(keys.clone(), 2, |_| false),
        ["agent/a/x", "agent/b/x"]
    );
    assert_eq!(s.batch(keys, 2, |_| false), ["agent/c/x", "agent/a/y"]);
}
#[test]
fn denied_tenant_finishes_without_scheduling_sandbox() {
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
            Default::default(),
        )
        .unwrap();
    }
    let state = r.inspect().unwrap();
    assert_eq!(state["runs"][0]["status"], "completed");
    assert_eq!(state["calls"].as_array().unwrap().len(), 1);
    assert!(!r
        .runtime
        .ready_agents(1)
        .unwrap()
        .contains(&key.to_string()));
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

#[test]
fn revoked_capability_cancels_queued_exec_before_claim() {
    let dir = tempdir().unwrap();
    let key = "agent/t/revoked";
    let object = Object::open(&dir.path().join("authority.sqlite"), key).unwrap();
    let mut driver = Driver::new(
        object,
        Mode::Demo.model(true).unwrap(),
        16,
        Duration::from_secs(10),
    )
    .with_sandbox(Fixture);
    driver.start("r", "demo:sandbox").unwrap();
    assert_eq!(driver.step().unwrap(), Step::Model);
    let runtime = &driver.runtime.runtime;
    let service = Arc::new(Daytona::new(HashMap::new()).unwrap());
    turn(
        runtime,
        key,
        &Mode::Demo,
        service,
        &Default::default(),
        Default::default(),
    )
    .unwrap();
    let state = driver.runtime.inspect().unwrap();
    assert_eq!(state["calls"][1]["status"], "cancelled");
    assert!(state["calls"][1]["execution"].is_null());
    assert!(!driver
        .runtime
        .runtime
        .ready_agents(1)
        .unwrap()
        .iter()
        .any(|k| k == key));
}

#[test]
fn busy_tenant_preserves_other_tenants_progress_and_its_own_cursor() {
    let keys = ["agent/a/one", "agent/a/two", "agent/b/one", "agent/c/one"].map(String::from);
    let mut schedule = schedule::Schedule::default();
    assert_eq!(
        schedule.batch(keys.to_vec(), 2, |_| false),
        ["agent/a/one", "agent/b/one"]
    );
    assert_eq!(
        schedule.batch(keys.to_vec(), 1, |t| t == "a"),
        ["agent/c/one"]
    );
    assert_eq!(schedule.batch(keys.to_vec(), 1, |_| false), ["agent/a/two"]);
}

#[test]
fn ambiguous_absence_requires_full_ttl_and_visibility_grace() {
    let retries = CleanupRetries::default();
    let key = "agent/t/demo";
    assert!(!retries.observation_expired(key, "a"));
    let slot = (key.to_owned(), "a".to_owned());
    retries
        .observed_since
        .lock()
        .unwrap()
        .insert(slot.clone(), Instant::now() - Duration::from_secs(359));
    assert!(!retries.observation_expired(key, "a"));
    retries
        .observed_since
        .lock()
        .unwrap()
        .insert(slot, Instant::now() - Duration::from_secs(361));
    assert!(retries.observation_expired(key, "a"));
    assert!(!retries.observation_expired(key, "b"));
}

#[test]
fn reconciles_lost_submit_reply_before_cleanup_even_after_cancellation() {
    use regional_sandbox::Outcome;
    for cancelled in [false, true] {
        let dir = tempdir().unwrap();
        let key = "agent/t/recovery";
        let object = Object::open(&dir.path().join("authority.sqlite"), key).unwrap();
        let mut driver = Driver::new(
            object.clone(),
            Mode::Demo.model(true).unwrap(),
            16,
            Duration::from_secs(10),
        )
        .with_sandbox(Fixture);
        driver.start("r", "demo:sandbox").unwrap();
        driver.step().unwrap();
        let mut remote = Remote {
            object,
            tenant: "t".into(),
            service: Arc::new(Daytona::new(HashMap::new()).unwrap()),
            shutdown: Default::default(),
        };
        for cmd in [
            json!({"op":"claim","call_id":"r:2"}),
            json!({"op":"sandbox_plan","call_id":"r:2","execution":{"tenant":"t","name":"ro-0123456789abcdef0123456789abcdef"}}),
            json!({"op":"sandbox_submit_attempt","call_id":"r:2","sandbox_id":"s"}),
        ] {
            remote.object.send(&event_id().unwrap(), cmd).unwrap();
        }
        if cancelled {
            driver.cancel("r").unwrap();
        } else {
            driver.mark_unknown("r:2").unwrap();
        }
        let call = &remote.object.inspect().unwrap()["calls"][1];
        assert!(call["command_id"].is_null());
        assert!(!remote
            .reconcile("r:2", call, Outcome::Running("c".into()), |_| panic!(
                "running"
            ))
            .unwrap());
        let call = &remote.object.inspect().unwrap()["calls"][1];
        assert_eq!(call["command_id"], "c");
        assert!(remote
            .reconcile(
                "r:2",
                call,
                Outcome::Finished {
                    command_id: "c".into(),
                    exit_code: 7
                },
                |h| {
                    assert_eq!(h, "c");
                    Ok(b"partial".to_vec())
                }
            )
            .unwrap());
        let state = remote.object.inspect().unwrap();
        assert_eq!(state["calls"][1]["result"]["text"], "partial");
        assert_eq!(state["calls"][1]["result"]["exit_code"], 7);
        assert_eq!(state["calls"][1]["resolution"]["actor"], "regional-worker");
        assert_eq!(state["calls"][1]["cleanup_pending"], true);
        if cancelled {
            assert_eq!(state["runs"][0]["status"], "cancelled");
        }
    }
}
