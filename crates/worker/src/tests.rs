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
            Mode::Demo.model("t", true, false).unwrap(),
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
        NativeTools::default(),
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
            NativeTools::default(),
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
        Mode::Demo.model("t", true, false).unwrap(),
        16,
        Duration::from_secs(10),
    )
    .with_sandbox(Fixture);
    driver.start("r", "demo:sandbox").unwrap();
    assert_eq!(driver.step().unwrap(), Step::Model);
    let runtime = &driver.runtime.runtime;
    let service = Arc::new(Daytona::new(HashMap::new()).unwrap());
    // A worker without an assignment cannot infer a revocation from its own
    // missing grant. The selected pool can enforce the same policy.
    let pending = driver.runtime.clone().inspect().unwrap();
    turn(
        runtime,
        key,
        &Mode::Demo,
        service.clone(),
        &Default::default(),
        NativeTools::default(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(driver.runtime.clone().inspect().unwrap(), pending);
    turn(
        runtime,
        key,
        &Mode::Demo,
        service,
        &Default::default(),
        NativeTools {
            assigned: true,
            ..Default::default()
        },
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
            Mode::Demo.model("t", true, false).unwrap(),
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

#[cfg(feature = "http-model")]
mod tenant_models {
    use super::*;
    use crate::effects::Provider;
    use std::net::TcpListener;

    fn http_mode(endpoint: &str) -> Mode {
        Mode::http(HashMap::from([(
            "acme".to_string(),
            Provider::fixture(endpoint, 3, Some(2)),
        )]))
        .unwrap()
    }

    #[test]
    fn assigned_tenant_without_model_is_cancelled_without_claim_or_provider_request() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mode = http_mode(&format!(
            "https://127.0.0.1:{}/v1/chat/completions",
            listener.local_addr().unwrap().port()
        ));
        let dir = tempdir().unwrap();
        let db = dir.path().join("authority.sqlite");
        let (other, acme) = ("agent/other/x", "agent/acme/x");
        let mut stranger = Object::open(&db, other).unwrap();
        let mut configured = Object::open(&db, acme).unwrap();
        for (object, run) in [(&mut stranger, "a"), (&mut configured, "a")] {
            object
                .send("start", json!({"op":"start","run_id":run,"prompt":"hello"}))
                .unwrap();
        }
        let svc = Arc::new(Daytona::new(HashMap::new()).unwrap());
        // A missing model on an unassigned worker leaves the key ready.
        let before = stranger.inspect().unwrap();
        turn(
            &stranger.runtime,
            other,
            &mode,
            svc.clone(),
            &CleanupRetries::default(),
            NativeTools::default(),
            Default::default(),
        )
        .unwrap();
        assert_eq!(stranger.inspect().unwrap(), before);
        turn(
            &stranger.runtime,
            other,
            &mode,
            svc.clone(),
            &CleanupRetries::default(),
            NativeTools {
                assigned: true,
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap();
        let state = stranger.inspect().unwrap();
        assert_eq!(state["runs"][0]["status"], "cancelled");
        // A pending call is cancelled; a claimed (started) one would be unknown.
        assert_eq!(state["calls"].as_array().unwrap().len(), 1);
        assert_eq!(state["calls"][0]["status"], "cancelled");
        assert!(state["calls"][0]["unknown_audit"].is_null());
        let ready = stranger.runtime.ready_agents(1).unwrap();
        assert!(!ready.iter().any(|k| k == other), "open wake for {other}");
        // Further turns are inert and never touch the provider endpoint.
        turn(
            &stranger.runtime,
            other,
            &mode,
            svc,
            &CleanupRetries::default(),
            NativeTools::default(),
            Default::default(),
        )
        .unwrap();
        assert_eq!(
            listener.accept().map_err(|e| e.kind()).err(),
            Some(std::io::ErrorKind::WouldBlock),
            "provider contacted for an unconfigured tenant"
        );
        // The configured tenant's run is untouched.
        let state = configured.inspect().unwrap();
        assert_eq!(state["runs"][0]["status"], "active");
        assert_eq!(state["calls"][0]["status"], "pending");
        assert!(ready.iter().any(|k| k == acme));
    }

    #[test]
    fn unconfigured_tenant_still_attempts_sandbox_cleanup() {
        let dir = tempdir().unwrap();
        let key = "agent/other/cleanup";
        let object = Object::open(&dir.path().join("authority.sqlite"), key).unwrap();
        let mut driver = Driver::new(
            object.clone(),
            Mode::Demo.model("other", true, false).unwrap(),
            16,
            Duration::from_secs(10),
        )
        .with_sandbox(Fixture);
        driver.start("r", "demo:sandbox").unwrap();
        driver.step().unwrap();
        let mut writer = object.clone();
        for cmd in [
            json!({"op":"claim","call_id":"r:2"}),
            json!({"op":"sandbox_plan","call_id":"r:2","execution":{"tenant":"other","name":"ro-0123456789abcdef0123456789abcdef"}}),
        ] {
            writer.send(&event_id().unwrap(), cmd).unwrap();
        }
        driver.cancel("r").unwrap();
        assert_eq!(
            writer.inspect().unwrap()["calls"][1]["cleanup_pending"],
            true
        );
        let retries = CleanupRetries::default();
        turn(
            &object.runtime,
            key,
            &http_mode("https://127.0.0.1:9/v1/chat/completions"),
            Arc::new(Daytona::new(HashMap::new()).unwrap()),
            &retries,
            NativeTools::default(),
            Default::default(),
        )
        .unwrap();
        // The cleanup attempt was admitted (and backs off) regardless of the
        // missing model capability.
        assert!(retries
            .retry
            .lock()
            .unwrap()
            .contains_key(&(key.to_owned(), "r:2".to_owned())));
    }

    #[test]
    fn per_tenant_limits_are_bounded_and_secret_free() {
        let ok = "https://model.example/v1/chat/completions";
        let mode = http_mode(ok);
        let c = mode.capability("acme").unwrap();
        assert_eq!((c.max_requests, c.max_sandbox_calls), (3, Some(2)));
        assert!(mode.capability("other").is_none());
        let demo = Mode::Demo.capability("anyone").unwrap();
        assert_eq!((demo.max_requests, demo.max_sandbox_calls), (16, None));
        for (tenant, p) in [
            ("acme", Provider::fixture(ok, 0, None)),
            ("acme", Provider::fixture(ok, 65, None)),
            ("acme", Provider::fixture(ok, 1, Some(17))),
            (
                "acme",
                Provider::fixture("http://model.example/v1", 1, None),
            ),
            (
                "acme",
                Provider::fixture("https://model.example/v1?k=1", 1, None),
            ),
            ("a/b", Provider::fixture(ok, 1, None)),
            ("", Provider::fixture(ok, 1, None)),
        ] {
            let err = match Mode::http(HashMap::from([(tenant.to_string(), p)])) {
                Err(e) => e,
                Ok(_) => panic!("accepted invalid entry for {tenant:?}"),
            };
            assert!(!err.contains("fixture-secret"), "secret in error: {err}");
        }
        assert!(Mode::http(HashMap::new()).is_err());
        assert!(Mode::http(HashMap::from([(
            "acme".to_string(),
            Provider::fixture(ok, 64, Some(0))
        )]))
        .is_ok());
    }
}

#[test]
fn host_continuation_observes_cancellation_and_leaves_other_runs_and_effects_pending() {
    let dir = tempdir().unwrap();
    let mut object = Object::open(&dir.path().join("db"), "agent/t/batch").unwrap();
    let mut driver = Driver::new(
        object.clone(),
        Mode::Demo.model("t", true, false).unwrap(),
        16,
        Duration::from_secs(5),
    );
    object.send("batch",json!({"op":"run_tools","run_id":"first","tools":[{"op":"write_file","path":"a","content":"initial"},{"op":"delete_file","path":"a"}]})).unwrap();
    assert_eq!(driver.step().unwrap(), Step::Tool);
    object
        .send("cancel", json!({"op":"cancel","run_id":"first"}))
        .unwrap();
    object.send("next",json!({"op":"run_tools","run_id":"next","tools":[{"op":"list_files"},{"op":"exec","command":"echo hi"}]})).unwrap();
    assert_eq!(driver.step_host_tool("first").unwrap(), Step::Idle);
    assert_eq!(object.inspect().unwrap()["files"]["a"], "initial");
    assert_eq!(driver.step().unwrap(), Step::Tool);
    assert_eq!(driver.step_host_tool("next").unwrap(), Step::Idle);
    let state = object.inspect().unwrap();
    assert_eq!(state["calls"][1]["status"], "cancelled");
    assert_eq!(state["calls"][3]["status"], "pending");
}

#[test]
fn oversized_offline_patch_cannot_complete_a_replacement_attempt() {
    let dir = tempdir().unwrap();
    let mut object = Object::open(&dir.path().join("worker"), "agent/t/demo").unwrap();
    object
        .send(
            "start",
            json!({"op":"run_tools","run_id":"r","tools":[{"op":"exec","command":"echo hi"}]}),
        )
        .unwrap();
    let claim = |previous| {
        json!({"op":"offline_claim","call_id":"r:1","previous_attempt":previous,
        "image_digest":"a".repeat(64),"now":100+previous*35})
    };
    object.send("first", claim(0)).unwrap();
    assert_eq!(object.runtime.ready_agents(135).unwrap(), ["agent/t/demo"]);
    object.send("second", claim(1)).unwrap();
    let patch = |attempt| {
        json!({"op":"workspace_result","call_id":"r:1","attempt":attempt,
        "exit_code":0,"text":"","base_digest":regional_agent::workspace_digest(&Default::default()),
        "changes":{"file":"x".repeat(70000)}})
    };
    assert!(
        matches!(object.send("late",patch(1)).unwrap(), Receipt::Fresh(v) if v["accepted"]==false)
    );
    assert_eq!(object.inspect().unwrap()["calls"][0]["status"], "started");
    assert!(
        matches!(object.send("done",patch(2)).unwrap(), Receipt::Fresh(v) if v["accepted"]==true)
    );
    let state = object.inspect().unwrap();
    assert_eq!(state["calls"][0]["result"]["exit_code"], 125);
    assert_eq!(state["files"], json!({}));
    assert!(object.runtime.ready_agents(999).unwrap().is_empty());
}

#[test]
fn changed_grants_never_route_a_pinned_retry_to_daytona() {
    for remote in [true, false] {
        let dir = tempdir().unwrap();
        let mut object = Object::open(&dir.path().join("worker"), "agent/t/demo").unwrap();
        object
            .send(
                "start",
                json!({"op":"run_tools","run_id":"r","tools":[{"op":"exec","command":"private"}]}),
            )
            .unwrap();
        object
            .send(
                "first",
                json!({"op":"offline_claim","call_id":"r:1","previous_attempt":0,
            "image_digest":"a".repeat(64),"now":100}),
            )
            .unwrap();
        assert_eq!(object.runtime.ready_agents(135).unwrap(), ["agent/t/demo"]);
        let mut driver = Driver::new(
            object,
            Mode::Demo.model("t", true, false).unwrap(),
            16,
            Duration::from_secs(1),
        );
        if remote {
            // The fixture panics on any command except its own remote request.
            driver = driver.with_sandbox(Fixture);
        }
        let pending = driver.runtime.inspect().unwrap();
        assert_eq!(
            driver.step().unwrap(),
            Step::Blocked {
                call_id: "r:1".into(),
                reason: "offline capability disabled",
            }
        );
        assert_eq!(driver.runtime.inspect().unwrap(), pending);
        turn(
            &driver.runtime.runtime,
            "agent/t/demo",
            &Mode::Demo,
            Arc::new(Daytona::new(HashMap::new()).unwrap()),
            &Default::default(),
            NativeTools {
                assigned: true,
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap();
        // Moving the assignment to a host-only pool cannot retire a guest retry.
        assert_eq!(driver.runtime.inspect().unwrap(), pending);
    }
}
