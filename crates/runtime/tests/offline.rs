#![cfg(feature = "agent")]
mod common;

use regional_runtime::Runtime;
use serde_json::{json, Value};
use tempfile::tempdir;

const KEY: &str = "agent/t/project";

fn apply(rt: &Runtime, event: &str, command: Value) -> Value {
    rt.send(KEY, event, command).unwrap()["reply"].clone()
}

fn start(rt: &Runtime) {
    apply(
        rt,
        "start",
        json!({"op":"run_tools","run_id":"r","tools":[
        {"op":"exec","command":"echo once >> note"},{"op":"read_file","path":"note"}]}),
    );
    let pin = apply(rt, "first", claim(0));
    assert_eq!(pin["offline"]["attempt"], 1);
    assert_eq!(pin["offline"]["expires_at"], 135);
    assert_eq!(
        pin["offline"]["base_digest"],
        regional_agent::workspace_digest(&Default::default())
    );
    assert!(rt.ready_agents(100).unwrap().is_empty());
    assert!(!rt.send_fresh(KEY, "first", claim(0)).unwrap().0);
}

fn claim(previous: u8) -> Value {
    json!({"op":"offline_claim","call_id":"r:1","now":100 + i64::from(previous)*35,
        "previous_attempt":previous,"image_digest":"a".repeat(64)})
}

fn finish(attempt: u8) -> Value {
    json!({"op":"workspace_result","call_id":"r:1","attempt":attempt,
        "base_digest":regional_agent::workspace_digest(&Default::default()),
        "text":"done","exit_code":1,"changes":{"note":"once\n"}})
}

#[test]
fn cold_expiry_rejects_late_results_and_every_legacy_bypass() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("state");
    let rt = common::worker(&path);
    start(&rt);
    assert!(rt
        .send(
            KEY,
            "forged",
            json!({"op":"offline_expire","call_id":"r:1","attempt":1})
        )
        .is_err());
    assert!(rt.receipt(KEY, "forged").unwrap().is_none());
    assert_eq!(rt.tick(134).unwrap(), 0);
    drop(rt);

    let rt = common::worker(&path);
    assert_eq!(rt.tick(135).unwrap(), 1);
    assert_eq!(rt.tick(135).unwrap(), 0);
    assert_eq!(rt.ready_agents(135).unwrap(), [KEY]);
    assert_eq!(
        apply(&rt, "generic", json!({"op":"claim","call_id":"r:1"}))["claimed"],
        false
    );
    assert_eq!(apply(&rt, "stale-claim", claim(0))["claimed"], false);
    assert_eq!(apply(&rt, "second", claim(1))["offline"]["attempt"], 2);
    let mut missing = finish(2);
    missing.as_object_mut().unwrap().remove("attempt");
    for (id, cmd) in [
        ("late", finish(1)),
        ("missing", missing),
        (
            "plan",
            json!({"op":"sandbox_plan","call_id":"r:1","execution":{"name":"e","tenant":"t"}}),
        ),
        (
            "mark",
            json!({"op":"operator_mark_unknown","call_id":"r:1","actor":"ops","reason":"late"}),
        ),
    ] {
        assert_eq!(apply(&rt, id, cmd)["accepted"], false);
    }
    assert_eq!(
        apply(&rt, "unknown", json!({"op":"mark_unknown","call_id":"r:1"}))["status"],
        "started"
    );
    assert!(rt
        .send(
            KEY,
            "plain",
            json!({"op":"sandbox_result","call_id":"r:1","text":"","exit_code":0})
        )
        .is_err());
    let mut wrong = finish(2);
    wrong["base_digest"] = json!("wrong");
    assert!(rt.send(KEY, "wrong", wrong).is_err());
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["files"], json!({}));
    assert_eq!(rt.wake_state(KEY).unwrap().unwrap()["next_alarm"], 170);

    let (fresh, receipt) = rt.send_fresh(KEY, "publish", finish(2)).unwrap();
    assert!(fresh && receipt["reply"]["accepted"] == true);
    drop(rt);
    let rt = common::worker(&path);
    assert_eq!(
        rt.send_fresh(KEY, "publish", finish(2)).unwrap(),
        (false, receipt)
    );
    assert_eq!(rt.tick(999).unwrap(), 0);
    assert_eq!(apply(&rt, "late-again", finish(1))["accepted"], false);
    apply(&rt, "read", json!({"op":"claim","call_id":"r:2"}));
    let view = rt.inspect(KEY).unwrap().unwrap();
    assert_eq!(view["calls"][0]["result"]["exit_code"], 1);
    assert_eq!(view["calls"][1]["result"]["content"], "once\n");
    assert_eq!(view["runs"][0]["status"], "completed");
    assert_eq!(view["runs"][0]["transcript"].as_array().unwrap().len(), 3);
}

#[test]
fn cancellation_and_failed_recovery_suppress_following_tools() {
    for case in [
        "started",
        "pending",
        "replaced",
        "revoked",
        "changed",
        "exhausted",
    ] {
        let temp = tempdir().unwrap();
        let rt = common::worker(&temp.path().join("state"));
        start(&rt);
        if case != "started" {
            assert_eq!(rt.tick(135).unwrap(), 1);
        }
        if matches!(case, "replaced" | "exhausted") {
            apply(&rt, "retry", claim(1));
        }
        match case {
            "exhausted" => assert_eq!(rt.tick(170).unwrap(), 1),
            "revoked" | "changed" => {
                let mut cmd = claim(1);
                cmd["image_digest"] = if case == "revoked" {
                    Value::Null
                } else {
                    json!("b".repeat(64))
                };
                assert_eq!(apply(&rt, "denied", cmd)["claimed"], false);
            }
            _ => {
                apply(&rt, "cancel", json!({"op":"cancel","run_id":"r"}));
            }
        }
        assert_eq!(rt.tick(999).unwrap(), 0);
        assert_eq!(apply(&rt, "late", finish(2))["accepted"], false);
        assert_eq!(apply(&rt, "earlier", finish(1))["accepted"], false);
        let view = rt.inspect(KEY).unwrap().unwrap();
        assert_eq!(view["files"], json!({}));
        assert_eq!(view["runs"][0]["status"], "cancelled");
        assert_eq!(view["calls"][1]["status"], "cancelled");
        if matches!(case, "revoked" | "changed" | "exhausted") {
            assert_eq!(view["calls"][0]["result"]["exit_code"], 125);
        } else {
            assert_eq!(view["calls"][0]["status"], "cancelled");
        }
        assert!(rt.ready_agents(999).unwrap().is_empty());
    }
}

#[test]
fn invalid_patch_discards_every_edit_and_disarms_expiry() {
    let temp = tempdir().unwrap();
    let rt = common::worker(&temp.path().join("state"));
    start(&rt);
    let mut cmd = finish(1);
    cmd["changes"]["note/child"] = json!("invalid");
    assert_eq!(apply(&rt, "done", cmd)["accepted"], true);
    let view = rt.inspect(KEY).unwrap().unwrap();
    assert_eq!(view["files"], json!({}));
    assert_eq!(view["calls"][0]["result"]["exit_code"], 125);
    assert_eq!(rt.tick(999).unwrap(), 0);
}

#[test]
fn external_effects_never_get_offline_retries() {
    for tool in [
        json!({"op":"github_create_branch"}),
        json!({"op":"exec","command":"remote"}),
    ] {
        let temp = tempdir().unwrap();
        let rt = common::worker(&temp.path().join("state"));
        apply(
            &rt,
            "start",
            json!({"op":"run_tools","run_id":"r","tools":[tool]}),
        );
        apply(&rt, "claim", json!({"op":"claim","call_id":"r:1"}));
        assert_eq!(rt.tick(999999).unwrap(), 0);
        assert!(rt.ready_agents(999999).unwrap().is_empty());
        assert_eq!(
            rt.inspect(KEY).unwrap().unwrap()["calls"][0]["status"],
            "started"
        );
    }
}

#[test]
fn standalone_worker_only_delivers_agent_alarms() {
    let temp = tempdir().unwrap();
    let rt = common::worker(&temp.path().join("state"));
    rt.send("counter/t/other", "set", json!({"alarm":100}))
        .unwrap();
    start(&rt);
    let report = rt.tick_agent_alarms(135).unwrap();
    assert_eq!(report.fired, 1);
    assert_eq!(rt.ready_agents(135).unwrap(), [KEY]);
    assert_eq!(rt.tick(135).unwrap(), 1);
}
