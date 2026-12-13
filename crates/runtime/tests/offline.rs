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
        "policy",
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
            "revoked" => {
                let mut cmd = claim(1);
                cmd["image_digest"] = Value::Null;
                assert_eq!(apply(&rt, "denied", cmd)["claimed"], false);
            }
            "policy" => assert_eq!(apply(&rt, "denied", deny("r:1", 1))["accepted"], true),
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
        if matches!(case, "revoked" | "policy" | "exhausted") {
            assert_eq!(view["calls"][0]["result"]["exit_code"], 125);
        } else {
            assert_eq!(view["calls"][0]["status"], "cancelled");
        }
        assert!(rt.ready_agents(999).unwrap().is_empty());
    }
}

fn deny(call: &str, previous: u8) -> Value {
    json!({"op":"cancel_pending","call_id":call,"previous_attempt":previous})
}

#[test]
fn wrong_image_and_delayed_denials_leave_a_retry_for_the_matching_worker() {
    let temp = tempdir().unwrap();
    let rt = common::worker(&temp.path().join("state"));
    start(&rt);
    let unchanged = |event, cmd, field: &str| {
        let before = rt.inspect(KEY).unwrap();
        assert_eq!(apply(&rt, event, cmd)[field], false);
        assert_eq!(rt.inspect(KEY).unwrap(), before);
    };
    unchanged("started", deny("r:1", 0), "accepted");
    unchanged("later-tool", deny("r:2", 0), "accepted");
    assert_eq!(rt.tick(135).unwrap(), 1);
    unchanged("expired", deny("r:1", 0), "accepted");
    let mut other = claim(1);
    other["image_digest"] = json!("b".repeat(64));
    unchanged("other", other, "claimed");
    assert_eq!(rt.ready_agents(135).unwrap(), [KEY]);
    assert_eq!(apply(&rt, "retry", claim(1))["offline"]["attempt"], 2);
    unchanged("in-flight", deny("r:1", 1), "accepted");
    assert_eq!(apply(&rt, "publish", finish(2))["accepted"], true);
    unchanged("finished", deny("r:1", 1), "accepted");
    assert_eq!(
        apply(&rt, "read", json!({"op":"claim","call_id":"r:2"}))["claimed"],
        true
    );
    let state = rt.inspect(KEY).unwrap().unwrap();
    assert_eq!(state["runs"][0]["status"], "completed");
    assert_eq!(state["files"]["note"], "once\n");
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
    for (key, pending) in [("counter/t/idle", false), ("counter/t/pending", true)] {
        rt.send(key, "set", json!({"alarm":100, "pending":pending}))
            .unwrap();
    }
    start(&rt);
    let report = rt.tick_agent_alarms(135).unwrap();
    assert_eq!(report.visited, 1);
    assert_eq!(report.fired, 1);
    assert_eq!(rt.ready_agents(135).unwrap(), [KEY]);
    assert_eq!(rt.tick(135).unwrap(), 2);
}

fn tree_import() -> Value {
    json!({"op":"import_tree","inline_digest":regional_agent::workspace_digest(&Default::default()),"digest":"a".repeat(64)})
}

#[test]
fn tree_publication_requires_the_current_generation_call_and_attempt() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("tree");
    let rt = common::worker(&db);
    let base = apply(&rt, "import", tree_import())["workspace"].clone();
    assert_eq!(base, json!({"generation":0,"digest":"a".repeat(64)}));
    assert_eq!(apply(&rt, "duplicate", tree_import())["accepted"], false);
    apply(
        &rt,
        "start",
        json!({"op":"run_tools","run_id":"r","tools":[
        {"op":"exec","command":"touch x"},{"op":"read_file","path":"x"},
        {"op":"write_file","path":"x","content":"new"}]}),
    );
    let mut first = claim(0);
    assert_eq!(apply(&rt, "no-base", first.clone())["claimed"], false);
    first["base"] = base.clone();
    assert_eq!(apply(&rt, "pin", first)["offline"]["base"], base);
    assert!(rt.send(KEY, "legacy", finish(1)).is_err());
    let mut result = json!({"op":"tree_result","call_id":"r:1","attempt":1,"base":base,
        "digest":"b".repeat(64),"result":{"exit_code":1,"text":"changed"}});
    assert_eq!(rt.tick(135).unwrap(), 1);
    let mut next = claim(1);
    next["base"] = base;
    assert_eq!(apply(&rt, "retry", next)["claimed"], true);
    assert_eq!(apply(&rt, "late", result.clone())["accepted"], false);
    result["attempt"] = json!(2);
    let reply = apply(&rt, "publish", result.clone());
    assert_eq!(reply["workspace"]["generation"], 1);
    assert_eq!(
        rt.wake_state(KEY).unwrap().unwrap()["next_alarm"],
        Value::Null
    );
    drop(rt);
    let rt = common::worker(&db);
    assert_eq!(apply(&rt, "publish", result), reply);
    let state = rt.inspect(KEY).unwrap().unwrap();
    assert_eq!(state["files"], json!({}));
    assert_eq!(state["workspace"], reply["workspace"]);
    assert_eq!(state["calls"][0]["result"]["exit_code"], 1);
    assert_eq!(
        apply(&rt, "inline", json!({"op":"claim","call_id":"r:2"}))["claimed"],
        false
    );
    let mut tool = json!({"op":"tree_result","call_id":"r:2","base":state["workspace"],
        "digest":"c".repeat(64),"result":{"ok":true,"content":"old"}});
    assert!(rt.send(KEY, "mutating-read", tool.clone()).is_err());
    tool["digest"] = json!("b".repeat(64));
    assert_eq!(
        apply(&rt, "read", tool.clone())["workspace"]["generation"],
        2
    );
    tool["call_id"] = json!("r:3");
    assert_eq!(
        apply(&rt, "same-root-stale-generation", tool.clone())["accepted"],
        false
    );
    tool["base"]["generation"] = json!(2);
    apply(&rt, "cancel", json!({"op":"cancel","run_id":"r"}));
    assert_eq!(apply(&rt, "cancelled", tool)["accepted"], false);
}

#[test]
fn import_requires_idle_and_matching_inline_files() {
    let dir = tempdir().unwrap();
    let rt = common::worker(&dir.path().join("tree"));
    apply(
        &rt,
        "start",
        json!({"op":"run_tools","run_id":"r","tools":[
        {"op":"write_file","path":"x","content":"before"}]}),
    );
    assert_eq!(apply(&rt, "busy", tree_import())["accepted"], false);
    apply(&rt, "write", json!({"op":"claim","call_id":"r:1"}));
    assert_eq!(apply(&rt, "stale", tree_import())["accepted"], false);
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["files"]["x"], "before");
    let mut cmd = tree_import();
    cmd["inline_digest"] = json!(regional_agent::workspace_digest(
        &[("x".to_string(), "before".to_string())].into()
    ));
    assert_eq!(apply(&rt, "migrate", cmd)["accepted"], true);
    assert_eq!(rt.inspect(KEY).unwrap().unwrap()["files"], json!({}));
}
