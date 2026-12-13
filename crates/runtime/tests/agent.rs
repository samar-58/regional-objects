#![cfg(feature = "agent")]
//! Builtin agent registration over regional-agent's apply/inspect ABI.

use regional_runtime::{Config, Runtime};
use serde_json::json;
use tempfile::tempdir;

const KEY: &str = "agent/acme/helper";

#[test]
fn agent_start_makes_it_ready_and_claim_does_not_redispatch() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    let rt = common::worker_with(&path, Config::default()).unwrap();
    assert!(rt.ready_agents(0).unwrap().is_empty());
    rt.send(
        KEY,
        "start-1",
        json!({"op": "start", "run_id": "r1", "prompt": "hello"}),
    )
    .unwrap();
    assert_eq!(rt.ready_agents(0).unwrap(), [KEY]);
    let view = rt.inspect(KEY).unwrap().unwrap();
    assert!(
        view["runs"].is_array() && view["calls"].is_array() && view.get("files").is_some(),
        "{view}"
    );
    let call_id = view["calls"][0]["call_id"].as_str().unwrap().to_owned();

    let (fresh, claim) = rt
        .send_fresh(KEY, "claim-1", json!({"op": "claim", "call_id": call_id}))
        .unwrap();
    assert!(fresh);
    assert_eq!(claim["reply"]["claimed"], true);
    // Started model call: no longer ready, so nothing re-dispatches it.
    assert!(rt.ready_agents(0).unwrap().is_empty());
    let (fresh, replay) = rt
        .send_fresh(KEY, "claim-1", json!({"op": "claim", "call_id": call_id}))
        .unwrap();
    assert!(!fresh);
    assert_eq!(replay, claim);
    let state = rt.wake_state(KEY).unwrap().unwrap();
    assert_eq!(state["pending"], serde_json::Value::Null);

    // Completion with no tools finishes the run.
    rt.send(
        KEY,
        "done-1",
        json!({"op": "model_result", "call_id": call_id, "text": "hi", "tools": []}),
    )
    .unwrap();
    assert_eq!(
        rt.inspect(KEY).unwrap().unwrap()["runs"][0]["status"],
        "completed"
    );
    assert!(rt.ready_agents(0).unwrap().is_empty());
}

#[test]
fn agent_rejection_is_structured() {
    let dir = tempdir().unwrap();
    let rt = common::worker_with(&dir.path().join("a.sqlite"), Config::default()).unwrap();
    let e = rt.send(KEY, "x", json!({"op": "nonsense"})).unwrap_err();
    assert_eq!(e.status(), 422);
}

#[test]
fn pending_sibling_wakes_only_after_uncertain_effect_is_resolved() {
    let dir = tempdir().unwrap();
    let rt = common::worker_with(&dir.path().join("a.sqlite"), Config::default()).unwrap();
    for (id, cmd) in [
        ("start", json!({"op":"start","run_id":"r","prompt":"work"})),
        ("model", json!({"op":"claim","call_id":"r:1"})),
        (
            "reply",
            json!({"op":"model_result","call_id":"r:1","text":"","tools":[{"op":"exec","command":"echo ok"},{"op":"read_file","path":"result"}]}),
        ),
        ("exec", json!({"op":"claim","call_id":"r:2"})),
        (
            "legacy-plan",
            json!({"op":"sandbox_plan","call_id":"r:2","execution":{"tenant":"acme","name":"ro-0123456789abcdef0123456789abcdef"}}),
        ),
        ("lost", json!({"op":"mark_unknown","call_id":"r:2"})),
    ] {
        rt.send(KEY, id, cmd).unwrap();
    }
    // Legacy cleanup evidence must survive without waking a native worker.
    assert_eq!(
        rt.inspect(KEY).unwrap().unwrap()["calls"][1]["cleanup_pending"],
        true
    );
    assert!(rt.ready_agents(0).unwrap().is_empty());
    rt.send(KEY, "resolve", json!({"op":"resolve_sandbox","call_id":"r:2","actor":"ops","reason":"verified","text":"ok","exit_code":0})).unwrap();
    assert_eq!(
        rt.wake_state(KEY).unwrap().unwrap()["pending"]["claimable"],
        json!(["r:3"])
    );
}

mod common;

#[test]
fn cold_recovery_reads_shell_changes_and_receipt_at_the_same_publication() {
    use common::{Fault, Faulty};
    const CHILD_DB: &str = "RO_TEST_SHELL_COMMIT_DB";
    let base = regional_agent::workspace_digest(&[("input".into(), "b\na\n".into())].into());
    let completion = json!({"op":"workspace_result","call_id":"sort:2","text":"","exit_code":0,
        "base_digest":base,"changes":{"sorted":"a\nb\n","input":null}});
    if let Some(db) = std::env::var_os(CHILD_DB) {
        let db = std::path::Path::new(&db);
        let backend = Faulty::open(db);
        let rt =
            Runtime::open_with_backend(backend.clone(), db.parent().unwrap(), Default::default())
                .unwrap();
        backend.set(if std::env::var("RO_TEST_SHELL_AFTER").unwrap() == "1" {
            Fault::ExitAfterCommit
        } else {
            Fault::ExitBeforeCommit
        });
        rt.send(KEY, "publish", completion).unwrap();
        panic!("fault failed to terminate worker");
    }
    for committed in [false, true] {
        let dir = tempdir().unwrap();
        let db = dir.path().join("authority");
        let rt = Runtime::open(&db).unwrap();
        let batch = json!({"op":"run_tools","run_id":"sort","tools":[
            {"op":"write_file","path":"input","content":"b\na\n"},
            {"op":"exec","command":"sort input > sorted"},
            {"op":"read_file","path":"sorted"}]});
        rt.send(KEY, "start", batch.clone()).unwrap();
        assert!(rt.send(KEY, "repeat", batch).unwrap()["reply"]["status"] == "active");
        for id in ["sort:1", "sort:2"] {
            rt.send(KEY, id, json!({"op":"claim","call_id":id}))
                .unwrap();
        }
        let mut stale = completion.clone();
        stale["base_digest"] = json!("stale");
        assert!(rt.send(KEY, "stale", stale).is_err());
        drop(rt);
        // Terminate a separate OS process inside Backend::publish with no runtime cleanup.
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "cold_recovery_reads_shell_changes_and_receipt_at_the_same_publication",
            ])
            .env(CHILD_DB, &db)
            .env("RO_TEST_SHELL_AFTER", if committed { "1" } else { "0" })
            .output()
            .unwrap();
        assert_eq!(
            child.status.code(),
            Some(83),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
        let cold = Runtime::open(&db).unwrap();
        let state = cold.inspect(KEY).unwrap().unwrap();
        assert_eq!(cold.receipt(KEY, "publish").unwrap().is_some(), committed);
        assert_eq!(
            state["calls"][1]["status"],
            if committed { "completed" } else { "started" }
        );
        if committed {
            assert_eq!(state["files"], json!({"sorted":"a\nb\n"}));
            assert!(
                !cold
                    .send_fresh(KEY, "publish", completion.clone())
                    .unwrap()
                    .0
            );
            cold.send(KEY, "read", json!({"op":"claim","call_id":"sort:3"}))
                .unwrap();
            let finished = cold.inspect(KEY).unwrap().unwrap();
            assert_eq!(finished["calls"][2]["result"]["content"], "a\nb\n");
            assert_eq!(finished["runs"][0]["status"], "completed");
        } else {
            assert_eq!(state["files"], json!({"input":"b\na\n"}));
            cold.send(KEY, "cancel", json!({"op":"cancel","run_id":"sort"}))
                .unwrap();
            assert_eq!(
                cold.send(KEY, "late", completion.clone()).unwrap()["reply"]["accepted"],
                false
            );
            assert_eq!(cold.inspect(KEY).unwrap().unwrap()["files"], state["files"]);
        }
    }
}
