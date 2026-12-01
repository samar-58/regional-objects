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
    let rt = Runtime::open_worker(&path, Config::default()).unwrap();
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
    let rt = Runtime::open_worker(&dir.path().join("a.sqlite"), Config::default()).unwrap();
    let e = rt.send(KEY, "x", json!({"op": "nonsense"})).unwrap_err();
    assert_eq!(e.status(), 422);
}
