#![cfg(feature = "agent")]
//! An agent parks on a human approval across a worker restart without
//! becoming ready, then continues only through the public decision.
mod common;

use regional_runtime::{Config, Runtime};
use serde_json::{json, Value};
use tempfile::tempdir;

const KEY: &str = "agent/acme/deployer";

fn worker(path: &std::path::Path) -> Runtime {
    common::worker_with(path, Config::default()).unwrap()
}

fn decide(call_id: &str, approved: bool) -> Value {
    json!({"op":"decide_approval","call_id":call_id,"approved":approved})
}

/// Start a run and record a model reply that requests approval as `r:2`.
fn park(rt: &Runtime) {
    rt.send(
        KEY,
        "start",
        json!({"op":"start","run_id":"r","prompt":"deploy"}),
    )
    .unwrap();
    let (fresh, claim) = rt
        .send_fresh(KEY, "claim-1", json!({"op":"claim","call_id":"r:1"}))
        .unwrap();
    assert!(fresh && claim["reply"]["claimed"] == true);
    rt.send(
        KEY,
        "model-1",
        json!({"op":"model_result","call_id":"r:1","text":"Ready to deploy",
               "tools":[{"op":"request_approval","prompt":"Deploy v2?"}]}),
    )
    .unwrap();
}

fn assert_parked(rt: &Runtime) {
    assert!(rt.ready_agents(0).unwrap().is_empty());
    let wake = rt.wake_state(KEY).unwrap().unwrap();
    assert_eq!(wake["pending"], Value::Null, "{wake}");
    assert_eq!(wake["next_alarm"], Value::Null, "{wake}");
    let view = rt.inspect(KEY).unwrap().unwrap();
    assert_eq!(view["runs"][0]["status"], "active");
    assert_eq!(view["calls"][1]["status"], "awaiting");
    assert!(!view["calls"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c["status"] == "pending"
            || c["status"] == "started"
            || c["cleanup_pending"] == true));
}

#[test]
fn parked_run_survives_worker_loss_and_resumes_on_approval() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    {
        let rt = worker(&path);
        park(&rt);
        assert_parked(&rt);
    } // Worker and its local copies are gone.
    let rt = worker(&path);
    assert_parked(&rt);
    // A driver probing the parked call cannot dispatch it.
    let (_, claim) = rt
        .send_fresh(KEY, "probe", json!({"op":"claim","call_id":"r:2"}))
        .unwrap();
    assert_eq!(claim["reply"], json!({"claimed":false}));
    assert_parked(&rt);

    let (fresh, receipt) = rt.send_fresh(KEY, "approve", decide("r:2", true)).unwrap();
    assert!(fresh);
    assert_eq!(
        receipt["reply"],
        json!({"accepted":true,"status":"completed","approved":true})
    );
    assert_eq!(rt.ready_agents(0).unwrap(), [KEY]);
    assert_eq!(
        rt.wake_state(KEY).unwrap().unwrap()["pending"]["claimable"],
        json!(["r:3"])
    );
    // Same event replays; a new event with the same decision is a no-op.
    let (fresh, replay) = rt.send_fresh(KEY, "approve", decide("r:2", true)).unwrap();
    assert!(!fresh);
    assert_eq!(replay, receipt);
    assert_eq!(
        rt.send(KEY, "approve-again", decide("r:2", true)).unwrap()["reply"]["accepted"],
        false
    );
    // The opposite decision conflicts and changes nothing.
    let e = rt
        .send(KEY, "decline-late", decide("r:2", false))
        .unwrap_err();
    assert_eq!(e.status(), 422);
    let view = rt.inspect(KEY).unwrap().unwrap();
    assert_eq!(view["calls"].as_array().unwrap().len(), 3);
    assert_eq!(
        view["runs"][0]["transcript"][2],
        json!({"role":"tool","call_id":"r:2","result":{"approved":true}})
    );

    let (_, claim) = rt
        .send_fresh(KEY, "claim-3", json!({"op":"claim","call_id":"r:3"}))
        .unwrap();
    assert_eq!(claim["reply"]["transcript"].as_array().unwrap().len(), 3);
    rt.send(
        KEY,
        "model-3",
        json!({"op":"model_result","call_id":"r:3","text":"Deployed","tools":[]}),
    )
    .unwrap();
    assert_eq!(
        rt.inspect(KEY).unwrap().unwrap()["runs"][0]["status"],
        "completed"
    );
    assert!(rt.ready_agents(0).unwrap().is_empty());
}

#[test]
fn decline_ends_the_run_without_waking() {
    let dir = tempdir().unwrap();
    let rt = worker(&dir.path().join("a.sqlite"));
    park(&rt);
    assert_eq!(
        rt.send(KEY, "decline", decide("r:2", false)).unwrap()["reply"]["accepted"],
        true
    );
    assert!(rt.ready_agents(0).unwrap().is_empty());
    let view = rt.inspect(KEY).unwrap().unwrap();
    assert_eq!(view["runs"][0]["status"], "completed");
    assert_eq!(view["calls"].as_array().unwrap().len(), 2);
    assert_eq!(
        rt.send(KEY, "approve", decide("r:2", true))
            .unwrap_err()
            .status(),
        422
    );
}

#[test]
fn cancellation_wins_against_a_late_decision() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    park(&worker(&path));
    let rt = worker(&path);
    rt.send(KEY, "cancel", json!({"op":"cancel","run_id":"r"}))
        .unwrap();
    assert_eq!(
        rt.send(KEY, "approve", decide("r:2", true)).unwrap()["reply"],
        json!({"accepted":false,"status":"cancelled"})
    );
    assert!(rt.ready_agents(0).unwrap().is_empty());
    assert_eq!(rt.wake_state(KEY).unwrap().unwrap()["pending"], Value::Null);
    let view = rt.inspect(KEY).unwrap().unwrap();
    assert_eq!(view["runs"][0]["status"], "cancelled");
    assert_eq!(view["calls"][1]["status"], "cancelled");
    assert_eq!(view["calls"].as_array().unwrap().len(), 2);
}
