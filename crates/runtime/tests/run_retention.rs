#![cfg(feature = "agent")]
use regional_runtime::{Config, Runtime};
use serde_json::json;
use tempfile::tempdir;

#[test]
fn a_hundred_runs_keep_workspace_and_replay_safety_across_cold_workers() {
    let dir = tempdir().unwrap();
    let authority = dir.path().join("authority.sqlite");
    let key = "agent/acme/long-lived";
    let mut rt = Runtime::open_worker(&authority, Config::default()).unwrap();
    let original = json!({"op":"run_tools","run_id":"r0","tools":[{"op":"write_file","path":"keep","content":"hello"}]});
    let receipt = rt.send(key, "start-0", original.clone()).unwrap();
    rt.send(key, "claim-0", json!({"op":"claim","call_id":"r0:1"}))
        .unwrap();
    let mut dispatches = 0;
    for n in 1..100 {
        if n % 25 == 0 {
            drop(rt);
            rt = Runtime::open_worker(&authority, Config::default()).unwrap();
        }
        let run = format!("r{n}");
        let call = format!("{run}:1");
        rt.send(
            key,
            &format!("start-{n}"),
            json!({"op":"start","run_id":run,"prompt":"hello"}),
        )
        .unwrap();
        let (fresh, claim) = rt
            .send_fresh(
                key,
                &format!("claim-{n}"),
                json!({"op":"claim","call_id":call}),
            )
            .unwrap();
        assert!(fresh && claim["reply"]["claimed"] == true);
        dispatches += 1;
        rt.send(
            key,
            &format!("finish-{n}"),
            json!({"op":"model_result","call_id":call,"text":"done","tools":[]}),
        )
        .unwrap();
    }
    drop(rt);
    let rt = Runtime::open_worker(&authority, Config::default()).unwrap();
    assert_eq!(
        rt.send_fresh(key, "start-0", original.clone()).unwrap(),
        (false, receipt)
    );
    assert_eq!(
        rt.send(key, "retry-external", original).unwrap()["reply"]["status"],
        "completed"
    );
    assert_eq!(
        rt.send(
            key,
            "retry-model",
            json!({"op":"start","run_id":"r1","prompt":"hello"})
        )
        .unwrap()["reply"]["status"],
        "completed"
    );
    assert_eq!(
        rt.send(
            key,
            "conflict",
            json!({"op":"start","run_id":"r1","prompt":"changed"})
        )
        .unwrap_err()
        .status(),
        422
    );
    assert_eq!(
        rt.inspect_agent_run(key, "r1").unwrap().unwrap(),
        json!({
            "run_id":"r1", "status":"completed", "archived":true, "calls":[]
        })
    );
    let latest = rt.inspect_agent_run(key, "r99").unwrap().unwrap();
    assert_eq!(latest["archived"], false);
    assert_eq!(latest["calls"][0]["call_id"], "r99:1");
    assert_eq!(dispatches, 99);
    assert!(rt.ready_agents(0).unwrap().is_empty());
    let state = rt.inspect(key).unwrap().unwrap();
    assert_eq!(state["archived_runs"], 68);
    assert_eq!(state["runs"].as_array().unwrap().len(), 32);
    assert_eq!(state["files"]["keep"], "hello");
    let all_bytes = serde_json::to_vec(&state).unwrap().len();
    let run_bytes = serde_json::to_vec(&latest).unwrap().len();
    assert!(run_bytes < all_bytes);
    println!("Serialized JSON bytes after 100 runs: object={all_bytes}, latest run={run_bytes}");
}
