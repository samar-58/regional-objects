//! The scripted `demo:approval` run parks across a worker replacement and
//! resumes only after the public decision.
use regional_runtime::Runtime;
use serde_json::{json, Value};
use std::{
    path::Path,
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};

struct Worker(Child);
impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn spawn(db: &Path) -> Worker {
    Worker(
        Command::new(env!("CARGO_BIN_EXE_regional-worker"))
            .env("REGIONAL_DB", db)
            .env("REGIONAL_BACKEND", "sqlite")
            .env("REGIONAL_MODEL", "scripted")
            .env_remove("REGIONAL_PAUSE_FILE")
            .env_remove("REGIONAL_RUNTIME_URL")
            .env_remove("REGIONAL_WORKER_TOKEN")
            .env_remove("REGIONAL_DAYTONA_CONFIG")
            .spawn()
            .unwrap(),
    )
}
fn wait(r: &Runtime, key: &str, what: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let s = r.inspect(key).unwrap().unwrap();
        if done(&s) {
            return s;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}: {s}"
        );
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn scripted_approval_parks_through_worker_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("regional.sqlite");
    let r = Runtime::open(&db).unwrap();
    let key = "agent/tenant/deploy";
    r.send(
        key,
        "start",
        json!({"op":"start","run_id":"run","prompt":"demo:approval"}),
    )
    .unwrap();
    let first = spawn(&db);
    let parked = wait(&r, key, "parked approval", |s| {
        s["calls"][1]["status"] == "awaiting"
    });
    assert_eq!(
        parked["calls"][1]["tool"],
        json!({"op":"request_approval","prompt":"Approve the demo deploy?"})
    );
    drop(first); // Deploy: the old worker is gone while the run is parked.
    assert!(r.ready_agents(0).unwrap().is_empty());
    assert_eq!(r.wake_state(key).unwrap().unwrap()["pending"], Value::Null);
    r.send(
        key,
        "approve",
        json!({"op":"decide_approval","call_id":"run:2","approved":true}),
    )
    .unwrap();
    assert_eq!(r.ready_agents(0).unwrap(), [key]);
    let _second = spawn(&db);
    let done = wait(&r, key, "completion", |s| {
        s["runs"][0]["status"] == "completed"
    });
    let transcript = done["runs"][0]["transcript"].as_array().unwrap();
    assert_eq!(transcript.len(), 4);
    assert_eq!(transcript[2]["result"], json!({"approved":true}));
    assert_eq!(done["calls"].as_array().unwrap().len(), 3);
}
