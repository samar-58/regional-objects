//! Exercise the same companion process operators start alongside regional-server.
use regional_runtime::Runtime;
use serde_json::json;
use std::{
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
#[test]
fn paused_worker_resumes_and_drains() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("regional.sqlite");
    let pause = dir.path().join("paused");
    std::fs::write(&pause, []).unwrap();
    let r = Runtime::open(&db).unwrap();
    let key = "agent/tenant/demo";
    r.send(
        key,
        "start",
        json!({"op":"start","run_id":"run","prompt":"demo:file"}),
    )
    .unwrap();
    let mut child = Worker(
        Command::new(env!("CARGO_BIN_EXE_regional-worker"))
            .env("REGIONAL_DB", &db)
            .env("REGIONAL_BACKEND", "sqlite")
            .env("REGIONAL_MODEL", "scripted")
            .env("REGIONAL_PAUSE_FILE", &pause)
            .env_remove("REGIONAL_DAYTONA_CONFIG")
            .spawn()
            .unwrap(),
    );
    thread::sleep(Duration::from_millis(750));
    assert!(child.0.try_wait().unwrap().is_none());
    assert_eq!(
        r.inspect(key).unwrap().unwrap()["calls"][0]["status"],
        "pending"
    );
    std::fs::remove_file(pause).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let s = r.inspect(key).unwrap().unwrap();
        if s["runs"][0]["status"] == "completed" {
            assert_eq!(s["files"]["demo.txt"], "hello");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "worker did not finish queued run"
        );
        thread::sleep(Duration::from_millis(100));
    }
    let status = Command::new("kill")
        .args(["-TERM", &child.0.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        assert!(Instant::now() < deadline, "worker did not drain");
        thread::sleep(Duration::from_millis(100));
    }
}
