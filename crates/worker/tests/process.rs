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

#[cfg(feature = "http-model")]
#[test]
fn http_model_configuration_is_tenant_scoped_and_validated_at_startup() {
    let dir = tempfile::tempdir().unwrap();
    let secret = "sk-fixture-never-logged-7f3a";
    let entry = |extra: &str| {
        format!(
            r#"{{"acme":{{"endpoint":"https://127.0.0.1:9/v1/chat/completions","token_env":"ACME_MODEL_TOKEN","model":"m","max_requests":8,"max_tokens":512{extra}}}}}"#
        )
    };
    let write = |name: &str, body: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, body).unwrap();
        path
    };
    let legacy = [
        (
            "REGIONAL_MODEL_ENDPOINT",
            "https://127.0.0.1:9/v1/chat/completions",
        ),
        ("REGIONAL_MODEL_TOKEN", secret),
        ("REGIONAL_MODEL_NAME", "m"),
    ];
    type Case<'a> = (&'a str, Vec<(&'a str, String)>, &'a str);
    let cases: Vec<Case> = vec![
        (
            "legacy without tenant",
            legacy.iter().map(|(k, v)| (*k, v.to_string())).collect(),
            "REGIONAL_MODEL_TENANT",
        ),
        (
            "config plus legacy",
            vec![
                (
                    "REGIONAL_MODEL_CONFIG",
                    write("a.json", &entry("")).display().to_string(),
                ),
                ("REGIONAL_MODEL_TOKEN", secret.into()),
                ("ACME_MODEL_TOKEN", secret.into()),
            ],
            "mutually exclusive",
        ),
        (
            "missing token env",
            vec![(
                "REGIONAL_MODEL_CONFIG",
                write("b.json", &entry("")).display().to_string(),
            )],
            "missing ACME_MODEL_TOKEN",
        ),
        (
            "token cap out of range",
            vec![
                (
                    "REGIONAL_MODEL_CONFIG",
                    write("c.json", &entry("").replace("512", "5000"))
                        .display()
                        .to_string(),
                ),
                ("ACME_MODEL_TOKEN", secret.into()),
            ],
            "tenant acme",
        ),
        (
            "request cap out of range",
            vec![
                (
                    "REGIONAL_MODEL_CONFIG",
                    write("d.json", &entry("").replace(":8,", ":65,"))
                        .display()
                        .to_string(),
                ),
                ("ACME_MODEL_TOKEN", secret.into()),
            ],
            "max_requests must be 1..=64",
        ),
        (
            "unknown field",
            vec![
                (
                    "REGIONAL_MODEL_CONFIG",
                    write("e.json", &entry(r#","token":"inline""#))
                        .display()
                        .to_string(),
                ),
                ("ACME_MODEL_TOKEN", secret.into()),
            ],
            "invalid REGIONAL_MODEL_CONFIG",
        ),
    ];
    for (label, vars, expected) in cases {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_regional-worker"));
        cmd.env("REGIONAL_DB", dir.path().join("db.sqlite"))
            .env("REGIONAL_MODEL", "http")
            .env_remove("REGIONAL_DAYTONA_CONFIG");
        for k in [
            "REGIONAL_MODEL_CONFIG",
            "REGIONAL_MODEL_ENDPOINT",
            "REGIONAL_MODEL_TOKEN",
            "REGIONAL_MODEL_NAME",
            "REGIONAL_MODEL_TENANT",
            "ACME_MODEL_TOKEN",
        ] {
            cmd.env_remove(k);
        }
        for (k, v) in vars {
            cmd.env(k, v);
        }
        let out = cmd.output().unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{label}: worker started");
        assert!(stderr.contains(expected), "{label}: {stderr}");
        assert!(
            !stderr.contains(secret) && !stderr.contains("inline"),
            "{label}: {stderr}"
        );
    }
    // Scripted mode refuses a model capability file instead of ignoring it.
    let out = Command::new(env!("CARGO_BIN_EXE_regional-worker"))
        .env("REGIONAL_MODEL", "scripted")
        .env("REGIONAL_MODEL_CONFIG", dir.path().join("a.json"))
        .output()
        .unwrap();
    assert!(!out.status.success());
}

#[test]
fn host_batches_yield_to_a_peer_and_resume_after_process_loss() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("regional.sqlite");
    let rt = Runtime::open(&db).unwrap();
    let large = "agent/a/batch";
    let peer = "agent/b/peer";
    let mut tools = vec![json!({"op":"write_file","path":"note","content":"0"})];
    for n in 1..8 {
        tools.push(json!({"op":"edit_file","path":"note","old_text":(n-1).to_string(),"new_text":n.to_string()}));
    }
    let command = json!({"op":"run_tools","run_id":"r","tools":tools});
    let receipt = rt.send(large, "batch", command.clone()).unwrap();
    rt.send(
        peer,
        "peer",
        json!({"op":"run_tools","run_id":"r","tools":[{"op":"list_files"}]}),
    )
    .unwrap();
    let spawn = || {
        Worker(
            Command::new(env!("CARGO_BIN_EXE_regional-worker"))
                .env_clear()
                .env("REGIONAL_DB", &db)
                .env("REGIONAL_MODEL", "external")
                .env("REGIONAL_WORKERS", "1")
                .spawn()
                .unwrap(),
        )
    };
    let wait_for = |key: &str| {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let state = rt.inspect(key).unwrap().unwrap();
            if state["runs"][0]["status"] == "completed" {
                return state;
            }
            assert!(Instant::now() < deadline, "run stalled");
            thread::sleep(Duration::from_millis(10));
        }
    };
    let first = spawn();
    wait_for(peer);
    drop(first); // Kill the worker between admissions of the longer batch.
    let partial = rt.inspect(large).unwrap().unwrap();
    let done = partial["calls"]
        .as_array()
        .unwrap()
        .iter()
        .take_while(|c| c["status"] == "completed")
        .count();
    assert!((1..=4).contains(&done));
    assert_eq!(partial["files"]["note"], (done - 1).to_string());
    let _replacement = spawn();
    let finished = wait_for(large);
    assert_eq!(finished["files"]["note"], "7");
    assert_eq!(finished["calls"].as_array().unwrap().len(), 8);
    assert!(finished["calls"]
        .as_array()
        .unwrap()
        .iter()
        .all(|c| c["result"]["ok"] == true));
    assert_eq!(rt.send(large, "batch", command).unwrap(), receipt);
}
