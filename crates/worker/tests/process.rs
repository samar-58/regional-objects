//! Exercise the same companion process operators start alongside regional-server.
use regional_runtime::Runtime;
use serde_json::json;
use std::{
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};

fn file_batch() -> serde_json::Value {
    json!({"op":"run_tools","run_id":"run","tools":[
        {"op":"write_file","path":"demo.txt","content":"hello"},
        {"op":"read_file","path":"demo.txt"}
    ]})
}

struct Worker(Child);
impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[test]
fn stale_remote_dispatch_configuration_fails_before_opening_the_authority() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("worker.sqlite");
    let result = Command::new(env!("CARGO_BIN_EXE_regional-worker"))
        .env_clear()
        .env("REGIONAL_DB", &db)
        .env("REGIONAL_MODEL", "external")
        .env("REGIONAL_DAYTONA_CONFIG", "removed.json")
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr)
        .contains("remote command execution has been retired"));
    assert!(!db.exists());
}

#[cfg(not(feature = "scripted-model"))]
#[test]
fn scripted_model_requires_the_demo_feature() {
    let result = Command::new(env!("CARGO_BIN_EXE_regional-worker"))
        .env_clear()
        .env("REGIONAL_MODEL", "scripted")
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("requires the scripted-model feature"));
}

#[cfg(not(feature = "github"))]
#[test]
fn disabled_github_integration_rejects_grants_at_startup() {
    let result = Command::new(env!("CARGO_BIN_EXE_regional-worker"))
        .env_clear()
        .env("REGIONAL_MODEL", "external")
        .env("REGIONAL_GITHUB_CONFIG", "grants.json")
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("requires the github feature"));
}

#[cfg(unix)]
#[test]
fn shared_worker_waits_before_claiming_and_restores_queued_work_after_restart() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("regional.sqlite");
    let pause = dir.path().join("pause");
    let routes = dir.path().join("routes");
    let pools = dir.path().join("pools");
    let runner = |name: &str, wait: &str| {
        let executable = dir.path().join(name);
        let result = json!({"text":name,"files":{},"exit_code":0});
        fs::write(
            &executable,
            format!("#!/bin/sh\ncat >/dev/null\n{wait}\necho '{result}'\n"),
        )
        .unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        let file = executable.with_extension("json");
        fs::write(
            &file,
            json!({"embedded_v8":executable,"tenants":["a","b"]}).to_string(),
        )
        .unwrap();
        json!({"pool":name,"guest_config":file})
    };
    fs::write(
        &pools,
        json!([
            runner(
                "shell",
                r#"while test -f "$0" && ! test -f "$0.release"; do sleep 0.05; done"#
            ),
            runner("build", "")
        ])
        .to_string(),
    )
    .unwrap();
    fs::write(
        &routes,
        json!([
            {"tenant":"a","agent":"source","pool":"shell","profile":"busybox"},
            {"tenant":"b","agent":"cancel","pool":"build","profile":"busybox"},
            {"tenant":"b","agent":"checks","pool":"build","profile":"busybox"}
        ])
        .to_string(),
    )
    .unwrap();
    let rt = Runtime::open(&db).unwrap();
    let source = "agent/a/source";
    let checks = "agent/b/checks";
    let cancel = "agent/b/cancel";
    let unknown = "agent/b/unassigned";
    for key in [source, checks, cancel, unknown] {
        rt.send(
            key,
            "start",
            json!({"op":"run_tools","run_id":"r","tools":[{"op":"exec","command":"echo test"}]}),
        )
        .unwrap();
    }
    let launch = || {
        Worker(
            Command::new(env!("CARGO_BIN_EXE_regional-worker"))
                .env_clear()
                .env("REGIONAL_DB", &db)
                .env("REGIONAL_MODEL", "external")
                .env("REGIONAL_WORKERS", "1")
                .env("REGIONAL_PAUSE_FILE", &pause)
                .env("REGIONAL_WORKER_ROUTES", &routes)
                .env("REGIONAL_WORKER_POOLS", &pools)
                .spawn()
                .unwrap(),
        )
    };
    let call = |key| rt.inspect(key).unwrap().unwrap()["calls"][0].clone();
    let wait = |key, state: &str| {
        let deadline = Instant::now() + Duration::from_secs(15);
        while call(key)["status"] != state {
            assert!(Instant::now() < deadline, "{key} did not reach {state}");
            thread::sleep(Duration::from_millis(20));
        }
    };
    let first = launch();
    wait(source, "started");
    thread::sleep(Duration::from_millis(750)); // allow another discovery tick
    for key in [checks, cancel, unknown] {
        let waiting = call(key);
        assert_eq!(waiting["status"], "pending");
        assert!(waiting["offline"].is_null());
    }
    rt.send(cancel, "stop", json!({"op":"cancel","run_id":"r"}))
        .unwrap();
    fs::write(&pause, []).unwrap();
    fs::write(dir.path().join("shell.release"), []).unwrap();
    wait(source, "completed");
    assert_eq!(call(source)["result"]["text"], "shell");
    drop(first);
    assert_eq!(call(checks)["status"], "pending");
    fs::remove_file(&pause).unwrap();
    let _replacement = launch();
    wait(checks, "completed");
    assert_eq!(call(checks)["result"]["text"], "build");
    assert_eq!(call(checks)["offline"]["attempt"], 1);
    assert_eq!(
        rt.inspect(cancel).unwrap().unwrap()["runs"][0]["status"],
        "cancelled"
    );
    assert_eq!(call(unknown)["status"], "pending");
}

#[test]
fn paused_worker_resumes_and_drains() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("regional.sqlite");
    let pause = dir.path().join("paused");
    std::fs::write(&pause, []).unwrap();
    let r = Runtime::open(&db).unwrap();
    let key = "agent/tenant/demo";
    r.send(key, "start", file_batch()).unwrap();
    let mut child = Worker(
        Command::new(env!("CARGO_BIN_EXE_regional-worker"))
            .env("REGIONAL_DB", &db)
            .env("REGIONAL_BACKEND", "sqlite")
            .env("REGIONAL_MODEL", "external")
            .env("REGIONAL_PAUSE_FILE", &pause)
            .env_remove("REGIONAL_RUNTIME_URL")
            .env_remove("REGIONAL_WORKER_TOKEN")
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
            .env_remove("REGIONAL_RUNTIME_URL")
            .env_remove("REGIONAL_WORKER_TOKEN");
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

#[tokio::test]
async fn host_batches_yield_to_a_peer_and_resume_after_process_loss() {
    use axum::{
        extract::Request,
        middleware::{self, Next},
    };
    use regional_server::{router, App, Entry, Limits};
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
    // Pause at the peer's actual claim. An event-driven worker can finish
    // another batch before the test's next observation of the peer.
    let owner = App::new(
        Runtime::open(&db).unwrap(),
        vec![Entry::tenant("a", TENANT_TOKEN)],
        Limits::default(),
        None,
        Some(WORKER_TOKEN),
    )
    .unwrap();
    let pause = dir.path().join("pause");
    let marker = pause.clone();
    let api = router(owner).layer(middleware::from_fn(move |req: Request, next: Next| {
        if req.uri().path() == "/internal/v1/objects/agent/b/peer/send" {
            std::fs::write(&marker, []).unwrap();
        }
        next.run(req)
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, api).await.unwrap() });
    let spawn = || {
        Worker(
            Command::new(env!("CARGO_BIN_EXE_regional-worker"))
                .env_clear()
                .env("REGIONAL_RUNTIME_URL", &url)
                .env("REGIONAL_WORKER_TOKEN", WORKER_TOKEN)
                .env("REGIONAL_PAUSE_FILE", &pause)
                .env("REGIONAL_MODEL", "external")
                .env("REGIONAL_WORKERS", "1")
                .spawn()
                .unwrap(),
        )
    };
    async fn wait_for(rt: &Runtime, key: &str) -> serde_json::Value {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let state = rt.inspect(key).unwrap().unwrap();
            if state["runs"][0]["status"] == "completed" {
                return state;
            }
            assert!(Instant::now() < deadline, "run stalled");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    let first = spawn();
    wait_for(&rt, peer).await;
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
    std::fs::remove_file(&pause).unwrap();
    let _replacement = spawn();
    let finished = wait_for(&rt, large).await;
    assert_eq!(finished["files"]["note"], "7");
    assert_eq!(finished["calls"].as_array().unwrap().len(), 8);
    assert!(finished["calls"]
        .as_array()
        .unwrap()
        .iter()
        .all(|c| c["result"]["ok"] == true));
    assert_eq!(rt.send(large, "batch", command).unwrap(), receipt);
    server.abort();
}

const WORKER_TOKEN: &str = "wwwwwwwwwwwwwwwwwwwwwwwwwwwwwwww";
const TENANT_TOKEN: &str = "tttttttttttttttttttttttttttttttt";

#[test]
fn partial_remote_configuration_fails_before_opening_a_backend() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("worker.sqlite");
    for (name, value) in [
        ("REGIONAL_WORKER_TOKEN", WORKER_TOKEN),
        ("REGIONAL_RUNTIME_URL", "http://127.0.0.1:9"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_regional-worker"))
            .env_clear()
            .env("REGIONAL_DB", &db)
            .env(name, value)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("must be set together"));
        assert!(!db.exists());
    }
}

async fn remote_worker_run(runtime: Runtime, dir: &std::path::Path) {
    use regional_server::{router, App, Limits};
    use serde_json::Value;
    const OPERATOR: &str = "oooooooooooooooooooooooooooooooo";
    let entries = serde_json::from_value(json!([
        {"tenant":"tenant","token":TENANT_TOKEN,"external_tools":true},
        {"tenant":"tenant","token":OPERATOR,"operator":true,"actor":"ops"}
    ]))
    .unwrap();
    let app = App::new(
        runtime,
        entries,
        Limits::default(),
        None,
        Some(WORKER_TOKEN),
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(app)).await.unwrap() });
    let client = reqwest::Client::new();
    let object = format!("{url}/v1/agent/demo");
    client
        .post(format!("{object}/events"))
        .bearer_auth(TENANT_TOKEN)
        .json(&json!({"event_id":"start","command":file_batch()}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // There is exactly one object in this runtime, so the process histogram
    // measures acquisitions for this agent alone. Public ingress took it once.
    let acquisitions = || async {
        let metrics = client
            .get(format!("{url}/operator/metrics"))
            .bearer_auth(OPERATOR)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        metrics
            .lines()
            .find_map(|line| {
                line.strip_prefix(r#"regional_commit_stage_nanoseconds_count{stage="acquire"} "#)
            })
            .expect("missing acquire stage")
            .parse::<u64>()
            .unwrap()
    };
    assert_eq!(acquisitions().await, 1);
    let db = dir.join("unused-worker-db");
    let mut worker = Worker(
        Command::new(env!("CARGO_BIN_EXE_regional-worker"))
            .env_clear()
            .env("REGIONAL_RUNTIME_URL", &url)
            .env("REGIONAL_WORKER_TOKEN", WORKER_TOKEN)
            .env("REGIONAL_MODEL", "external")
            .env("REGIONAL_BACKEND", "must-never-open")
            .env("REGIONAL_DB", &db)
            .spawn()
            .unwrap(),
    );
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            assert!(
                worker.0.try_wait().unwrap().is_none(),
                "remote worker exited"
            );
            let state: Value = client
                .get(&object)
                .bearer_auth(TENANT_TOKEN)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["runs"][0]["status"] == "completed" {
                assert_eq!(state["files"]["demo.txt"], "hello");
                break;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .expect("remote worker did not finish the tool batch");
    assert_eq!(
        acquisitions().await,
        1,
        "agent ownership moved during effect execution"
    );
    assert!(!db.exists());
    drop(worker);
    server.abort();
}

#[tokio::test]
async fn remote_worker_completes_tool_batch_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(&dir.path().join("owner.sqlite")).unwrap();
    remote_worker_run(runtime, dir.path()).await;
}

#[tokio::test]
async fn remote_worker_completes_tool_batch_on_log_with_one_takeover() {
    use regional_runtime::{LogBackend, SqliteAuthority};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let epochs = SqliteAuthority::open(&dir.path().join("epochs"), 1).unwrap();
    let replicas = (0..3)
        .map(|n| {
            Arc::new(
                regional_replica::SqliteReplica::open(dir.path().join(format!("replica-{n}")))
                    .unwrap(),
            ) as Arc<_>
        })
        .collect();
    let runtime = Runtime::open_with_backend(
        Arc::new(LogBackend::new(Arc::new(epochs), replicas)),
        &dir.path().join("cache"),
        Default::default(),
    )
    .unwrap();
    remote_worker_run(runtime, dir.path()).await;
}
