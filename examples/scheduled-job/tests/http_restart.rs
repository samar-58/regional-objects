use std::{
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use regional_replica::SqliteReplica;
use regional_runtime::{Config, LogBackend, Runtime, SqliteAuthority};
use regional_server::{serve_until, App, Entry, Limits};
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use tokio::sync::oneshot;

const TENANT_TOKEN: &str = "tttttttttttttttttttttttttttttttt";
const OTHER_TOKEN: &str = "uuuuuuuuuuuuuuuuuuuuuuuuuuuuuuuu";
const OPERATOR_TOKEN: &str = "oooooooooooooooooooooooooooooooo";
const WORKER_TOKEN: &str = "wwwwwwwwwwwwwwwwwwwwwwwwwwwwwwww";

const GRANTS: &str = r#"[
    {"tenant":"acme","objects":[{"kind":"job","name":"nightly"}]},
    {"tenant":"other","objects":[]}
]"#;

fn entries() -> Vec<Entry> {
    vec![
        Entry::tenant("acme", TENANT_TOKEN),
        Entry::tenant("other", OTHER_TOKEN),
        Entry::operator("acme", OPERATOR_TOKEN, "ops"),
    ]
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_secs() as i64
}

async fn spawn_server(
    app: Arc<App>,
) -> (
    String,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), String>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        serve_until(listener, app, async {
            let _ = rx.await;
        })
        .await
        .map_err(|e| e.to_string())
    });
    (base, tx, handle)
}

async fn wait_ready(client: &Client, base: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(resp) = client.get(format!("{base}/ready")).send().await {
            if resp.status() == StatusCode::OK {
                return;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "server did not become ready"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn open_sqlite_app(db: &Path) -> Arc<App> {
    App::with_registry(
        db,
        scheduled_job::job_only_registry(),
        entries(),
        Limits::default(),
        Some(GRANTS),
        Some(WORKER_TOKEN),
    )
    .unwrap()
}

#[tokio::test]
async fn register_send_restart_recover_receipt_and_alarm_over_http() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("jobs.sqlite");
    let client = Client::new();

    // Start first service instance with the custom ScheduledJob registry.
    let app1 = open_sqlite_app(&db);
    let (base1, stop1, task1) = spawn_server(app1.clone()).await;
    wait_ready(&client, &base1).await;

    // 1. Unauthorized object names and cross-tenant access are denied (403) without creating storage.
    let run_at = unix_now() + 2;
    let schedule_body = json!({
        "event_id": "sched-1",
        "command": {
            "op": "schedule",
            "job_id": "cleanup-1",
            "run_at": run_at,
            "payload": {"bucket": "logs"}
        }
    });
    for (url, token) in [
        (format!("{base1}/v1/job/ungranted/events"), TENANT_TOKEN),
        (format!("{base1}/v1/job/nightly/events"), OTHER_TOKEN),
    ] {
        let resp = client
            .post(&url)
            .bearer_auth(token)
            .json(&schedule_body)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "{url}");
    }
    for url in [
        format!("{base1}/v1/job/ungranted"),
        format!("{base1}/v1/job/ungranted/receipts/sched-1"),
        format!("{base1}/v1/job/ungranted/events"),
    ] {
        let resp = client
            .get(&url)
            .bearer_auth(TENANT_TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "{url}");
    }

    // 2. Internal-only, alarm-only, and unknown commands are denied on public HTTP (403).
    for (event_id, command) in [
        (
            "int-1",
            json!({"op": "record_note", "job_id": "cleanup-1", "note": "forged"}),
        ),
        (
            "alm-1",
            json!({"op": "run", "job_id": "cleanup-1", "generation": 1}),
        ),
        ("unk-1", json!({"op": "unknown_op"})),
    ] {
        let resp = client
            .post(format!("{base1}/v1/job/nightly/events"))
            .bearer_auth(TENANT_TOKEN)
            .json(&json!({"event_id": event_id, "command": command}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "{event_id}");
    }
    // None of the denied requests created object storage.
    assert!(app1
        .runtime()
        .inspect("job/acme/nightly")
        .unwrap()
        .is_none());
    assert!(app1
        .runtime()
        .inspect("job/acme/ungranted")
        .unwrap()
        .is_none());

    // 3. Authorized public schedule succeeds over HTTP and returns a durable receipt.
    let resp = client
        .post(format!("{base1}/v1/job/nightly/events"))
        .bearer_auth(TENANT_TOKEN)
        .json(&schedule_body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let receipt: Value = resp.json().await.unwrap();
    assert_eq!(receipt["event_id"], "sched-1");
    assert_eq!(receipt["status"], "applied");
    assert_eq!(receipt["reply"]["status"], "scheduled");
    assert_eq!(receipt["reply"]["generation"], 1);

    // 4. Internal-only command works via the authenticated worker API, while alarm-only fails (400).
    let internal_note = client
        .post(format!("{base1}/internal/v1/objects/job/acme/nightly/send"))
        .bearer_auth(WORKER_TOKEN)
        .json(&json!({
            "event_id": "worker-note-1",
            "command": {"op": "record_note", "job_id": "cleanup-1", "note": "verified by worker"}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(internal_note.status(), StatusCode::OK);
    let note_body: Value = internal_note.json().await.unwrap();
    assert_eq!(note_body["fresh"], true);

    let internal_alarm = client
        .post(format!("{base1}/internal/v1/objects/job/acme/nightly/send"))
        .bearer_auth(WORKER_TOKEN)
        .json(&json!({
            "event_id": "worker-run-1",
            "command": {"op": "run", "job_id": "cleanup-1", "generation": 1}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(internal_alarm.status(), StatusCode::BAD_REQUEST);

    // 5. Gracefully stop the first service and drop its runtime cache completely.
    let _ = stop1.send(());
    task1.await.unwrap().unwrap();
    drop(app1);

    // 6. Restart on the same authority file with a fresh worker instance.
    let app2 = open_sqlite_app(&db);
    let (base2, stop2, task2) = spawn_server(app2.clone()).await;
    wait_ready(&client, &base2).await;

    // Recover the original receipt and verify idempotent replay across restart.
    let recovered: Value = client
        .get(format!("{base2}/v1/job/nightly/receipts/sched-1"))
        .bearer_auth(TENANT_TOKEN)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(recovered, receipt);

    let replayed: Value = client
        .post(format!("{base2}/v1/job/nightly/events"))
        .bearer_auth(TENANT_TOKEN)
        .json(&schedule_body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replayed, receipt);

    // Public history exposes the public event_id and omits the internal worker event_id.
    let history: Value = client
        .get(format!("{base2}/v1/job/nightly/events?after=0&limit=10"))
        .bearer_auth(TENANT_TOKEN)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(history["events"][0]["event_id"], "sched-1");
    assert!(history["events"][1].get("event_id").is_none());

    // 7. Wait for the restarted service's alarm scheduler to fire the persisted alarm.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let state = loop {
        let state: Value = client
            .get(format!("{base2}/v1/job/nightly"))
            .bearer_auth(TENANT_TOKEN)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        if state["status"] == "completed" {
            break state;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "persisted job alarm did not fire after restart: {state}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(state["job_id"], "cleanup-1");
    assert_eq!(state["runs_completed"], 1);
    assert_eq!(state["notes"], json!(["verified by worker"]));

    // Operator metrics reflect the custom object's activity without requiring agent routes.
    let metrics = client
        .get(format!("{base2}/operator/metrics"))
        .bearer_auth(OPERATOR_TOKEN)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics.contains("regional_commit_stage_nanoseconds_count"));

    let _ = stop2.send(());
    task2.await.unwrap().unwrap();
}

#[tokio::test]
async fn cancel_over_http_prevents_alarm_execution_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cancel.sqlite");
    let client = Client::new();

    let app1 = open_sqlite_app(&db);
    let (base1, stop1, task1) = spawn_server(app1.clone()).await;
    wait_ready(&client, &base1).await;

    let run_at = unix_now() + 3600;
    client
        .post(format!("{base1}/v1/job/nightly/events"))
        .bearer_auth(TENANT_TOKEN)
        .json(&json!({
            "event_id": "s1",
            "command": {"op": "schedule", "job_id": "j1", "run_at": run_at}
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let cancelled: Value = client
        .post(format!("{base1}/v1/job/nightly/events"))
        .bearer_auth(TENANT_TOKEN)
        .json(&json!({
            "event_id": "c1",
            "command": {"op": "cancel", "job_id": "j1"}
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cancelled["reply"]["status"], "cancelled");

    let _ = stop1.send(());
    task1.await.unwrap().unwrap();
    drop(app1);

    // Restart and tick past the original due time: no alarm fires.
    let app2 = open_sqlite_app(&db);
    let report = app2.runtime().tick_report(run_at + 10).unwrap();
    assert_eq!(report.fired, 0);
    let state = app2.runtime().inspect("job/acme/nightly").unwrap().unwrap();
    assert_eq!(state["status"], "cancelled");
    assert_eq!(state["runs_completed"], 0);
}

#[tokio::test]
async fn scheduled_job_recovers_receipt_and_alarm_on_replicated_log_backend() {
    let dir = tempfile::tempdir().unwrap();
    let client = Client::new();

    let open_log_app = || {
        let epochs = Arc::new(SqliteAuthority::open(&dir.path().join("epochs"), 1).unwrap());
        let replicas = (0..3)
            .map(|n| {
                Arc::new(SqliteReplica::open(dir.path().join(format!("replica-{n}"))).unwrap())
                    as Arc<_>
            })
            .collect();
        let runtime = Runtime::open_with_backend(
            Arc::new(LogBackend::new(epochs, replicas)),
            &dir.path().join("cache"),
            Config {
                registry: scheduled_job::job_only_registry(),
                limits: Default::default(),
            },
        )
        .unwrap();
        App::new(
            runtime,
            entries(),
            Limits::default(),
            Some(GRANTS),
            Some(WORKER_TOKEN),
        )
        .unwrap()
    };

    let app1 = open_log_app();
    let (base1, stop1, task1) = spawn_server(app1.clone()).await;
    wait_ready(&client, &base1).await;

    let run_at = unix_now() + 3600;
    let receipt: Value = client
        .post(format!("{base1}/v1/job/nightly/events"))
        .bearer_auth(TENANT_TOKEN)
        .json(&json!({
            "event_id": "log-sched-1",
            "command": {"op": "schedule", "job_id": "log-job-1", "run_at": run_at}
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let _ = stop1.send(());
    task1.await.unwrap().unwrap();
    drop(app1);

    let app2 = open_log_app();
    let (base2, stop2, task2) = spawn_server(app2.clone()).await;
    wait_ready(&client, &base2).await;

    let recovered: Value = client
        .get(format!("{base2}/v1/job/nightly/receipts/log-sched-1"))
        .bearer_auth(TENANT_TOKEN)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(recovered, receipt);

    // Advance clock deterministically on the restarted log-backed owner and verify over HTTP.
    let report = app2.runtime().tick_report(run_at).unwrap();
    assert_eq!(report.fired, 1);
    assert!(report.failures.is_empty());

    let state: Value = client
        .get(format!("{base2}/v1/job/nightly"))
        .bearer_auth(TENANT_TOKEN)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(state["status"], "completed");
    assert_eq!(state["runs_completed"], 1);

    let _ = stop2.send(());
    task2.await.unwrap().unwrap();
}
