use super::*;

const DEST: &str = "agent/a/job.compute";
const QUEUE: &str = "/v1/jobs/compute";
const JOB: &str = "/v1/jobs/compute/build";
const CONFIG: &str =
    r#"[{"tenant":"a","name":"compute","profile":"busybox","queue_timeout_seconds":4}]"#;

fn fixture(path: &FsPath) -> (Arc<App>, Router, String) {
    let (mut app, api, base) = workspace_fixture(path);
    drop(api);
    Arc::get_mut(&mut app).unwrap().queues = workspace::jobs::Queues::parse(CONFIG).unwrap();
    let tree =
        regional_workspace::Tree::empty(app.workspaces.as_ref().unwrap().open(DEST).unwrap());
    let digest = tree.finish().unwrap().0;
    app.runtime.send(DEST,"init",json!({"op":"import_tree","digest":digest,"inline_digest":format!("{:x}",Sha256::digest([]))})).unwrap();
    (app.clone(), router(app), base)
}

fn request(head: &str) -> String {
    json!({"workspace":"job","head":head,"command":"cat hello","profile":"busybox"}).to_string()
}

#[test]
fn private_namespace_and_config_are_closed() {
    for invalid in [
        CONFIG.replace("compute", "wrong.name"),
        CONFIG.replace("compute", &"x".repeat(61)),
        CONFIG.replace("busybox", "chromium"),
        CONFIG.replace(":4}", ":0}"),
        CONFIG.replace(":4}", ":3601}"),
        CONFIG.replace(":4}", ":4,\"env\":{}}"),
        format!(
            "[{},{}]",
            &CONFIG[1..CONFIG.len() - 1],
            &CONFIG[1..CONFIG.len() - 1]
        ),
    ] {
        assert!(
            workspace::jobs::Queues::parse(&invalid).is_err(),
            "{invalid}"
        );
    }
    for name in ["job.", "job../a", "job.other.name", "job.x/y", "jobs.name"] {
        assert!(!regional_jobs::is_scratch(name));
    }
}

#[tokio::test]
async fn queue_and_source_require_independent_grants_even_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (app, api, head) = fixture(dir.path());
    assert_eq!(call(&api, Method::GET, QUEUE, A, "").await.status(), 403);
    assert_eq!(
        call(&api, Method::POST, JOB, A2, &request(&head))
            .await
            .status(),
        200
    );
    drop((api, app));
    let grants = r#"[{"tenant":"a","objects":[{"kind":"agent","name":"job.compute"}]},{"tenant":"b","objects":[]}]"#;
    let mut app = open_app(dir.path(), Some(grants));
    Arc::get_mut(&mut app).unwrap().queues = workspace::jobs::Queues::parse(CONFIG).unwrap();
    let api = router(app);
    assert_eq!(call(&api, Method::GET, QUEUE, A2, "").await.status(), 200);
    for (method, url) in [
        (Method::GET, JOB),
        (Method::POST, JOB),
        (Method::DELETE, JOB),
        (Method::GET, "/v1/jobs/compute/build/files?path=hello"),
    ] {
        let body = if method == Method::POST {
            request(&head)
        } else {
            String::new()
        };
        assert_eq!(call(&api, method, url, A2, &body).await.status(), 403);
    }
    let list = response_json(
        call(&api, Method::GET, "/operator/v1/interrupted-calls", O, "").await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(list["total_granted_agents"], 0);
    drop(api);
    let app = open_app(dir.path(), Some(&grants.replace("job.compute", "job")));
    assert_eq!(
        call(&router(app), Method::GET, QUEUE, A2, "")
            .await
            .status(),
        403
    );
    // Removing the queue configuration must never make its data public.
    let (app, api, _) = workspace_fixture(dir.path());
    assert!(app.runtime.inspect(DEST).unwrap().is_some());
    for url in [
        "/v1/workspaces/job.compute",
        "/v1/agent/job.compute",
        "/v1/agent/job.compute/events",
        "/v1/agent/job.compute/workspace/files?path=hello",
        "/v1/agent/job.compute/runs/build",
    ] {
        assert_eq!(
            call(&api, Method::GET, url, A2, "").await.status(),
            403,
            "{url}"
        );
    }
}

#[tokio::test]
async fn retry_identical_put_and_reject_content_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let (_, api, head) = fixture(dir.path());
    let url = format!("/v1/workspaces/job/files?path=hello&id=put&base={head}&generation=0");
    let edited = wjson(&api, Method::PUT, &url, "new").await;
    assert_eq!(wjson(&api, Method::PUT, &url, "new").await, edited);
    assert_eq!(call(&api, Method::PUT, &url, A2, "bad").await.status(), 409);
    assert_eq!(
        call(
            &api,
            Method::PUT,
            &url.replace("id=put", "id=fresh"),
            A2,
            "bad"
        )
        .await
        .status(),
        409
    );
    let current = wjson(&api, Method::GET, "/v1/workspaces/job", "").await;
    assert_eq!(current["workspace"], edited["workspace"]);
    assert_eq!(current["workspace"]["generation"], 1);
}

#[tokio::test]
async fn incompatible_requests_expiry_and_replay_preserve_roots() {
    let dir = tempfile::tempdir().unwrap();
    let (app, api, head) = fixture(dir.path());
    let payload = request(&head);
    let initial = app.runtime.inspect(DEST).unwrap().unwrap();
    for (body, expected) in [
        (payload.replace("busybox", "python"), 422),
        (payload.replace("cat hello", ""), 400),
        (payload.replace(&head, &"d".repeat(64)), 409),
        (payload.replace('}', ",\"writable\":\"source\"}"), 422),
        (payload.replace('}', ",\"network\":\"host\"}"), 422),
        (payload.replace('}', ",\"env\":{}}"), 400),
    ] {
        assert_eq!(
            call(&api, Method::POST, JOB, A2, &body).await.status(),
            expected
        );
    }
    assert_eq!(app.runtime.inspect(DEST).unwrap().unwrap(), initial);
    let queued = wjson(&api, Method::POST, JOB, &payload).await;
    assert_eq!(queued["status"], "queued");
    let due = app.runtime.inspect(DEST).unwrap().unwrap()["calls"][0]["job"]["due"]
        .as_i64()
        .unwrap();
    assert_eq!(app.runtime.tick(due - 1).unwrap(), 0);
    assert_eq!(app.runtime.tick(due).unwrap(), 1);
    let expired = wjson(&api, Method::GET, JOB, "").await;
    assert_eq!(expired["status"], "expired");
    assert_eq!(wjson(&api, Method::POST, JOB, &payload).await, expired);
    assert_eq!(wjson(&api, Method::DELETE, JOB, "").await, expired);
    assert_eq!(
        call(
            &api,
            Method::GET,
            &format!("{JOB}/files?path=hello"),
            A2,
            ""
        )
        .await
        .status(),
        409
    );
}

#[tokio::test]
async fn competing_ids_can_retry_after_busy_and_duplicates_publish_once() {
    let dir = tempfile::tempdir().unwrap();
    let (app, api, head) = fixture(dir.path());
    let body = request(&head);
    let url2 = format!("{QUEUE}/files");
    let (a, b) = tokio::join!(
        call(&api, Method::POST, JOB, A2, &body),
        call(&api, Method::POST, &url2, A2, &body)
    );
    let (winner, loser, busy) = if a.status() == 200 {
        (JOB, url2.as_str(), b)
    } else {
        (url2.as_str(), JOB, a)
    };
    let err = response_json(busy, StatusCode::CONFLICT).await;
    assert_eq!(err["error"], "queue_busy");
    assert_eq!(err["retryable"], true);
    wjson(&api, Method::DELETE, winner, "").await;
    let (a, b) = tokio::join!(
        wjson(&api, Method::POST, loser, &body),
        wjson(&api, Method::POST, loser, &body)
    );
    assert_eq!(a, b);
    assert_eq!(a["status"], "queued");
    assert_eq!(
        app.runtime.inspect(DEST).unwrap().unwrap()["workspace"]["generation"],
        2
    );
}

#[tokio::test]
async fn a_pin_survives_source_edit_and_output_access_cannot_choose_another_head() {
    let dir = tempfile::tempdir().unwrap();
    let (app, api, head) = fixture(dir.path());
    let body = request(&head);
    let url = format!("/v1/workspaces/job/files?path=hello&id=put&base={head}&generation=0");
    wjson(&api, Method::PUT, &url, "new source").await;
    let queued = wjson(&api, Method::POST, JOB, &body).await;
    assert_eq!(queued["source_current"], false);
    let rt = &app.runtime;
    let input = rt.inspect(DEST).unwrap().unwrap()["workspace"].clone();
    let claim = json!({"op":"offline_claim","call_id":"build:1","previous_attempt":0,"now":1,
        "profile":"busybox","image_digest":"a".repeat(64),"base":input});
    assert_eq!(
        rt.send(DEST, "claim", claim).unwrap()["reply"]["claimed"],
        true
    );
    assert_eq!(wjson(&api, Method::GET, JOB, "").await["status"], "running");
    let completed = json!({"op":"tree_result","call_id":"build:1","attempt":1,"base":input,
        "digest":head,"result":{"exit_code":0,"text":"original"}});
    rt.send(DEST, "done", completed).unwrap();
    let done = wjson(&api, Method::POST, JOB, &body).await;
    assert_eq!(done["status"], "succeeded");
    assert_eq!(done["source_current"], false);
    assert_eq!(done["output"]["digest"], head);
    let artifact = format!("{JOB}/files?path=hello");
    let file = call(&api, Method::GET, &artifact, A2, "").await;
    assert_eq!(file.headers()["x-workspace-root"], head);
    assert_eq!(to_bytes(file.into_body(), 2048).await.unwrap(), "original");
    assert!(call(
        &api,
        Method::GET,
        &format!("{artifact}&head={head}"),
        A2,
        ""
    )
    .await
    .status()
    .is_client_error());
}

#[tokio::test]
async fn pinned_health_and_verifier_use_the_same_live_worker() {
    let dir = tempfile::tempdir().unwrap();
    let (mut app, api, head) = fixture(dir.path());
    drop(api);
    let a = Arc::get_mut(&mut app).unwrap();
    a.set_heartbeat_token(WORKER).unwrap();
    a.verifiers = workspace::Verifiers::parse(r#"[{"tenant":"a","agent":"fork"}]"#).unwrap();
    a.queues = workspace::jobs::Queues::parse(&CONFIG.replace(
        ":4}",
        &format!(":4,\"image_digest\":\"{}\"}}", "a".repeat(64)),
    ))
    .unwrap();
    let api = router(app);
    let verify = format!("{VERIFY}-capabilities?source=job&head={head}");
    assert!(wjson(&api, Method::GET, &verify, "").await["worker_available"].is_null());
    for (seq, pin, paused, available) in [
        (1, "b", false, false),
        (2, "a", false, true),
        (3, "a", true, false),
    ] {
        let sample = json!({"id":"0".repeat(32),"sequence":seq,"slots":1,"occupied":0,"paused":paused,
            "routes":{"a":{"profile":"busybox","image_digest":pin.repeat(64),"memory_mib":64}},
            "running":[],"queued":[DEST]});
        assert_eq!(
            call(
                &api,
                Method::POST,
                "/internal/v1/heartbeat",
                WORKER,
                &sample.to_string()
            )
            .await
            .status(),
            204
        );
        assert_eq!(
            wjson(&api, Method::GET, QUEUE, "").await["health"]["worker_available"],
            available
        );
        assert_eq!(
            wjson(&api, Method::GET, &verify, "").await["worker_available"],
            !paused
        );
    }
}

#[tokio::test]
async fn worker_clock_cannot_expire_a_short_job_early_or_claim_it_late() {
    let dir = tempfile::tempdir().unwrap();
    let (mut app, api, head) = fixture(dir.path());
    drop(api);
    let a = Arc::get_mut(&mut app).unwrap();
    a.worker_digest = Some(Sha256::digest(WORKER.as_bytes()).into());
    let api = router(app.clone());
    wjson(&api, Method::POST, JOB, &request(&head)).await;
    let state = app.runtime.inspect(DEST).unwrap().unwrap();
    let due = state["calls"][0]["job"]["due"].as_u64().unwrap();
    let msg = json!({"event_id":"ahead","command":{"op":"offline_claim","call_id":"build:1",
        "previous_attempt":0,"profile":"busybox","image_digest":"a".repeat(64),
        "now":due,"base":state["workspace"]}});
    let path = format!("/internal/v1/objects/{DEST}/send");
    assert_eq!(
        call(&api, Method::POST, &path, WORKER, &msg.to_string())
            .await
            .status(),
        409
    );
    assert_eq!(app.runtime.inspect(DEST).unwrap().unwrap(), state);
}

#[tokio::test]
async fn a_queue_cannot_replace_preexisting_private_files() {
    let dir = tempfile::tempdir().unwrap();
    let (app, api, head) = fixture(dir.path());
    let state = app.runtime.inspect(DEST).unwrap().unwrap();
    let cmd = json!({"op":"publish_workspace","base":state["workspace"],
        "action":{"kind":"write","path":"private","bytes":4,"digest":"f".repeat(64)}});
    app.runtime.send(DEST, "existing", cmd).unwrap();
    let conflict = call(&api, Method::POST, JOB, A2, &request(&head)).await;
    let e = response_json(conflict, StatusCode::CONFLICT).await;
    assert_eq!(e["error"], "queue_not_empty");
    assert!(app.runtime.receipt(DEST, "job:build").unwrap().is_none());
}
