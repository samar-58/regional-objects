use super::*;
use axum::{
    body::{to_bytes, Body},
    http::Method,
};
use tower::ServiceExt;
const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const A2: &str = "22222222222222222222222222222222";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const O: &str = "oooooooooooooooooooooooooooooooo";
const OB: &str = "pppppppppppppppppppppppppppppppp";

fn setup() -> (tempfile::TempDir, Arc<App>, Router) {
    let d = tempfile::tempdir().unwrap();
    let app = open_app(d.path(), None);
    (d, app.clone(), router(app))
}

fn entries() -> Vec<Entry> {
    [
        ("a", A, false, None),
        ("b", B, false, None),
        ("a", O, true, Some("support")),
        ("a", A2, false, None),
        ("b", OB, true, Some("support-b")),
    ]
    .into_iter()
    .map(|(t, k, o, actor)| Entry {
        tenant: t.into(),
        token: k.into(),
        operator: o,
        external_tools: k == A2,
        actor: actor.map(ToOwned::to_owned),
    })
    .collect()
}

fn open_app(path: &std::path::Path, policy: Option<&str>) -> Arc<App> {
    configured_app(path, policy, None).unwrap()
}

fn configured_app(
    path: &std::path::Path,
    policy: Option<&str>,
    worker_token: Option<&str>,
) -> io::Result<Arc<App>> {
    App::new(
        Runtime::open_worker(&path.join("store"), regional_runtime::Config::default()).unwrap(),
        entries(),
        Limits::default(),
        policy,
        worker_token,
    )
}

async fn call(api: &Router, method: Method, url: &str, token: &str, body: &str) -> Response {
    api.clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(url)
                .header(AUTHORIZATION, format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_owned()))
                .unwrap(),
        )
        .await
        .unwrap()
}
#[cfg(feature = "log")]
#[tokio::test]
async fn log_router_recovers_acknowledged_receipt_in_a_fresh_runtime() {
    use regional_runtime::{LogBackend, SqliteAuthority};
    let dir = tempfile::tempdir().unwrap();
    let open = || {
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
        router(App::new(runtime, entries(), Limits::default(), None, None).unwrap())
    };
    let api = open();
    let request = r#"{"event_id":"requested","command":{"type":"Request","request_id":"review","expires_at":1}}"#;
    let reply = call(&api, Method::POST, "/v1/approval/job/events", A, request).await;
    assert_eq!(reply.status(), StatusCode::OK);
    let acknowledged = to_bytes(reply.into_body(), 8192).await.unwrap();
    drop(api);
    let reply = call(
        &open(),
        Method::GET,
        "/v1/approval/job/receipts/requested",
        A,
        "",
    )
    .await;
    assert_eq!(reply.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(reply.into_body(), 8192).await.unwrap(),
        acknowledged
    );
}

#[tokio::test]
async fn ingress_checks_credentials_paths_roles_internal_commands_and_size() {
    let (_d, _app, api) = setup();
    for (method, path, token, body, status) in [
        (
            Method::GET,
            "/v1/agent/job",
            "bad",
            "",
            StatusCode::UNAUTHORIZED,
        ),
        (
            Method::GET,
            "/v1/agent/%6aob",
            A,
            "",
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::GET,
            "/v1/agent/a%2fjob",
            B,
            "",
            StatusCode::BAD_REQUEST,
        ),
        (Method::GET, "/v1/agent/job", O, "", StatusCode::FORBIDDEN),
        (
            Method::POST,
            "/operator/v1/agent/job/resolve",
            A,
            "{}",
            StatusCode::FORBIDDEN,
        ),
        (
            Method::POST,
            "/v1/agent/job/events",
            A,
            r#"{"event_id":"x","command":{"op":"claim"}}"#,
            StatusCode::FORBIDDEN,
        ),
        (
            Method::POST,
            "/v1/agent/job/events",
            A,
            r#"{"event_id":"x","command":{"op":"resolve"}}"#,
            StatusCode::FORBIDDEN,
        ),
        (
            Method::POST,
            "/operator/v1/agent/job/resolve",
            O,
            r#"{"event_id":"x","call_id":"run:1","reason":"ok","text":"ok","tools":[]}"#,
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
    ] {
        assert_eq!(
            call(&api, method, path, token, body).await.status(),
            status,
            "{path}"
        );
    }
    assert_eq!(
        call(
            &api,
            Method::POST,
            "/v1/agent/job/events",
            A,
            &"x".repeat(32769)
        )
        .await
        .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
}
#[tokio::test]
async fn overloaded_tenant_leaves_capacity_for_another_and_drain_refuses_admission() {
    let (_d, app, api) = setup();
    let _held = app.credentials[0]
        .tenant
        .slots
        .clone()
        .acquire_many_owned(2)
        .await
        .unwrap();
    assert_eq!(
        call(&api, Method::GET, "/v1/agent/job", A, "")
            .await
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        call(&api, Method::GET, "/v1/invalid/job", B, "")
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    app.begin_drain();
    assert_eq!(
        call(&api, Method::GET, "/ready", B, "").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        call(&api, Method::GET, "/v1/agent/job", B, "")
            .await
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}
#[tokio::test]
async fn durable_receipts_are_scoped_to_authenticated_tenant() {
    let (_d, _app, api) = setup();
    let body =
        r#"{"event_id":"first","command":{"op":"start","run_id":"run","prompt":"private-A-data"}}"#;
    let post = call(&api, Method::POST, "/v1/agent/job/events", A, body).await;
    assert_eq!(post.status(), StatusCode::OK);
    let path = "/v1/agent/job/receipts/first";
    let own = call(&api, Method::GET, path, A, "").await;
    assert_eq!(own.status(), StatusCode::OK);
    let own = to_bytes(own.into_body(), 65536).await.unwrap();
    let other = call(&api, Method::GET, path, B, "").await;
    assert_eq!(other.status(), StatusCode::NOT_FOUND);
    assert_ne!(own, to_bytes(other.into_body(), 65536).await.unwrap());
}

#[tokio::test]
async fn credentials_of_one_tenant_share_rate_budget() {
    let (_d, app, api) = setup();
    *app.credentials[0].tenant.bucket.lock().unwrap() = (0.0, Instant::now());
    assert_eq!(
        call(&api, Method::GET, "/operator/metrics", O, "")
            .await
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(app.credentials[1].tenant.bucket.lock().unwrap().0, 40.);
}

#[tokio::test]
async fn operator_resolution_records_configured_actor() {
    let (_d, app, api) = setup();
    let r = &app.runtime;
    let key = "agent/a/job";
    for (id, cmd) in [
        (
            "e1",
            serde_json::json!({"op":"start","run_id":"r","prompt":"hello"}),
        ),
        ("e2", serde_json::json!({"op":"claim","call_id":"r:1"})),
    ] {
        r.send(key, id, cmd).unwrap();
    }
    let route = "/operator/v1/agent/job/mark-unknown";
    let request = r#"{"event_id":"e3","call_id":"r:1","reason":"driver terminated"}"#;
    assert_eq!(
        call(&api, Method::POST, route, A, request).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&api, Method::POST, route, O, request).await.status(),
        StatusCode::OK
    );
    let result = call(
        &api,
        Method::POST,
        "/operator/v1/agent/job/resolve",
        O,
        r#"{"event_id":"e4","call_id":"r:1","reason":"provider confirmed","text":"ok"}"#,
    )
    .await;
    assert_eq!(result.status(), StatusCode::OK);
    let state = serde_json::to_string(&r.inspect(key).unwrap()).unwrap();
    assert!(state.contains("support"));
    assert!(state.contains("provider confirmed"));
    assert!(state.contains("driver terminated"));
}

#[tokio::test]
async fn history_pages_by_revision_and_omits_command_data() {
    let (_d, app, api) = setup();
    let send =
        r#"{"event_id":"client","command":{"op":"start","run_id":"r","prompt":"private prompt"}}"#;
    assert_eq!(
        call(&api, Method::POST, "/v1/agent/job/events", A, send)
            .await
            .status(),
        StatusCode::OK
    );
    app.runtime
        .send(
            "agent/a/job",
            "driver-secret",
            serde_json::json!({"op":"claim","call_id":"r:1"}),
        )
        .unwrap();
    for (after, revision, id) in [(0, 1, Some("client")), (1, 2, None)] {
        let path = format!("/v1/agent/job/events?after={after}&limit=1");
        let resp = call(&api, Method::GET, &path, A, "").await;
        assert_eq!(resp.status(), StatusCode::OK);
        let value: Value =
            serde_json::from_slice(&to_bytes(resp.into_body(), 4096).await.unwrap()).unwrap();
        let mut item = serde_json::json!({"revision":revision});
        if let Some(id) = id {
            item["event_id"] = Value::from(id);
        }
        assert_eq!(
            value,
            serde_json::json!({"next_after":revision,"events":[item]})
        );
    }
    assert_eq!(
        call(
            &api,
            Method::GET,
            "/v1/agent/job/receipts/driver-secret",
            A,
            ""
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(&api, Method::GET, "/v1/agent/job/events", B, "")
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn scheduler_dispatches_due_approval_without_user_commands() {
    let (_dir, app, api) = setup();
    let request = r#"{"event_id":"requested","command":{"type":"Request","request_id":"review","expires_at":1}}"#;
    assert_eq!(
        call(&api, Method::POST, "/v1/approval/job/events", A, request)
            .await
            .status(),
        StatusCode::OK
    );
    let (stop, rx) = tokio::sync::watch::channel(false);
    let timer = tokio::spawn(wake(app.clone(), rx));
    tokio::time::timeout(Duration::from_secs(10), async {
        while app.ticks.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    stop.send_replace(true);
    timer.await.unwrap();
    let response = call(&api, Method::GET, "/v1/approval/job", A, "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let state: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(state["status"], "expired");
    assert_eq!(app.alarms_fired.load(Ordering::Relaxed), 1);
    assert_eq!(app.alarm_failures.load(Ordering::Relaxed), 0);
}

#[test]
fn object_policy_requires_exact_tenant_coverage_and_valid_unique_grants() {
    let builtin = Registry::builtin();
    for json in [
        "",
        "null",
        "[]",
        r#"[{"tenant":"a","objects":[]}]"#,
        r#"[{"tenant":"a","objects":[]},{"tenant":"c","objects":[]}]"#,
        r#"[{"tenant":"a","objects":[]},{"tenant":"b","objects":[]},{"tenant":"a","objects":[]}]"#,
    ] {
        assert!(grants::parse(json, &entries(), &builtin).is_err());
    }
    for objects in [
        serde_json::json!([{"kind":"agent","name":"*"}]),
        serde_json::json!([{"kind":"other","name":"job"}]),
        serde_json::json!([{"kind":"agent","name":"job"},{"kind":"agent","name":"job"}]),
    ] {
        let json =
            serde_json::json!([{"tenant":"a","objects":objects},{"tenant":"b","objects":[]}]);
        assert!(grants::parse(&json.to_string(), &entries(), &builtin).is_err());
    }
    let objects: Vec<_> = (0..1025)
        .map(|i| serde_json::json!({"kind":"agent","name":i.to_string()}))
        .collect();
    let json = serde_json::json!([{"tenant":"a","objects":objects},{"tenant":"b","objects":[]}]);
    assert!(grants::parse(&json.to_string(), &entries(), &builtin).is_err());
}

#[tokio::test]
async fn fixed_grants_cover_every_route_across_credentials_replicas_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let policy = Some(
        r#"[{"tenant":"a","objects":[{"kind":"agent","name":"job"}]},{"tenant":"b","objects":[]}]"#,
    );
    let first = open_app(dir.path(), policy);
    let second = open_app(dir.path(), policy);
    let start = r#"{"event_id":"first","command":{"op":"start","run_id":"run","prompt":"test"}}"#;
    assert_eq!(
        call(
            &router(first.clone()),
            Method::POST,
            "/v1/agent/job/events",
            A,
            start
        )
        .await
        .status(),
        StatusCode::OK
    );
    for app in [first, second] {
        let api = router(app);
        assert_eq!(
            call(&api, Method::GET, "/v1/agent/job/receipts/first", A2, "")
                .await
                .status(),
            StatusCode::OK
        );
        for (method, path, token, body) in [
            (Method::POST, "/v1/agent/new/events", A, start),
            (Method::GET, "/v1/agent/new", A2, ""),
            (Method::GET, "/v1/agent/new/events", A, ""),
            (Method::GET, "/v1/agent/new/receipts/first", A, ""),
            (Method::GET, "/v1/approval/job", A, ""),
            (Method::POST, "/v1/agent/job/events", B, start),
            (
                Method::POST,
                "/operator/v1/agent/new/resolve",
                O,
                r#"{"event_id":"e","call_id":"run:1","reason":"test","text":"ok"}"#,
            ),
            (
                Method::POST,
                "/operator/v1/agent/new/mark-unknown",
                O,
                r#"{"event_id":"e","call_id":"run:1","reason":"test"}"#,
            ),
            (Method::GET, "/operator/v1/agent/new/evidence", O, ""),
        ] {
            assert_eq!(
                call(&api, method, path, token, body).await.status(),
                StatusCode::FORBIDDEN,
                "{path}"
            );
        }
    }
    let restarted = open_app(dir.path(), policy);
    let api = router(restarted.clone());
    assert_eq!(
        call(&api, Method::POST, "/v1/agent/new/events", A2, start)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert!(restarted.runtime.inspect("agent/a/job").unwrap().is_some());
    for key in ["agent/a/new", "approval/a/job", "agent/b/job"] {
        assert!(restarted.runtime.inspect(key).unwrap().is_none());
    }
}

async fn read_json(resp: Response) -> (StatusCode, Value) {
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    (status, value)
}

#[tokio::test]
async fn operator_discovery_pages_bounded_granted_agents_and_isolates_tenants() {
    let dir = tempfile::tempdir().unwrap();
    let policy = Some(
        r#"[
            {"tenant":"a","objects":[
                {"kind":"agent","name":"gamma"},
                {"kind":"agent","name":"alpha"},
                {"kind":"agent","name":"beta"},
                {"kind":"agent","name":"unused"},
                {"kind":"approval","name":"review"}
            ]},
            {"tenant":"b","objects":[
                {"kind":"agent","name":"alpha"},
                {"kind":"agent","name":"secret-b"}
            ]}
        ]"#,
    );
    let app = open_app(dir.path(), policy);
    let api = router(app.clone());
    let r = &app.runtime;

    // Tenant a: alpha has a started model call.
    r.send(
        "agent/a/alpha",
        "public:a1",
        serde_json::json!({"op":"start","run_id":"r1","prompt":"SECRET_PROMPT_A"}),
    )
    .unwrap();
    r.send(
        "agent/a/alpha",
        "drv-alpha-claim",
        serde_json::json!({"op":"claim","call_id":"r1:1"}),
    )
    .unwrap();

    // Tenant a: beta is healthy (completed run, no interrupted calls).
    r.send(
        "agent/a/beta",
        "public:b1",
        serde_json::json!({"op":"start","run_id":"rb","prompt":"healthy"}),
    )
    .unwrap();
    r.send(
        "agent/a/beta",
        "drv-beta-1",
        serde_json::json!({"op":"claim","call_id":"rb:1"}),
    )
    .unwrap();
    r.send(
        "agent/a/beta",
        "drv-beta-2",
        serde_json::json!({"op":"model_result","call_id":"rb:1","text":"done","tools":[]}),
    )
    .unwrap();

    // Tenant a: gamma has a sandbox call interrupted after handle + driver mark_unknown.
    r.send(
        "agent/a/gamma",
        "public:g1",
        serde_json::json!({"op":"start","run_id":"rg","prompt":"SECRET_GAMMA_PROMPT"}),
    )
    .unwrap();
    r.send(
        "agent/a/gamma",
        "drv-g1",
        serde_json::json!({"op":"claim","call_id":"rg:1"}),
    )
    .unwrap();
    r.send(
        "agent/a/gamma",
        "drv-g2",
        serde_json::json!({
            "op":"model_result","call_id":"rg:1","text":"running",
            "tools":[{"op":"exec","command":"SECRET_CMD_A"}]
        }),
    )
    .unwrap();
    r.send(
        "agent/a/gamma",
        "drv-g3",
        serde_json::json!({"op":"claim","call_id":"rg:2"}),
    )
    .unwrap();
    r.send(
        "agent/a/gamma",
        "drv-g4",
        serde_json::json!({"op":"sandbox_plan","call_id":"rg:2","execution":{"tenant":"a","name":"exec-1"}}),
    )
    .unwrap();
    r.send(
        "agent/a/gamma",
        "drv-g5",
        serde_json::json!({"op":"sandbox_submit_attempt","call_id":"rg:2","sandbox_id":"sbx-1"}),
    )
    .unwrap();
    r.send(
        "agent/a/gamma",
        "drv-g6",
        serde_json::json!({"op":"sandbox_handle","call_id":"rg:2","command_id":"cmd-1"}),
    )
    .unwrap();
    r.send(
        "agent/a/gamma",
        "drv-g7",
        serde_json::json!({"op":"operator_mark_unknown","call_id":"rg:2","actor":"driver","reason":"sandbox execution failed"}),
    )
    .unwrap();

    // Tenant a: ungranted agent directly in storage must never be discovered or inspectable.
    r.send(
        "agent/a/ungranted",
        "public:u1",
        serde_json::json!({"op":"start","run_id":"ru","prompt":"UNGRANTED_SECRET"}),
    )
    .unwrap();
    r.send(
        "agent/a/ungranted",
        "drv-u1",
        serde_json::json!({"op":"claim","call_id":"ru:1"}),
    )
    .unwrap();

    // Tenant b: interrupted calls on both alpha (same name!) and secret-b.
    for (agent, run, prompt) in [
        ("alpha", "rb1", "SECRET_PROMPT_B_ALPHA"),
        ("secret-b", "rb2", "SECRET_PROMPT_B_ONLY"),
    ] {
        let k = format!("agent/b/{agent}");
        r.send(
            &k,
            "public:s1",
            serde_json::json!({"op":"start","run_id":run,"prompt":prompt}),
        )
        .unwrap();
        r.send(
            &k,
            "drv-b",
            serde_json::json!({"op":"claim","call_id":format!("{run}:1")}),
        )
        .unwrap();
    }

    // Non-operator credentials are denied.
    for path in [
        "/operator/v1/interrupted-calls",
        "/operator/v1/agent/alpha/evidence",
    ] {
        assert_eq!(
            call(&api, Method::GET, path, A, "").await.status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call(&api, Method::GET, path, B, "").await.status(),
            StatusCode::FORBIDDEN
        );
    }

    // Invalid query parameters are rejected with 400.
    for bad in [
        "/operator/v1/interrupted-calls?limit=0",
        "/operator/v1/interrupted-calls?limit=51",
        "/operator/v1/interrupted-calls?after=bad/name",
        "/operator/v1/interrupted-calls?unknown=1",
    ] {
        assert_eq!(
            call(&api, Method::GET, bad, O, "").await.status(),
            StatusCode::BAD_REQUEST,
            "{bad}"
        );
    }

    // Page 1 for tenant a (limit=2): scans [alpha, beta].
    let (status, page1) = read_json(
        call(
            &api,
            Method::GET,
            "/operator/v1/interrupted-calls?limit=2",
            O,
            "",
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page1["tenant"], "a");
    assert_eq!(page1["discovery_mode"], "fixed_grants");
    assert_eq!(page1["scanned_agents"], 2);
    assert_eq!(page1["total_granted_agents"], 4);
    assert_eq!(page1["has_more"], true);
    assert_eq!(page1["next_after"], "beta");
    let items1 = page1["items"].as_array().unwrap();
    assert_eq!(items1.len(), 1);
    assert_eq!(items1[0]["agent"], "alpha");
    assert_eq!(items1[0]["call_id"], "r1:1");
    assert_eq!(items1[0]["status"], "started");
    assert_eq!(items1[0]["last_confirmed_stage"], "claimed");
    assert_eq!(
        items1[0]["allowed_actions"],
        serde_json::json!(["mark_unknown"])
    );

    // Page 2 for tenant a (after=beta, limit=2): scans [gamma, unused].
    let (status, page2) = read_json(
        call(
            &api,
            Method::GET,
            "/operator/v1/interrupted-calls?after=beta&limit=2",
            O,
            "",
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page2["scanned_agents"], 2);
    assert_eq!(page2["total_granted_agents"], 4);
    assert_eq!(page2["has_more"], false);
    assert!(page2["next_after"].is_null());
    let items2 = page2["items"].as_array().unwrap();
    assert_eq!(items2.len(), 1);
    assert_eq!(items2[0]["agent"], "gamma");
    assert_eq!(items2[0]["call_id"], "rg:2");
    assert_eq!(items2[0]["status"], "unknown");
    assert_eq!(items2[0]["last_confirmed_stage"], "sandbox_handle_recorded");
    assert_eq!(items2[0]["sandbox_id"], "sbx-1");
    assert_eq!(items2[0]["command_id"], "cmd-1");
    assert_eq!(items2[0]["cleanup_pending"], true);
    assert_eq!(
        items2[0]["unknown_audit"],
        serde_json::json!({"actor":"driver","reason":"sandbox execution failed"})
    );
    assert_eq!(
        items2[0]["allowed_actions"],
        serde_json::json!(["resolve", "confirm_cleanup"])
    );

    // Unpublished granted agent was not created by scanning.
    assert!(r.inspect("agent/a/unused").unwrap().is_none());

    // No cross-tenant or ungranted leakage in tenant a's pages.
    let combined_a = format!("{page1}{page2}");
    for forbidden in [
        "secret-b",
        "rb1",
        "rb2",
        "ungranted",
        "SECRET_PROMPT_A",
        "SECRET_GAMMA_PROMPT",
        "SECRET_CMD_A",
        "SECRET_PROMPT_B_ALPHA",
        "SECRET_PROMPT_B_ONLY",
        "UNGRANTED_SECRET",
    ] {
        assert!(!combined_a.contains(forbidden), "leaked {forbidden}");
    }

    // Tenant a operator cannot read ungranted agent or tenant b's agent.
    assert_eq!(
        call(
            &api,
            Method::GET,
            "/operator/v1/agent/ungranted/evidence",
            O,
            ""
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(
            &api,
            Method::GET,
            "/operator/v1/agent/secret-b/evidence",
            O,
            ""
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );

    // Tenant b operator sees only tenant b's interrupted calls.
    let (status, page_b) =
        read_json(call(&api, Method::GET, "/operator/v1/interrupted-calls", OB, "").await).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page_b["tenant"], "b");
    assert_eq!(page_b["total_granted_agents"], 2);
    assert_eq!(page_b["has_more"], false);
    let items_b = page_b["items"].as_array().unwrap();
    assert_eq!(items_b.len(), 2);
    assert_eq!(items_b[0]["agent"], "alpha");
    assert_eq!(items_b[0]["call_id"], "rb1:1");
    assert_eq!(items_b[1]["agent"], "secret-b");
    assert_eq!(items_b[1]["call_id"], "rb2:1");
    let raw_b = page_b.to_string();
    for forbidden in [
        "gamma",
        "r1:1",
        "rg:2",
        "SECRET_PROMPT_A",
        "SECRET_PROMPT_B",
    ] {
        assert!(!raw_b.contains(forbidden), "leaked {forbidden}");
    }

    // Empty grant list returns an empty 200 page cleanly.
    let empty_policy = Some(r#"[{"tenant":"a","objects":[]},{"tenant":"b","objects":[]}]"#);
    let empty_app = open_app(dir.path(), empty_policy);
    let (status, empty_page) = read_json(
        call(
            &router(empty_app),
            Method::GET,
            "/operator/v1/interrupted-calls",
            O,
            "",
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(empty_page["total_granted_agents"], 0);
    assert_eq!(empty_page["scanned_agents"], 0);
    assert_eq!(empty_page["has_more"], false);
    assert_eq!(empty_page["items"], serde_json::json!([]));
}

#[tokio::test]
async fn unbounded_config_makes_discovery_explicit_while_direct_evidence_works() {
    let (_dir, app, api) = setup();
    let r = &app.runtime;
    r.send(
        "agent/a/job",
        "public:e1",
        serde_json::json!({"op":"start","run_id":"r","prompt":"hello-a"}),
    )
    .unwrap();
    r.send(
        "agent/a/job",
        "drv-a",
        serde_json::json!({"op":"claim","call_id":"r:1"}),
    )
    .unwrap();
    r.send(
        "agent/b/only-b",
        "public:e1",
        serde_json::json!({"op":"start","run_id":"rb","prompt":"hello-b"}),
    )
    .unwrap();

    // Unbounded discovery explicitly fails with 501 and stable error code without incrementing failures.
    let (status, body) =
        read_json(call(&api, Method::GET, "/operator/v1/interrupted-calls", O, "").await).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(body["error"], "discovery_requires_object_grants");
    assert_eq!(body["retryable"], false);
    assert_eq!(app.failures.load(Ordering::Relaxed), 0);

    // Direct evidence lookup still works for tenant a's own agent.
    let (status, ev) =
        read_json(call(&api, Method::GET, "/operator/v1/agent/job/evidence", O, "").await).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ev["tenant"], "a");
    assert_eq!(ev["agent"], "job");
    assert_eq!(ev["interrupted_calls"][0]["call_id"], "r:1");

    // Cross-tenant direct lookup returns 404 (never reads tenant b).
    assert_eq!(
        call(
            &api,
            Method::GET,
            "/operator/v1/agent/only-b/evidence",
            O,
            ""
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn legacy_cleanup_is_discoverable_and_requires_audited_operator_confirmation() {
    let dir = tempfile::tempdir().unwrap();
    let grants =
        r#"[{"tenant":"a","objects":[{"kind":"agent","name":"job"}]},{"tenant":"b","objects":[]}]"#;
    let app = configured_app(dir.path(), Some(grants), Some(WORKER)).unwrap();
    let api = router(app.clone());
    let key = "agent/a/job";
    for (event, command) in [
        (
            "begin",
            json!({"op":"run_tools","run_id":"r","tools":[{"op":"exec","command":"private"}]}),
        ),
        ("dispatch", json!({"op":"claim","call_id":"r:1"})),
        (
            "plan",
            json!({"op":"sandbox_plan","call_id":"r:1","execution":{"tenant":"a","name":"historical"}}),
        ),
    ] {
        app.runtime.send(key, event, command).unwrap();
    }
    let route = "/operator/v1/agent/job/confirm-cleanup";
    let input = r#"{"event_id":"confirm","call_id":"r:1","reason":"Verified removal"}"#;
    let early = input.replace("confirm", "early");
    let (_, denied) = read_json(call(&api, Method::POST, route, O, &early).await).await;
    assert_eq!(denied["reply"]["accepted"], false);

    app.runtime
        .send(
            key,
            "finished",
            json!({"op":"sandbox_result","call_id":"r:1","exit_code":0,"text":"private"}),
        )
        .unwrap();
    let list = "/operator/v1/interrupted-calls";
    let (_, before) = read_json(call(&api, Method::GET, list, O, "").await).await;
    assert_eq!(
        before["items"][0]["allowed_actions"],
        json!(["confirm_cleanup"])
    );
    for credential in [A, OB] {
        assert_eq!(
            call(&api, Method::POST, route, credential, input)
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    for operation in ["sandbox_cleaned", "operator_confirm_cleanup"] {
        let body = json!({"event_id":"unauthorized","command":{"op":operation,"call_id":"r:1"}})
            .to_string();
        assert_eq!(
            call(
                &api,
                Method::POST,
                "/internal/v1/objects/agent/a/job/send",
                WORKER,
                &body
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );
    }
    let (status, first) = read_json(call(&api, Method::POST, route, O, input).await).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["reply"]["accepted"], true);
    let (_, replay) = read_json(call(&api, Method::POST, route, O, input).await).await;
    assert_eq!(first, replay);
    let (_, after) = read_json(call(&api, Method::GET, list, O, "").await).await;
    assert_eq!(after["items"], json!([]));
    let evidence = "/operator/v1/agent/job/evidence?call_id=r:1";
    let (_, confirmed) = read_json(call(&api, Method::GET, evidence, O, "").await).await;
    assert_eq!(confirmed["call"]["cleanup_pending"], false);
    assert_eq!(
        confirmed["call"]["cleanup_audit"],
        json!({"actor":"support","reason":"Verified removal"})
    );
    assert_eq!(confirmed["call"]["result_summary"]["exit_code"], 0);
    assert!(!confirmed.to_string().contains("private"));
}

#[tokio::test]
async fn evidence_redacts_transcripts_files_commands_results_and_internal_event_ids() {
    let dir = tempfile::tempdir().unwrap();
    let policy = Some(
        r#"[{"tenant":"a","objects":[{"kind":"agent","name":"job"}]},{"tenant":"b","objects":[]}]"#,
    );
    let app = open_app(dir.path(), policy);
    let api = router(app.clone());
    let r = &app.runtime;
    let key = "agent/a/job";

    let secrets = [
        "TOP_SECRET_USER_PROMPT_123",
        "TOP_SECRET_ASSISTANT_REPLY_456",
        "secrets/api.key",
        "TOP_SECRET_FILE_CONTENT_789",
        "TOP_SECRET_CMD_ABC",
        "driver-internal-secret-id-xyz",
        "TOP_SECRET_SANDBOX_STDOUT_DEF",
        O,
    ];

    r.send(
        key,
        "public:start-1",
        serde_json::json!({"op":"start","run_id":"r","prompt":"TOP_SECRET_USER_PROMPT_123"}),
    )
    .unwrap();
    // Public transition exposes stripped public event_id.
    let (status, ev0) =
        read_json(call(&api, Method::GET, "/operator/v1/agent/job/evidence", O, "").await).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ev0["last_confirmed_transition"]["source"], "public");
    assert_eq!(ev0["last_confirmed_transition"]["event_id"], "start-1");

    r.send(
        key,
        "driver-internal-secret-id-xyz",
        serde_json::json!({"op":"claim","call_id":"r:1"}),
    )
    .unwrap();
    let (status, ev1) =
        read_json(call(&api, Method::GET, "/operator/v1/agent/job/evidence", O, "").await).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ev1["last_confirmed_transition"]["source"], "internal");
    assert!(ev1["last_confirmed_transition"].get("event_id").is_none());
    assert_eq!(ev1["last_confirmed_transition"]["summary"]["claimed"], true);
    assert_eq!(ev1["last_confirmed_transition"]["summary"]["kind"], "model");

    // Advance through file write, file read, and sandbox exec claim.
    r.send(
        key,
        "drv-2",
        serde_json::json!({
            "op":"model_result","call_id":"r:1","text":"TOP_SECRET_ASSISTANT_REPLY_456",
            "tools":[
                {"op":"write_file","path":"secrets/api.key","content":"TOP_SECRET_FILE_CONTENT_789"},
                {"op":"read_file","path":"secrets/api.key"},
                {"op":"exec","command":"export API_KEY=TOP_SECRET_CMD_ABC && run"}
            ]
        }),
    )
    .unwrap();
    for (ev_id, call_id) in [("drv-3", "r:2"), ("drv-4", "r:3"), ("drv-5", "r:4")] {
        r.send(
            key,
            ev_id,
            serde_json::json!({"op":"claim","call_id":call_id}),
        )
        .unwrap();
    }
    r.send(
        key,
        "drv-6",
        serde_json::json!({"op":"sandbox_plan","call_id":"r:4","execution":{"tenant":"a","name":"exec-9"}}),
    )
    .unwrap();
    r.send(
        key,
        "drv-7",
        serde_json::json!({"op":"sandbox_submit_attempt","call_id":"r:4","sandbox_id":"sbx-9"}),
    )
    .unwrap();

    // Check list + full evidence + call_id filtered evidence before resolution.
    let (s_list, list_val) =
        read_json(call(&api, Method::GET, "/operator/v1/interrupted-calls", O, "").await).await;
    assert_eq!(s_list, StatusCode::OK);
    let (s_ev, ev_val) =
        read_json(call(&api, Method::GET, "/operator/v1/agent/job/evidence", O, "").await).await;
    assert_eq!(s_ev, StatusCode::OK);
    let (s_call, call_val) = read_json(
        call(
            &api,
            Method::GET,
            "/operator/v1/agent/job/evidence?call_id=r:4",
            O,
            "",
        )
        .await,
    )
    .await;
    assert_eq!(s_call, StatusCode::OK);
    assert_eq!(call_val["call"]["call_id"], "r:4");
    assert_eq!(call_val["call"]["tool_op"], "exec");
    assert_eq!(
        call_val["call"]["last_confirmed_stage"],
        "sandbox_submit_attempted"
    );
    assert_eq!(call_val["call"]["sandbox_id"], "sbx-9");
    assert!(call_val["call"]["command_id"].is_null());

    // Operator marks unknown and resolves sandbox with secret output.
    assert_eq!(
        call(
            &api,
            Method::POST,
            "/operator/v1/agent/job/mark-unknown",
            O,
            r#"{"event_id":"op-mu","call_id":"r:4","reason":"worker died"}"#,
        )
        .await
        .status(),
        StatusCode::OK
    );
    assert_eq!(
        call(
            &api,
            Method::POST,
            "/operator/v1/agent/job/resolve",
            O,
            r#"{"event_id":"op-res","call_id":"r:4","reason":"verified exit 0","text":"TOP_SECRET_SANDBOX_STDOUT_DEF","exit_code":0}"#,
        )
        .await
        .status(),
        StatusCode::OK
    );

    let (s_after, after_val) = read_json(
        call(
            &api,
            Method::GET,
            "/operator/v1/agent/job/evidence?call_id=r:4",
            O,
            "",
        )
        .await,
    )
    .await;
    assert_eq!(s_after, StatusCode::OK);
    assert_eq!(after_val["last_confirmed_transition"]["source"], "operator");
    assert_eq!(after_val["last_confirmed_transition"]["event_id"], "op-res");
    assert_eq!(after_val["call"]["status"], "completed");
    assert_eq!(after_val["call"]["last_confirmed_stage"], "resolved");
    assert_eq!(
        after_val["call"]["result_summary"],
        serde_json::json!({"ok": true, "exit_code": 0})
    );
    assert_eq!(
        after_val["call"]["allowed_actions"],
        serde_json::json!(["confirm_cleanup"])
    );

    // Ensure ZERO secrets leaked in any response across all stages.
    let all_payloads = format!("{ev0}{ev1}{list_val}{ev_val}{call_val}{after_val}");
    for secret in secrets {
        assert!(!all_payloads.contains(secret), "leaked secret: {secret}");
    }

    // Invalid or missing call_id query handling.
    assert_eq!(
        call(
            &api,
            Method::GET,
            "/operator/v1/agent/job/evidence?call_id=bad",
            O,
            ""
        )
        .await
        .status(),
        StatusCode::BAD_REQUEST
    );
    let (missing_status, missing_body) = read_json(
        call(
            &api,
            Method::GET,
            "/operator/v1/agent/job/evidence?call_id=r:99",
            O,
            "",
        )
        .await,
    )
    .await;
    assert_eq!(missing_status, StatusCode::NOT_FOUND);
    assert_eq!(missing_body["error"], "call_not_found");
}

#[tokio::test]
async fn recovery_reads_never_mutate_state_and_survive_restart_through_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let policy = Some(
        r#"[{"tenant":"a","objects":[{"kind":"agent","name":"job"}]},{"tenant":"b","objects":[]}]"#,
    );

    let first = open_app(dir.path(), policy);
    let first_api = router(first.clone());
    assert_eq!(
        call(
            &first_api,
            Method::POST,
            "/v1/agent/job/events",
            A,
            r#"{"event_id":"s1","command":{"op":"start","run_id":"r1","prompt":"hello"}}"#,
        )
        .await
        .status(),
        StatusCode::OK
    );
    first
        .runtime
        .send(
            "agent/a/job",
            "worker-claim-1",
            serde_json::json!({"op":"claim","call_id":"r1:1"}),
        )
        .unwrap();

    // Snapshot durable state before operator reads.
    let wake_before = first.runtime.wake_state("agent/a/job").unwrap().unwrap();
    let inspect_before = first.runtime.inspect("agent/a/job").unwrap().unwrap();
    assert!(first.runtime.ready_agents(0).unwrap().is_empty());

    // Repeated read-only operator calls must never mutate revision, state, or dispatch readiness.
    for _ in 0..3 {
        assert_eq!(
            call(
                &first_api,
                Method::GET,
                "/operator/v1/interrupted-calls",
                O,
                ""
            )
            .await
            .status(),
            StatusCode::OK
        );
        assert_eq!(
            call(
                &first_api,
                Method::GET,
                "/operator/v1/agent/job/evidence?call_id=r1:1",
                O,
                ""
            )
            .await
            .status(),
            StatusCode::OK
        );
    }
    assert_eq!(
        first.runtime.wake_state("agent/a/job").unwrap().unwrap(),
        wake_before
    );
    assert_eq!(
        first.runtime.inspect("agent/a/job").unwrap().unwrap(),
        inspect_before
    );
    assert!(first.runtime.ready_agents(0).unwrap().is_empty());

    // Drop server and restart cold on the same authority.
    drop(first_api);
    drop(first);

    let restarted = open_app(dir.path(), policy);
    let api = router(restarted.clone());
    let (status, list) =
        read_json(call(&api, Method::GET, "/operator/v1/interrupted-calls", O, "").await).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list["items"].as_array().unwrap().len(), 1);
    assert_eq!(list["items"][0]["call_id"], "r1:1");
    assert_eq!(list["items"][0]["status"], "started");
    assert_eq!(list["items"][0]["revision"], wake_before["revision"]);

    // Audited mark-unknown via existing route.
    let (status, mu) = read_json(
        call(
            &api,
            Method::POST,
            "/operator/v1/agent/job/mark-unknown",
            O,
            r#"{"event_id":"mu1","call_id":"r1:1","reason":"worker terminated after claim"}"#,
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(mu["event_id"], "mu1");
    assert_eq!(mu["reply"]["status"], "unknown");
    // Still not re-queued for automatic replay!
    assert!(restarted.runtime.ready_agents(0).unwrap().is_empty());

    // Restart a second time before resolving.
    drop(api);
    drop(restarted);

    let restarted2 = open_app(dir.path(), policy);
    let api2 = router(restarted2.clone());
    let (status, list2) =
        read_json(call(&api2, Method::GET, "/operator/v1/interrupted-calls", O, "").await).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list2["items"][0]["status"], "unknown");
    assert_eq!(list2["items"][0]["last_confirmed_stage"], "marked_unknown");
    assert_eq!(
        list2["items"][0]["unknown_audit"],
        serde_json::json!({"actor":"support","reason":"worker terminated after claim"})
    );
    assert_eq!(
        list2["items"][0]["allowed_actions"],
        serde_json::json!(["resolve"])
    );

    // Audited resolve via existing route.
    let (status, res) = read_json(
        call(
            &api2,
            Method::POST,
            "/operator/v1/agent/job/resolve",
            O,
            r#"{"event_id":"res1","call_id":"r1:1","reason":"provider confirmed outcome","text":"final answer"}"#,
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["event_id"], "res1");
    assert_eq!(res["reply"]["status"], "completed");

    // No longer listed as interrupted, evidence shows resolved, and nothing was replayed.
    let (status, list3) =
        read_json(call(&api2, Method::GET, "/operator/v1/interrupted-calls", O, "").await).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list3["items"], serde_json::json!([]));
    let (status, ev) = read_json(
        call(
            &api2,
            Method::GET,
            "/operator/v1/agent/job/evidence?call_id=r1:1",
            O,
            "",
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ev["call"]["status"], "completed");
    assert_eq!(ev["call"]["last_confirmed_stage"], "resolved");
    assert_eq!(
        ev["call"]["resolution"],
        serde_json::json!({"actor":"support","reason":"provider confirmed outcome"})
    );
    assert!(restarted2.runtime.ready_agents(0).unwrap().is_empty());
}

#[tokio::test]
async fn error_responses_include_stable_code_retryable_and_rejection_receipt() {
    let (_dir, _app, api) = setup();
    let first = r#"{"event_id":"e1","command":{"op":"start","run_id":"r1","prompt":"one"}}"#;
    assert_eq!(
        call(&api, Method::POST, "/v1/agent/job/events", A, first)
            .await
            .status(),
        StatusCode::OK
    );

    // Handler rejection returns 422 with stable code, retryable=false, and durable receipt with stripped event_id.
    let conflict_prompt =
        r#"{"event_id":"e2","command":{"op":"start","run_id":"r1","prompt":"two"}}"#;
    let (status, rejected) = read_json(
        call(
            &api,
            Method::POST,
            "/v1/agent/job/events",
            A,
            conflict_prompt,
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(rejected["error"], "rejected");
    assert_eq!(rejected["retryable"], false);
    assert_eq!(rejected["receipt"]["event_id"], "e2");
    assert_eq!(rejected["receipt"]["status"], "rejected");

    // Reusing an event_id with a different command returns 409 event_conflict.
    let reuse = r#"{"event_id":"e1","command":{"op":"cancel","run_id":"r1"}}"#;
    let (status, conflict) =
        read_json(call(&api, Method::POST, "/v1/agent/job/events", A, reuse).await).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(conflict["error"], "event_conflict");
    assert_eq!(conflict["retryable"], false);

    // Operator rejection also returns 422 with stripped operator event_id in durable receipt.
    let (status, op_rej) = read_json(
        call(
            &api,
            Method::POST,
            "/operator/v1/agent/job/resolve",
            O,
            r#"{"event_id":"op-bad","call_id":"missing:1","reason":"check","text":"none"}"#,
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(op_rej["error"], "rejected");
    assert_eq!(op_rej["retryable"], false);
    assert_eq!(op_rej["receipt"]["event_id"], "op-bad");
    assert_eq!(op_rej["receipt"]["status"], "rejected");
}

#[tokio::test]
async fn discovery_reports_multiple_interrupted_calls_across_cancelled_and_active_runs() {
    let dir = tempfile::tempdir().unwrap();
    let policy = Some(
        r#"[{"tenant":"a","objects":[{"kind":"agent","name":"multi"}]},{"tenant":"b","objects":[]}]"#,
    );
    let app = open_app(dir.path(), policy);
    let api = router(app.clone());
    let r = &app.runtime;
    let k = "agent/a/multi";

    // Run 1: claimed then cancelled -> leaves r1:1 unknown on a cancelled run.
    r.send(
        k,
        "public:s1",
        serde_json::json!({"op":"start","run_id":"r1","prompt":"first"}),
    )
    .unwrap();
    r.send(
        k,
        "drv-1",
        serde_json::json!({"op":"claim","call_id":"r1:1"}),
    )
    .unwrap();
    r.send(
        k,
        "public:c1",
        serde_json::json!({"op":"cancel","run_id":"r1"}),
    )
    .unwrap();

    // Run 2: started and claimed -> leaves r2:1 started on an active run.
    r.send(
        k,
        "public:s2",
        serde_json::json!({"op":"start","run_id":"r2","prompt":"second"}),
    )
    .unwrap();
    r.send(
        k,
        "drv-2",
        serde_json::json!({"op":"claim","call_id":"r2:1"}),
    )
    .unwrap();

    let (status, list) =
        read_json(call(&api, Method::GET, "/operator/v1/interrupted-calls", O, "").await).await;
    assert_eq!(status, StatusCode::OK);
    let items = list["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["call_id"], "r1:1");
    assert_eq!(items[0]["run_status"], "cancelled");
    assert_eq!(items[0]["status"], "unknown");
    assert_eq!(items[0]["allowed_actions"], serde_json::json!(["resolve"]));
    assert_eq!(items[1]["call_id"], "r2:1");
    assert_eq!(items[1]["run_status"], "active");
    assert_eq!(items[1]["status"], "started");
    assert_eq!(
        items[1]["allowed_actions"],
        serde_json::json!(["mark_unknown"])
    );
}

#[tokio::test]
async fn external_tool_access_is_per_credential_and_cannot_publish_results() {
    let (_dir, _app, api) = setup();
    let url = "/v1/agent/job/events";
    let body = r#"{"event_id":"r","command":{"op":"run_tools","run_id":"r","tools":[{"op":"exec","command":"pwd"}]}}"#;
    assert_eq!(
        call(&api, Method::POST, url, A, body).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&api, Method::POST, url, A2, body).await.status(),
        StatusCode::OK
    );
    let forged = r#"{"event_id":"forged","command":{"op":"workspace_result","call_id":"r:1"}}"#;
    assert_eq!(
        call(&api, Method::POST, url, A2, forged).await.status(),
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn operator_metrics_export_bounded_commit_stage_totals() {
    let (_d, app, api) = setup();
    let post = call(
        &api,
        Method::POST,
        "/v1/agent/job/events",
        A,
        r#"{"event_id":"private-event","command":{"op":"start","run_id":"private-run","prompt":"private-prompt"}}"#,
    )
    .await;
    assert_eq!(post.status(), StatusCode::OK);
    let metrics = call(&api, Method::GET, "/operator/metrics", O, "").await;
    assert_eq!(metrics.status(), StatusCode::OK);
    let body = to_bytes(metrics.into_body(), 65536).await.unwrap();
    let body = std::str::from_utf8(&body).unwrap();
    assert!(body.lines().any(|line| line == "regional_admitted_total 2"));
    let snapshot = app.runtime.commit_metrics();
    assert!(body.contains("# TYPE regional_commit_stage_nanoseconds histogram"));
    for stage in snapshot.stages {
        assert!(body.lines().any(|line| line
            == format!(
                "regional_commit_stage_nanoseconds_bucket{{stage=\"{}\",le=\"+Inf\"}} {}",
                stage.stage, stage.count
            )));
        for (bound, count) in COMMIT_STAGE_BOUNDS_NS
            .into_iter()
            .zip(stage.cumulative_buckets)
        {
            assert!(body.lines().any(|line| line
                == format!(
                "regional_commit_stage_nanoseconds_bucket{{stage=\"{}\",le=\"{bound}\"}} {count}",
                stage.stage
            )));
        }
        assert!(body.lines().any(|line| line
            == format!(
                "regional_commit_stage_nanoseconds_count{{stage=\"{}\"}} {}",
                stage.stage, stage.count
            )));
        assert!(body.lines().any(|line| line
            == format!(
                "regional_commit_stage_nanoseconds_sum{{stage=\"{}\"}} {}",
                stage.stage, stage.nanoseconds_total
            )));
    }
    assert!(snapshot.publish_attempt_bytes_total > 0);
    assert!(body.lines().any(|line| line
        == format!(
            "regional_commit_publish_attempt_bytes_total {}",
            snapshot.publish_attempt_bytes_total
        )));
    assert!(!body.contains("private-"));
}

#[tokio::test]
async fn run_inspection_returns_only_the_requested_snapshot_and_enforces_scope() {
    let dir = tempfile::tempdir().unwrap();
    let policy = r#"[
        {"tenant":"a","objects":[{"kind":"agent","name":"job"},{"kind":"agent","name":"unused"},{"kind":"approval","name":"job"}]},
        {"tenant":"b","objects":[{"kind":"agent","name":"job"}]}
    ]"#;
    let app = open_app(dir.path(), Some(policy));
    let api = router(app.clone());
    let run = "/v1/agent/job/runs/r.1";
    let body = r#"{"event_id":"run","command":{"op":"run_tools","run_id":"r.1","tools":[{"op":"write_file","path":"one.txt","content":"hello"},{"op":"read_file","path":"one.txt"}]}}"#;
    assert_eq!(
        call(&api, Method::POST, "/v1/agent/job/events", A2, body)
            .await
            .status(),
        StatusCode::OK
    );
    for (event, call_id) in [("write", "r.1:1"), ("read", "r.1:2")] {
        app.runtime
            .send(
                "agent/a/job",
                event,
                json!({"op":"claim","call_id":call_id}),
            )
            .unwrap();
    }
    app.runtime
        .send(
            "agent/a/job",
            "other",
            json!({"op":"start","run_id":"other","prompt":"unrelated"}),
        )
        .unwrap();

    let (status, body) = read_json(call(&api, Method::GET, run, A, "").await).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        json!({"run_id":"r.1","status":"completed","archived":false,"calls":[
            {"call_id":"r.1:1","kind":"tool","status":"completed","result":{"ok":true}},
            {"call_id":"r.1:2","kind":"tool","status":"completed","result":{"ok":true,"content":"hello"}}
        ]})
    );

    for (path, token, status) in [
        (run, "bad", StatusCode::UNAUTHORIZED),
        (run, O, StatusCode::FORBIDDEN),
        (run, B, StatusCode::NOT_FOUND),
        ("/v1/agent/denied/runs/r.1", A, StatusCode::FORBIDDEN),
        ("/v1/agent/unused/runs/r.1", A, StatusCode::NOT_FOUND),
        ("/v1/agent/job/runs/missing", A, StatusCode::NOT_FOUND),
        ("/v1/agent/job/runs/r%2f1", A, StatusCode::BAD_REQUEST),
        ("/v1/agent/job/runs/r:1", A, StatusCode::BAD_REQUEST),
        ("/v1/approval/job/runs/r.1", A, StatusCode::NOT_FOUND),
    ] {
        assert_eq!(
            call(&api, Method::GET, path, token, "").await.status(),
            status,
            "{path}"
        );
    }
    assert!(app.runtime.inspect("agent/a/unused").unwrap().is_none());
    assert!(app.runtime.inspect("agent/b/job").unwrap().is_none());
}

#[tokio::test]
async fn github_operator_resolution_redacts_provider_result() {
    let (_dir, app, api) = setup();
    let key = "agent/a/job";
    for (id, command) in [
        (
            "start",
            serde_json::json!({"op":"run_tools","run_id":"r","tools":[{"op":"github_read_file","path":"info"}]}),
        ),
        ("claim", serde_json::json!({"op":"claim","call_id":"r:1"})),
        (
            "bind",
            serde_json::json!({"op":"github_bind","call_id":"r:1","target":"owner/docs@main"}),
        ),
        (
            "unknown",
            serde_json::json!({"op":"mark_unknown","call_id":"r:1"}),
        ),
    ] {
        app.runtime.send(key, id, command).unwrap();
    }
    let route = "/operator/v1/agent/job/resolve";
    let body = r#"{"event_id":"confirm","call_id":"r:1","reason":"verified base file","result":{"content":"private-file-contents"}}"#;
    assert_eq!(
        call(&api, Method::POST, route, A, body).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&api, Method::POST, route, O, body).await.status(),
        StatusCode::OK
    );
    let evidence = call(
        &api,
        Method::GET,
        "/operator/v1/agent/job/evidence?call_id=r:1",
        O,
        "",
    )
    .await;
    assert_eq!(evidence.status(), StatusCode::OK);
    let bytes = to_bytes(evidence.into_body(), 65536).await.unwrap();
    let evidence: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(evidence["call"]["github_target"], "owner/docs@main");
    assert_eq!(evidence["call"]["result_summary"]["present"], true);
    assert_eq!(evidence["call"]["resolution"]["actor"], "support");
    assert!(!evidence.to_string().contains("private-file-contents"));
}

const WORKER: &str = "wwwwwwwwwwwwwwwwwwwwwwwwwwwwwwww";
const LIMITS_ROUTE: &str = "/internal/v1/limits";
const OBJECT_ROUTE: &str = "/internal/v1/objects/agent/a/job";

async fn response_json(reply: Response, expected: StatusCode) -> Value {
    let status = reply.status();
    let bytes = to_bytes(reply.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(status, expected, "{}", String::from_utf8_lossy(&bytes));
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn worker_credentials_are_optional_and_disjoint_from_tenant_and_operator_credentials() {
    let (dir, _, disabled) = setup();
    assert_eq!(
        call(&disabled, Method::GET, LIMITS_ROUTE, WORKER, "")
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    for invalid in ["", "short", A, O] {
        assert!(configured_app(dir.path(), None, Some(invalid)).is_err());
    }
    let app = configured_app(dir.path(), None, Some(WORKER)).unwrap();
    let api = router(app.clone());
    let no_auth = Request::builder()
        .uri(LIMITS_ROUTE)
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        api.clone().oneshot(no_auth).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    for token in [A, O, "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"] {
        assert_eq!(
            call(&api, Method::GET, LIMITS_ROUTE, token, "")
                .await
                .status(),
            StatusCode::UNAUTHORIZED
        );
    }
    for route in ["/v1/agent/job", "/operator/metrics"] {
        assert_eq!(
            call(&api, Method::GET, route, WORKER, "").await.status(),
            StatusCode::UNAUTHORIZED
        );
    }
    assert_eq!(
        response_json(
            call(&api, Method::GET, LIMITS_ROUTE, WORKER, "").await,
            StatusCode::OK
        )
        .await["max_command_bytes"],
        app.runtime.limits().max_command_bytes
    );
}

#[tokio::test]
async fn worker_denial_is_internal_and_cannot_replace_client_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let app = configured_app(dir.path(), None, Some(WORKER)).unwrap();
    let api = router(app.clone());
    let public = "/v1/agent/job/events";
    let worker = format!("{OBJECT_ROUTE}/send");
    let start = r#"{"event_id":"start","command":{"op":"start","run_id":"r","prompt":"hi"}}"#;
    let deny = r#"{"event_id":"deny","command":{"op":"cancel_pending","call_id":"r:1","previous_attempt":0}}"#;
    let cancel = r#"{"event_id":"cancel","command":{"op":"cancel","run_id":"r"}}"#;
    let old = r#"{"event_id":"null","command":{"op":"offline_claim","call_id":"r:1","previous_attempt":1,"image_digest":null,"now":1}}"#;
    response_json(
        call(&api, Method::POST, public, A, start).await,
        StatusCode::OK,
    )
    .await;
    response_json(
        call(&api, Method::POST, public, A, deny).await,
        StatusCode::FORBIDDEN,
    )
    .await;
    for cmd in [cancel, old] {
        response_json(
            call(&api, Method::POST, &worker, WORKER, cmd).await,
            StatusCode::FORBIDDEN,
        )
        .await;
    }
    let state = response_json(
        call(&api, Method::GET, OBJECT_ROUTE, WORKER, "").await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(state["runs"][0]["status"], "active");
    response_json(
        call(&api, Method::POST, public, A, cancel).await,
        StatusCode::OK,
    )
    .await;
    // Public IDs are namespaced separately. Seed a pre-upgrade worker receipt.
    app.runtime
        .send("agent/a/job", "cancel", json!({"op":"cancel","run_id":"r"}))
        .unwrap();
    let replay = response_json(
        call(&api, Method::POST, &worker, WORKER, cancel).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(replay["fresh"], false);
    assert_eq!(replay["receipt"]["reply"]["status"], "cancelled");
    let denied = response_json(
        call(&api, Method::POST, &worker, WORKER, deny).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(denied["receipt"]["reply"]["accepted"], false);
}

#[tokio::test]
async fn worker_arrival_hints_are_authenticated_bounded_and_leave_capacity_for_writes() {
    let dir = tempfile::tempdir().unwrap();
    let app = configured_app(dir.path(), None, Some(WORKER)).unwrap();
    let api = router(app.clone());
    let url = "/internal/v1/ready-changes?after=0";
    let limits = response_json(
        call(&api, Method::GET, LIMITS_ROUTE, WORKER, "").await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(limits["ready_generation"], 0);
    for token in [A, O] {
        assert_eq!(
            call(&api, Method::GET, url, token, "").await.status(),
            StatusCode::UNAUTHORIZED
        );
    }
    let mut waiters = Vec::new();
    for _ in 0..app.limits.global_slots {
        let mut waiter = Box::pin(call(&api, Method::GET, url, WORKER, ""));
        assert!(futures_util::poll!(&mut waiter).is_pending());
        waiters.push(waiter);
    }
    assert_eq!(app.slots.available_permits(), app.limits.global_slots);
    assert_eq!(
        call(&api, Method::GET, url, WORKER, "").await.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    let start = r#"{"event_id":"start","command":{"op":"start","run_id":"r","prompt":"hi"}}"#;
    assert_eq!(
        call(&api, Method::POST, "/v1/agent/job/events", A, start)
            .await
            .status(),
        StatusCode::OK
    );
    // All waiters receive the same advisory change, even a worker that
    // starts its request after publication without a pending long poll.
    for waiter in waiters {
        let result = response_json(waiter.await, StatusCode::OK).await;
        assert_eq!(result, 1);
    }
    assert_eq!(
        response_json(
            call(&api, Method::GET, url, WORKER, "").await,
            StatusCode::OK
        )
        .await,
        1
    );
    assert_eq!(app.runtime.ready_agents(1).unwrap(), ["agent/a/job"]);
}

#[tokio::test]
async fn draining_owner_releases_active_waits_without_announcing_work() {
    let dir = tempfile::tempdir().unwrap();
    let app = configured_app(dir.path(), None, Some(WORKER)).unwrap();
    let api = router(app.clone());
    let url = "/internal/v1/ready-changes?after=0";
    let mut waiter = Box::pin(call(&api, Method::GET, url, WORKER, ""));
    assert!(futures_util::poll!(&mut waiter).is_pending());
    app.begin_drain();
    let reply = futures_util::poll!(&mut waiter);
    let std::task::Poll::Ready(reply) = reply else {
        panic!("drain left a pending wait")
    };
    assert_eq!(response_json(reply, StatusCode::OK).await, 0);
    assert_eq!(
        call(&api, Method::GET, url, WORKER, "").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn worker_claim_and_replay_share_the_tenant_objects_committed_state() {
    let dir = tempfile::tempdir().unwrap();
    let grants =
        r#"[{"tenant":"a","objects":[{"kind":"agent","name":"job"}]},{"tenant":"b","objects":[]}]"#;
    let app = configured_app(dir.path(), Some(grants), Some(WORKER)).unwrap();
    let api = router(app.clone());
    let send_route = format!("{OBJECT_ROUTE}/send");
    let ready = "/internal/v1/ready-agents?now=1";
    let public = "/v1/agent/job/events";
    let start = r#"{"event_id":"start","command":{"op":"start","run_id":"r","prompt":"hi"}}"#;
    let claim = r#"{"event_id":"one","command":{"op":"claim","call_id":"r:1"}}"#;
    assert_eq!(
        call(&api, Method::GET, OBJECT_ROUTE, WORKER, "")
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(&api, Method::GET, "/v1/agent/job", B, "")
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(
            &api,
            Method::GET,
            "/internal/v1/objects/agent/b/job",
            WORKER,
            ""
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    response_json(
        call(&api, Method::POST, public, A, start).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        response_json(
            call(&api, Method::GET, ready, WORKER, "").await,
            StatusCode::OK
        )
        .await,
        json!(["agent/a/job"])
    );
    assert_eq!(
        call(&api, Method::POST, public, A, claim).await.status(),
        StatusCode::FORBIDDEN
    );
    let send = || call(&api, Method::POST, &send_route, WORKER, claim);
    let first = response_json(send().await, StatusCode::OK).await;
    assert_eq!(first["fresh"], true);
    assert_eq!(first["receipt"]["reply"]["claimed"], true);
    let second = response_json(send().await, StatusCode::OK).await;
    assert_eq!(second, json!({"fresh":false,"receipt":first["receipt"]}));
    let state = response_json(
        call(&api, Method::GET, OBJECT_ROUTE, WORKER, "").await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(state, app.runtime.inspect("agent/a/job").unwrap().unwrap());
    assert_eq!(state["calls"][0]["status"], "started");
    assert_eq!(
        response_json(
            call(&api, Method::GET, ready, WORKER, "").await,
            StatusCode::OK
        )
        .await,
        json!([])
    );

    let conflicting = claim.replace("r:1", "r:2");
    let error = response_json(
        call(&api, Method::POST, &send_route, WORKER, &conflicting).await,
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(error["error"], "event_conflict");
    assert_eq!(error["retryable"], false);

    for bad in [
        "agent/a/%6aob",
        "agent/a.b/job",
        "custom/a/job",
        "agent/a/j.ob",
    ] {
        assert_eq!(
            call(
                &api,
                Method::GET,
                &format!("/internal/v1/objects/{bad}"),
                WORKER,
                ""
            )
            .await
            .status(),
            StatusCode::BAD_REQUEST
        );
    }
    // The envelope still fits, so the runtime reports the command-size error.
    let large_command = json!({"event_id":"large","command":{"op":"start","prompt":"x".repeat(app.runtime.limits().max_command_bytes)}}).to_string();
    let too_large = response_json(
        call(&api, Method::POST, &send_route, WORKER, &large_command).await,
        StatusCode::PAYLOAD_TOO_LARGE,
    )
    .await;
    assert_eq!(too_large["error"], "too_large");
    let oversized = "x".repeat(app.runtime.limits().max_command_bytes + 1025);
    assert_eq!(
        call(&api, Method::POST, &send_route, WORKER, &oversized)
            .await
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
}

#[test]
fn unconfirmed_send_error_preserves_wire_retry_contract() {
    let err = ApiError::from_runtime(regional_runtime::Error::Unconfirmed {
        key: "agent/a/job".into(),
        event_id: "one".into(),
        detail: "lost ack".into(),
    });
    assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(err.body["error"], "unconfirmed");
    assert_eq!(err.body["retryable"], true);
}

#[test]
fn cache_memory_is_configurable_and_bounded() {
    let parse = |raw: &str| serde_json::from_str::<Limits>(raw).unwrap().validate();
    let bytes = |limits: Limits| limits.runtime(Registry::builtin()).limits.max_cached_bytes;
    assert_eq!(bytes(parse("{}").unwrap()), 128 << 20);
    assert_eq!(bytes(parse(r#"{"cached_mib":32}"#).unwrap()), 32 << 20);
    for raw in [r#"{"cached_mib":7}"#, r#"{"cached_mib":65537}"#] {
        assert!(parse(raw).is_err(), "{raw}");
    }
}

#[tokio::test]
async fn custom_registry_fails_closed_by_default_and_enforces_grants_and_boundaries() {
    use regional_runtime::{FnHandler, Handler};
    use rusqlite::Transaction;

    const WORKER: &str = "wwwwwwwwwwwwwwwwwwwwwwwwwwwwwwww";

    struct PrivateOnly;
    impl Handler for PrivateOnly {
        fn apply(&self, _tx: &Transaction<'_>, cmd: &Value) -> Result<Value, String> {
            Ok(json!({"echo": cmd["op"]}))
        }
        fn inspect(&self, _tx: &Transaction<'_>) -> Result<Value, String> {
            Ok(json!({"ok": true}))
        }
    }

    fn custom_apply(_tx: &Transaction<'_>, cmd: &Value) -> Result<Value, String> {
        Ok(json!({"op": cmd["op"]}))
    }
    fn custom_inspect(_tx: &Transaction<'_>) -> Result<Value, String> {
        Ok(json!({"kind": "custom"}))
    }
    fn custom_external(cmd: &Value) -> Result<(), String> {
        if cmd.get("op").and_then(Value::as_str) == Some("alarm_only") {
            return Err("alarm only".into());
        }
        Ok(())
    }
    fn custom_public(cmd: &Value) -> Result<(), String> {
        match cmd.get("op").and_then(Value::as_str) {
            Some("ping") => Ok(()),
            _ => Err("internal command".into()),
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("custom.sqlite");

    // Empty registry and non-HTTP-safe kind names are rejected at startup.
    assert!(App::with_registry(
        &db,
        Registry::empty(),
        entries(),
        Limits::default(),
        None,
        None
    )
    .is_err());
    let mut dotted = Registry::empty();
    dotted.register("bad.kind", PrivateOnly).unwrap();
    assert!(App::with_registry(&db, dotted, entries(), Limits::default(), None, None).is_err());

    let mut registry = Registry::empty();
    registry.register("private_only", PrivateOnly).unwrap();
    registry
        .register(
            "custom",
            FnHandler::new(custom_apply, custom_inspect)
                .with_admit_external(custom_external)
                .with_admit_public(custom_public),
        )
        .unwrap();

    // Grants referencing an unregistered kind ("approval") are rejected.
    let bad_grants = r#"[{"tenant":"a","objects":[{"kind":"approval","name":"job"}]},{"tenant":"b","objects":[]}]"#;
    assert!(App::with_registry(
        &db,
        registry.clone(),
        entries(),
        Limits::default(),
        Some(bad_grants),
        Some(WORKER),
    )
    .is_err());

    let grants = r#"[
        {"tenant":"a","objects":[{"kind":"custom","name":"ok"},{"kind":"private_only","name":"p1"}]},
        {"tenant":"b","objects":[]}
    ]"#;
    let app = App::with_registry(
        &db,
        registry,
        entries(),
        Limits::default(),
        Some(grants),
        Some(WORKER),
    )
    .unwrap();
    let api = router(app.clone());

    // Handler without admit_public fails closed on public HTTP ingress.
    assert_eq!(
        call(
            &api,
            Method::POST,
            "/v1/private_only/p1/events",
            A,
            r#"{"event_id":"e1","command":{"op":"anything"}}"#,
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    // Internal worker ingress can still invoke a handler whose admit_external allows it.
    assert_eq!(
        call(
            &api,
            Method::POST,
            "/internal/v1/objects/private_only/a/p1/send",
            WORKER,
            r#"{"event_id":"w1","command":{"op":"worker_step"}}"#,
        )
        .await
        .status(),
        StatusCode::OK
    );

    // Public command succeeds on granted object, while unauthorized name is denied (403).
    assert_eq!(
        call(
            &api,
            Method::POST,
            "/v1/custom/ok/events",
            A,
            r#"{"event_id":"pub1","command":{"op":"ping"}}"#,
        )
        .await
        .status(),
        StatusCode::OK
    );
    assert_eq!(
        call(
            &api,
            Method::POST,
            "/v1/custom/denied/events",
            A,
            r#"{"event_id":"pub2","command":{"op":"ping"}}"#,
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );

    // Internal-only and alarm-only commands are denied on public ingress (403).
    for cmd in [
        r#"{"event_id":"int1","command":{"op":"internal_only"}}"#,
        r#"{"event_id":"alm1","command":{"op":"alarm_only"}}"#,
    ] {
        assert_eq!(
            call(&api, Method::POST, "/v1/custom/ok/events", A, cmd)
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
    }

    // Internal-only succeeds on worker ingress, while alarm-only is rejected as invalid_command (400).
    assert_eq!(
        call(
            &api,
            Method::POST,
            "/internal/v1/objects/custom/a/ok/send",
            WORKER,
            r#"{"event_id":"w2","command":{"op":"internal_only"}}"#,
        )
        .await
        .status(),
        StatusCode::OK
    );
    assert_eq!(
        call(
            &api,
            Method::POST,
            "/internal/v1/objects/custom/a/ok/send",
            WORKER,
            r#"{"event_id":"w3","command":{"op":"alarm_only"}}"#,
        )
        .await
        .status(),
        StatusCode::BAD_REQUEST
    );

    // Unregistered built-in kind ("approval") is rejected with 400 when not in registry.
    assert_eq!(
        call(&api, Method::GET, "/v1/approval/job", A, "")
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    // Run inspection remains 404 on non-agent custom kinds.
    assert_eq!(
        call(&api, Method::GET, "/v1/custom/ok/runs/r1", A, "")
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    // Denied name never created storage.
    assert!(app.runtime().inspect("custom/a/denied").unwrap().is_none());
}

#[tokio::test]
async fn offline_expiry_is_scheduler_only_and_operator_sees_automatic_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let app = configured_app(dir.path(), None, Some(WORKER)).unwrap();
    let api = router(app.clone());
    app.runtime
        .send(
            "agent/a/job",
            "start",
            json!({"op":"run_tools","run_id":"r",
        "tools":[{"op":"exec","command":"echo private"}]}),
        )
        .unwrap();
    let route = format!("{OBJECT_ROUTE}/send");
    let post = |id: &str, cmd: Value| json!({"event_id":id,"command":cmd}).to_string();
    let claim = |now| {
        json!({"op":"offline_claim","call_id":"r:1",
        "now":now,"previous_attempt":0,"image_digest":"a".repeat(64)})
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    for (url, token, body) in [
        ("/v1/agent/job/events", A2, post("bad", claim(now))),
        (route.as_str(), WORKER, post("skew", claim(now + 300))),
        (
            route.as_str(),
            WORKER,
            post(
                "expire",
                json!({"op":"offline_expire","call_id":"r:1","attempt":1}),
            ),
        ),
    ] {
        assert!(call(&api, Method::POST, url, token, &body)
            .await
            .status()
            .is_client_error());
    }
    response_json(
        call(
            &api,
            Method::POST,
            &route,
            WORKER,
            &post("first", claim(now)),
        )
        .await,
        StatusCode::OK,
    )
    .await;
    let evidence = response_json(
        call(
            &api,
            Method::GET,
            "/operator/v1/agent/job/evidence?call_id=r:1",
            O,
            "",
        )
        .await,
        StatusCode::OK,
    )
    .await;
    let c = &evidence["call"];
    assert_eq!(c["offline"], json!({"attempt":1,"expires_at":now+35}));
    assert_eq!(c["allowed_actions"], json!([]));
    assert_eq!(c["last_confirmed_stage"], "offline_claimed");
    assert!(!evidence.to_string().contains("echo private"));
}

fn workspace_fixture(dir: &FsPath) -> (Arc<App>, Router, String) {
    let mut app = open_app(dir, None);
    let path = dir.join("artifacts");
    Arc::get_mut(&mut app).unwrap().workspaces =
        Some(regional_workspace::ArtifactCache::new(path.clone()));
    let mut base = String::new();
    for key in ["agent/a/job", "agent/a/fork"] {
        if app.runtime.inspect(key).unwrap().is_none() {
            let mut tree = regional_workspace::Tree::empty(
                regional_workspace::Store::open(&path, key).unwrap(),
            );
            tree.write_file("hello", b"original").unwrap();
            base = tree.finish().unwrap().0;
            app.runtime.send(key,"init",json!({"op":"import_tree","digest":base,"inline_digest":format!("{:x}",Sha256::digest([]))})).unwrap();
        }
    }
    (app.clone(), router(app), base)
}

const WS: &str = "/v1/agent/job/workspace";
async fn wjson(api: &Router, method: Method, url: &str, body: &str) -> Value {
    response_json(call(api, method, url, A2, body).await, StatusCode::OK).await
}

#[tokio::test]
async fn workspace_resumes_rejects_stale_uploads_and_forks_by_reference() {
    let dir = tempfile::tempdir().unwrap();
    let (app, api, base) = workspace_fixture(dir.path());
    let query = format!("base={base}&generation=0");
    for token in [A, B, O] {
        assert_eq!(
            call(&api, Method::GET, WS, token, "").await.status(),
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(wjson(&api, Method::GET, WS, "").await["empty"], false);
    let cp = format!("{WS}/checkpoints?id=cp&name=original&{query}");
    wjson(&api, Method::POST, &cp, "").await;
    let data = "a".repeat(regional_workspace::CHUNK);
    let sha = format!("{:x}", Sha256::digest(format!("{data}tail")));
    let upload = format!("{WS}/uploads?id=u");
    let begin = format!(
        "{upload}&{query}&sha256={sha}&size={}&path=hello",
        data.len() + 4
    );
    wjson(&api, Method::POST, &begin, "").await;
    wjson(
        &api,
        Method::PATCH,
        &format!("{upload}&offset={}", data.len()),
        "tail",
    )
    .await;
    let commit = format!("{WS}/uploads/commit?id=u");
    assert_eq!(
        call(&api, Method::POST, &commit, A2, "").await.status(),
        400
    );
    assert_eq!(
        wjson(&api, Method::GET, WS, "").await["workspace"]["digest"],
        base
    );
    drop(api);
    drop(app);
    let (app, api, _) = workspace_fixture(dir.path());
    assert_eq!(
        wjson(&api, Method::GET, &upload, "").await["offsets"],
        json!([data.len()])
    );
    wjson(&api, Method::PATCH, &upload, &data).await;
    wjson(&api, Method::PATCH, &upload, &data).await;
    assert_eq!(
        call(&api, Method::PATCH, &upload, A2, &"b".repeat(data.len()))
            .await
            .status(),
        409
    );
    let root = wjson(&api, Method::POST, &commit, "").await["workspace"].clone();
    let head = root["digest"].as_str().unwrap();
    assert_eq!(root["generation"], 1);
    let receipt = wjson(&api, Method::GET, &format!("{WS}/receipts?id=u"), "").await;
    assert_eq!(receipt["reply"]["workspace"], root);
    assert!(
        app.runtime
            .inspect("agent/a/job")
            .unwrap()
            .unwrap()
            .to_string()
            .len()
            < 2048
    );
    let put = format!("{WS}/files?id=stale&path=hello&{query}");
    assert_eq!(
        call(&api, Method::PUT, &put, A2, "stale").await.status(),
        409
    );
    let fork = format!("/v1/agent/fork/workspace/fork?id=f&source=job&head={head}&{query}");
    wjson(&api, Method::POST, &fork, "").await;
    let restore = format!("{WS}/restore?id=back&base={head}&generation=1&name=original");
    assert_eq!(
        wjson(&api, Method::POST, &restore, "").await["workspace"]["digest"],
        base
    );
    let res = api
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/agent/fork/workspace/files?path=hello")
                .header(AUTHORIZATION, format!("Bearer {A2}"))
                .header("Range", "bytes=262143-")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), 206);
    assert_eq!(&to_bytes(res.into_body(), 16).await.unwrap()[..], b"atail");
    let res = call(&api, Method::GET, &format!("{WS}/files?path=hello"), A2, "").await;
    assert_eq!(
        &to_bytes(res.into_body(), 16).await.unwrap()[..],
        b"original"
    );
    let diff = wjson(
        &api,
        Method::GET,
        &format!("{WS}/diff?base={base}&head={head}"),
        "",
    )
    .await;
    assert_eq!(diff["total"], 1);
    assert_eq!(diff["changes"][0]["path"], "hello");
    assert_eq!(
        call(
            &api,
            Method::GET,
            &format!("{WS}/files?path=hello&head={}", "0".repeat(64)),
            A2,
            ""
        )
        .await
        .status(),
        409
    );
}

#[tokio::test]
async fn workspace_pages_all_ten_thousand_changes_across_new_publication() {
    let dir = tempfile::tempdir().unwrap();
    let (app, api, base) = workspace_fixture(dir.path());
    let mut tree = regional_workspace::Tree::open(
        regional_workspace::Store::open(&dir.path().join("artifacts"), "agent/a/job").unwrap(),
        &base,
    )
    .unwrap();
    for i in 0..10000 {
        tree.write_file(&format!("d{}/{i:05}", i / 1000), b"test")
            .unwrap();
    }
    let head = tree.finish().unwrap().0;
    app.runtime
        .send(
            "agent/a/job",
            "publish",
            json!({"op":"publish_workspace","base":{"generation":0,"digest":base},
        "action":{"kind":"write","path":"test","bytes":4,"digest":head}}),
        )
        .unwrap();
    let mut seen = HashSet::new();
    let mut offset = 0;
    loop {
        let page = wjson(
            &api,
            Method::GET,
            &format!("{WS}/diff?base={base}&head={head}&limit=512&offset={offset}"),
            "",
        )
        .await;
        assert_eq!(page["total"], 10000);
        for change in page["changes"].as_array().unwrap() {
            assert!(seen.insert(change["path"].as_str().unwrap().to_owned()));
        }
        if offset == 0 {
            wjson(
                &api,
                Method::PUT,
                &format!("{WS}/files?id=more&base={head}&generation=1&path=extra"),
                "later",
            )
            .await;
        }
        let Some(next) = page["next"].as_u64() else {
            break;
        };
        offset = next;
    }
    assert_eq!(seen.len(), 10000);
    assert!(!seen.contains("extra"));
}

#[tokio::test]
async fn workspace_rejects_corrupt_uploads_busy_agents_and_legacy_bulk_commands() {
    let dir = tempfile::tempdir().unwrap();
    let (app, api, base) = workspace_fixture(dir.path());
    let query = format!("base={base}&generation=0");
    let upload = format!("{WS}/uploads?id=bad");
    wjson(
        &api,
        Method::POST,
        &format!(
            "{upload}&{query}&path=hello&size=4&sha256={}",
            "0".repeat(64)
        ),
        "",
    )
    .await;
    wjson(&api, Method::PATCH, &upload, "oops").await;
    assert_eq!(
        call(
            &api,
            Method::POST,
            &format!("{WS}/uploads/commit?id=bad"),
            A2,
            ""
        )
        .await
        .status(),
        400
    );
    wjson(&api, Method::DELETE, &upload, "").await;
    assert_eq!(call(&api, Method::GET, &upload, A2, "").await.status(), 404);
    for op in ["read_blob", "write_blob", "changes", "import_archive"] {
        let cmd = json!({"op":"run_tools","run_id":"bulk","tools":[{"op":op}]});
        assert_eq!(
            call(
                &api,
                Method::POST,
                "/v1/agent/job/events",
                A2,
                &json!({"event_id":"bulk","command":cmd}).to_string()
            )
            .await
            .status(),
            403
        );
    }
    app.runtime
        .send(
            "agent/a/job",
            "start",
            json!({"op":"run_tools","run_id":"busy","tools":[{"op":"exec","command":"true"}]}),
        )
        .unwrap();
    assert_eq!(
        call(
            &api,
            Method::PUT,
            &format!("{WS}/files?id=busy&path=hello&{query}"),
            A2,
            "oops"
        )
        .await
        .status(),
        409
    );
    assert_eq!(
        wjson(&api, Method::GET, WS, "").await["workspace"],
        json!({"generation":0,"digest":base})
    );
}

#[test]
fn bad_verification_config_fails_closed() {
    for invalid in [
        r#"[{"tenant":"a","agent":"one"},{"tenant":"a","agent":"one"}]"#,
        r#"[{"tenant":"a","agent":"other/job"}]"#,
        r#"[{"tenant":"a","agent":"one","fallback":true}]"#,
        r#"[{"tenant":"a","agent":"one","bun_cache":{"layer":"x","lock_sha256":"y","package_sha256":"z"}}]"#,
    ] {
        assert!(workspace::Verifiers::parse(invalid).is_err());
    }
}

const VERIFY: &str = "/v1/agent/fork/workspace/verify";
const CHECK: &str = r#"{"install":"none","command":"test -f hello"}"#;

fn verifier(dir: &FsPath) -> (Arc<App>, Router, String) {
    let (mut app, api, base) = workspace_fixture(dir);
    drop(api);
    Arc::get_mut(&mut app).unwrap().verifiers =
        workspace::Verifiers::parse(r#"[{"tenant":"a","agent":"fork"}]"#).unwrap();
    (app.clone(), router(app), base)
}

#[tokio::test]
async fn verification_requires_grants_a_separate_target_and_pinned_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let (app, api, base) = verifier(dir.path());
    let url = format!("{VERIFY}?id=test&source=job&head={base}&base={base}&generation=0");
    for (uri, token, body, status) in [
        (url.clone(), A, CHECK, 403),
        (url.replace("source=job", "source=fork"), A2, CHECK, 400),
        (
            url.replace("source=job", "source=other%2Fjob"),
            A2,
            CHECK,
            400,
        ),
        (
            url.replace(&format!("head={base}"), "head="),
            A2,
            CHECK,
            400,
        ),
        (url.replace("head=", "head=x"), A2, CHECK, 409),
        (url.replace("generation=0", "generation=1"), A2, CHECK, 409),
        (url.replace("/fork/", "/job/"), A2, CHECK, 422),
        (
            url.clone(),
            A2,
            r#"{"install":"bun-frozen","command":"true"}"#,
            422,
        ),
        (
            url.clone(),
            A2,
            r#"{"install":"npm","command":"true"}"#,
            422,
        ),
        (url.clone(), A2, r#"{"install":"none","command":" "}"#, 400),
        (
            url,
            A2,
            r#"{"install":"none","command":"true","layer":"x"}"#,
            400,
        ),
        (
            "/v1/agent/fork/events".into(),
            A2,
            r#"{"event_id":"inject","command":{"op":"verify_workspace"}}"#,
            403,
        ),
    ] {
        assert_eq!(
            call(&api, Method::POST, &uri, token, body).await.status(),
            status,
            "{uri}"
        );
    }
    let rt = &app.runtime;
    assert!(rt.ready_agents(0).unwrap().is_empty());
    assert!(rt.receipt("agent/a/fork", "ws:test").unwrap().is_none());
    assert_eq!(
        rt.inspect("agent/a/fork").unwrap().unwrap()["workspace"]["generation"],
        0
    );
}

#[tokio::test]
async fn verification_binds_one_run_to_the_fork_and_rechecks_source_when_reporting() {
    let dir = tempfile::tempdir().unwrap();
    let (app, api, base) = verifier(dir.path());
    let source = wjson(
        &api,
        Method::PUT,
        &format!("{WS}/files?id=edit&path=hello&base={base}&generation=0"),
        "changed",
    )
    .await;
    let head = source["workspace"]["digest"].as_str().unwrap();
    let url = format!("{VERIFY}?id=test&source=job&head={head}&base={base}&generation=0");
    let reply = wjson(&api, Method::POST, &url, CHECK).await;
    let input = &reply["workspace"];
    assert_eq!(*input, json!({"digest":head,"generation":1}));
    let key = "agent/a/fork";
    let rt = &app.runtime;
    assert_eq!(rt.ready_agents(0).unwrap(), [key]);
    assert_eq!(rt.receipt(key, "ws:test").unwrap().unwrap()["reply"], reply);
    let report = format!("{VERIFY}?id=test");
    let pending = wjson(&api, Method::GET, &report, "").await;
    assert_eq!(pending["status"], "pending");
    assert_eq!(pending["ok"], false);
    assert!(pending["output"].is_null());
    let again = format!("{VERIFY}?id=other&source=job&head={head}&base={head}&generation=1");
    assert_eq!(
        call(&api, Method::POST, &again, A2, CHECK).await.status(),
        409
    );
    let claim = json!({"op":"offline_claim","call_id":"test:1","previous_attempt":0,"now":1,
        "image_digest":"a".repeat(64),"base":input});
    assert_eq!(
        rt.send(key, "claim", claim).unwrap()["reply"]["claimed"],
        true
    );
    let result = json!({"op":"tree_result","call_id":"test:1","attempt":1,"base":input,"digest":head,
        "result":{"exit_code":0,"text":"ok"}});
    rt.send(key, "done", result).unwrap();
    let passed = wjson(&api, Method::GET, &report, "").await;
    assert_eq!(passed["ok"], true);
    assert_eq!(passed["output"], json!({"digest":head,"generation":2}));
    assert_eq!(
        rt.inspect("agent/a/job").unwrap().unwrap()["workspace"],
        source["workspace"]
    );
    wjson(
        &api,
        Method::PUT,
        &format!("{WS}/files?id=new&path=hello&base={head}&generation=1"),
        "new",
    )
    .await;
    let stale = wjson(&api, Method::GET, &report, "").await;
    assert_eq!(stale["ok"], false);
    assert_eq!(stale["source_current"], false);
    assert_eq!(stale["result"]["exit_code"], 0);
    let before = rt.inspect(key).unwrap().unwrap();
    // A new event may not bind a previously used run to a different root.
    let command = json!({"op":"verify_workspace","base":passed["output"],"source":"job",
        "head":base,"digest":base,"run_id":"test","command":"test -f hello"});
    assert_eq!(
        rt.send(key, "collision", command).unwrap()["reply"]["accepted"],
        false
    );
    assert_eq!(rt.inspect(key).unwrap().unwrap(), before);
}

#[tokio::test]
async fn verification_preview_requires_a_successful_pinned_build_and_complete_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let (mut app, api, base) = workspace_fixture(dir.path());
    drop(api);
    Arc::get_mut(&mut app).unwrap().verifiers = workspace::Verifiers::parse(
        r#"[{"tenant":"a","agent":"fork"},{"tenant":"a","agent":"screens","profile":"chromium"}]"#,
    )
    .unwrap();
    let api = router(app.clone());
    let rt = &app.runtime;
    let screens = "agent/a/screens";
    let store = || app.workspaces.as_ref().unwrap().open(screens).unwrap();
    let empty = regional_workspace::Tree::empty(store()).finish().unwrap().0;
    rt.send(
        screens,
        "init",
        json!({"op":"import_tree","digest":empty,
        "inline_digest": format!("{:x}",Sha256::digest([]))}),
    )
    .unwrap();
    let preview = "/v1/agent/screens/workspace/verify";
    let config = format!("{preview}-capabilities?source=fork&head={base}");
    assert_eq!(call(&api, Method::GET, &config, A, "").await.status(), 403);
    let capabilities = wjson(&api, Method::GET, &config, "").await;
    assert_eq!(capabilities["preview"], true);
    assert!(capabilities["worker_available"].is_null());
    let build = format!("{VERIFY}?id=build&source=job&head={base}&base={base}&generation=0");
    let body = r#"{"preview":{"directory":"dist","path":"/","build_id":"build"}}"#;
    assert_eq!(
        call(&api, Method::POST, &build, A2, body).await.status(),
        422
    );
    let queued = wjson(&api, Method::POST, &build, CHECK).await;
    let url = format!("{preview}?id=capture&source=fork&head={base}&base={empty}&generation=0");
    assert_eq!(
        call(&api, Method::POST, &url, A2, CHECK).await.status(),
        422
    );
    assert_eq!(
        call(
            &api,
            Method::POST,
            &url,
            A2,
            &body.replace("dist", "../dist")
        )
        .await
        .status(),
        400
    );
    assert_eq!(
        call(&api, Method::POST, &url, A2, &body.replace("dist", "."))
            .await
            .status(),
        409
    );
    let complete = |key: &str, id: &str, input: &Value, digest: &str| {
        let call = format!("{id}:1");
        let claim = json!({"op":"offline_claim","call_id":call,"previous_attempt":0,
            "now":1,"image_digest":"a".repeat(64),"base":input});
        assert_eq!(
            rt.send(key, &format!("claim-{id}"), claim).unwrap()["reply"]["claimed"],
            true
        );
        let result = json!({"op":"tree_result","call_id":call,"attempt":1,"base":input,
            "digest":digest,"result":{"exit_code":0,"text":"ok"}});
        assert_eq!(
            rt.send(key, &format!("done-{id}"), result).unwrap()["reply"]["accepted"],
            true
        );
    };
    let store_build = app
        .workspaces
        .as_ref()
        .unwrap()
        .open("agent/a/fork")
        .unwrap();
    let mut built = regional_workspace::Tree::open(store_build, &base).unwrap();
    built.write_file("dist/index.html", b"hello").unwrap();
    let build_head = built.finish().unwrap().0;
    complete("agent/a/fork", "build", &queued["workspace"], &build_head);
    let url = url.replace(&format!("head={base}"), &format!("head={build_head}"));
    let capture = wjson(&api, Method::POST, &url, body).await;
    assert_eq!(capture["verification"]["evidence"]["source"], "job");
    // Even a zero exit must fail if any requested capture is absent.
    let subtree = capture["workspace"]["digest"].as_str().unwrap();
    let mut isolated = regional_workspace::Tree::open(store(), subtree).unwrap();
    assert_eq!(isolated.read_file("index.html").unwrap(), b"hello");
    assert_eq!(isolated.file_info("hello"), Err("ENOENT"));
    complete(screens, "capture", &capture["workspace"], subtree);
    let missing = wjson(&api, Method::GET, &format!("{preview}?id=capture"), "").await;
    assert_eq!(missing["ok"], false);
    assert!(missing["preview"]["error"].is_string());

    let retry =
        format!("{preview}?id=retry&source=fork&head={build_head}&base={subtree}&generation=2");
    let capture = wjson(&api, Method::POST, &retry, body).await;
    let mut tree = regional_workspace::Tree::open(store(), subtree).unwrap();
    // Simulate the guest with three valid, correctly sized PNGs.
    let mut pages = Vec::new();
    for width in [375u32, 768, 1280] {
        let image = format!(".regional-preview/{width}.png");
        let mut png = Vec::new();
        let encoder = png::Encoder::new(&mut png, width, 800);
        encoder
            .write_header()
            .unwrap()
            .write_image_data(&vec![0; width as usize * 800])
            .unwrap();
        tree.write_file(&image, &png).unwrap();
        pages.push(
            json!({"width":width,"title":"Fixture","overflow":0,"clipped":[],"errors":[],
            "image":image,"sha256":format!("{:x}",Sha256::digest(png))}),
        );
    }
    let summary = json!({"run_id":"retry","head":build_head,"pages":pages});
    tree.write_file(
        ".regional-preview/report.json",
        summary.to_string().as_bytes(),
    )
    .unwrap();
    let output = tree.finish().unwrap().0;
    complete(screens, "retry", &capture["workspace"], &output);
    let report = format!("{preview}?id=retry");
    let passed = wjson(&api, Method::GET, &report, "").await;
    assert_eq!(passed["ok"], true);
    assert_eq!(passed["preview"], summary);
    wjson(
        &api,
        Method::PUT,
        &format!(
            "/v1/agent/screens/workspace/files?id=reuse&path=hello&base={output}&generation=4"
        ),
        "next",
    )
    .await;
    assert_eq!(
        wjson(&api, Method::GET, &report, "").await["output"]["digest"],
        output
    );
    wjson(
        &api,
        Method::PUT,
        &format!("{WS}/files?id=edit&path=hello&base={base}&generation=0"),
        "new",
    )
    .await;
    let stale = wjson(&api, Method::GET, &report, "").await;
    assert_eq!(stale["source_current"], false);
    assert_eq!(stale["ok"], false);
}
mod jobs;
