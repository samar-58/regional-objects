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

fn setup() -> (tempfile::TempDir, Arc<App>, Router) {
    let d = tempfile::tempdir().unwrap();
    let app = open_app(d.path(), None);
    (d, app.clone(), router(app))
}

fn entries() -> Vec<Entry> {
    [
        ("a", A, false),
        ("b", B, false),
        ("a", O, true),
        ("a", A2, false),
    ]
    .into_iter()
    .map(|(t, k, o)| Entry {
        tenant: t.into(),
        token: k.into(),
        operator: o,
        actor: o.then(|| "support".to_owned()),
    })
    .collect()
}

fn open_app(path: &std::path::Path, policy: Option<&str>) -> Arc<App> {
    let entries = entries();
    let grants = policy.map(|json| grants::parse(json, &entries).unwrap());
    App::new(
        Runtime::open_worker(&path.join("store"), regional_runtime::Config::default()).unwrap(),
        entries,
        Limits::default(),
        grants,
    )
    .unwrap()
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
    app.draining.store(true, Ordering::Release);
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
    for json in [
        "",
        "null",
        "[]",
        r#"[{"tenant":"a","objects":[]}]"#,
        r#"[{"tenant":"a","objects":[]},{"tenant":"c","objects":[]}]"#,
        r#"[{"tenant":"a","objects":[]},{"tenant":"b","objects":[]},{"tenant":"a","objects":[]}]"#,
    ] {
        assert!(grants::parse(json, &entries()).is_err());
    }
    for objects in [
        serde_json::json!([{"kind":"agent","name":"*"}]),
        serde_json::json!([{"kind":"other","name":"job"}]),
        serde_json::json!([{"kind":"agent","name":"job"},{"kind":"agent","name":"job"}]),
    ] {
        let json =
            serde_json::json!([{"tenant":"a","objects":objects},{"tenant":"b","objects":[]}]);
        assert!(grants::parse(&json.to_string(), &entries()).is_err());
    }
    let objects: Vec<_> = (0..1025)
        .map(|i| serde_json::json!({"kind":"agent","name":i.to_string()}))
        .collect();
    let json = serde_json::json!([{"tenant":"a","objects":objects},{"tenant":"b","objects":[]}]);
    assert!(grants::parse(&json.to_string(), &entries()).is_err());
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
