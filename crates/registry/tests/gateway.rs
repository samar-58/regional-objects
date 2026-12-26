//! The gateway against a fake registry that records everything it is asked.
#![cfg(unix)]
use axum::{
    extract::{Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Router,
};
use regional_registry::{Config, Registry};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

#[derive(Default)]
struct Upstream {
    asked: Mutex<Vec<String>>,
    down: AtomicBool,
    base: Mutex<String>,
}

async fn upstream(State(state): State<Arc<Upstream>>, request: Request) -> Response {
    let headers = request.headers();
    state.asked.lock().unwrap().push(format!(
        "{} {} auth={} cookie={}",
        request.method(),
        request.uri(),
        headers.contains_key("authorization"),
        headers.contains_key("cookie")
    ));
    if state.down.load(Ordering::Relaxed) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match request.uri().path() {
        "/pkg" => {
            let base = state.base.lock().unwrap().clone();
            format!(r#"{{"dist":{{"tarball":"{base}pkg/-/pkg-1.0.0.tgz"}}}}"#).into_response()
        }
        "/pkg/-/pkg-1.0.0.tgz" => {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            "archive".into_response()
        }
        "/moved" => (StatusCode::FOUND, [("location", "http://169.254.169.254/")]).into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn start(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    base
}

#[tokio::test]
async fn sandboxes_can_only_download_and_share_what_was_fetched() {
    let state = Arc::new(Upstream::default());
    let base = start(Router::new().fallback(upstream).with_state(state.clone())).await;
    *state.base.lock().unwrap() = base.clone();
    let temp = tempfile::tempdir().unwrap();
    let registry = Registry::new(Config {
        upstream: base,
        cache: temp.path().join("cache"),
        cache_bytes: 1 << 20,
    })
    .unwrap();
    let gateway = start(registry.router()).await;
    let client = reqwest::Client::new();
    let get = |path: &str| {
        let request = client
            .get(format!("{gateway}{path}"))
            .header("authorization", "Bearer secret")
            .header("cookie", "a=b");
        async move {
            let response = request.send().await.unwrap();
            (response.status().as_u16(), response.text().await.unwrap())
        }
    };

    // Links lead back into the sandbox's own listener.
    let (status, body) = get("pkg?leak=secret").await;
    assert_eq!(status, 200);
    assert!(
        body.contains("http://127.0.0.1:4873/pkg/-/pkg-1.0.0.tgz"),
        "{body}"
    );
    let mut together = tokio::task::JoinSet::new();
    for _ in 0..20 {
        let download = get("pkg/-/pkg-1.0.0.tgz");
        together.spawn(download);
    }
    assert!(together
        .join_all()
        .await
        .iter()
        .all(|result| *result == (200, "archive".into())));
    let mut together = tokio::task::JoinSet::new();
    for _ in 0..20 {
        let request = client.get(format!("{gateway}moved"));
        together.spawn(async move { request.send().await.unwrap().status().as_u16() });
    }
    assert!(together
        .join_all()
        .await
        .iter()
        .all(|status| *status == 502));

    for method in ["PUT", "POST", "DELETE", "PATCH"] {
        let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
        let sent = client.request(method, format!("{gateway}pkg")).body("x");
        assert_eq!(sent.send().await.unwrap().status(), 403);
    }
    assert_eq!(get("-/npm/v1/security/audits").await.0, 404);
    assert_eq!(get("missing").await.0, 404);

    let asked = state.asked.lock().unwrap().clone();
    let count = |line: &str| asked.iter().filter(|l| *l == line).count();
    assert_eq!(count("GET /pkg auth=false cookie=false"), 1, "{asked:?}");
    assert_eq!(count("GET /pkg/-/pkg-1.0.0.tgz auth=false cookie=false"), 1);
    assert!(asked
        .iter()
        .all(|l| l.starts_with("GET /") && l.ends_with("auth=false cookie=false")));
    assert!(!asked
        .iter()
        .any(|l| l.contains("secret") || l.contains("audits")));

    // What is already cached keeps working while the registry is down.
    state.down.store(true, Ordering::Relaxed);
    assert_eq!(get("pkg/-/pkg-1.0.0.tgz").await.0, 200);
    assert_eq!(get("pkg").await.0, 200);
    assert_eq!(get("other").await.0, 502);
}
