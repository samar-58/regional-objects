//! Axum HTTP server exposing a [`SqliteReplica`] over the binary wire protocol.

use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, Request, State},
    http::{
        header::{AUTHORIZATION, CONTENT_TYPE},
        HeaderValue, StatusCode,
    },
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::post,
    Router,
};
use regional_log::{Replica, ReplicaError};
use ring::digest::{digest as sha256, SHA256};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;

use crate::sqlite::SqliteReplica;
use crate::wire;

/// Maximum accepted HTTP request body size (32 MiB; accommodates a 16 MiB base
/// image plus framing metadata).
pub const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
/// Maximum accepted HTTP request body size for `/v1/hints` (4 MiB).
pub const MAX_HINTS_BODY_BYTES: usize = 4 * 1024 * 1024;

const OCTET_STREAM: HeaderValue = HeaderValue::from_static("application/octet-stream");

struct ServerState {
    replica: Arc<SqliteReplica>,
    token_digest: [u8; 32],
    draining: Arc<AtomicBool>,
}

/// Build the replica HTTP router with bearer-token authentication and a 32 MiB
/// body limit. Returns an error if `token` is empty.
pub fn router(replica: Arc<SqliteReplica>, token: &str) -> Result<Router, String> {
    let draining = Arc::new(AtomicBool::new(false));
    router_with_drain(replica, token, draining)
}

fn router_with_drain(
    replica: Arc<SqliteReplica>,
    token: &str,
    draining: Arc<AtomicBool>,
) -> Result<Router, String> {
    if token.is_empty() {
        return Err("REPLICA_TOKEN must not be empty".into());
    }
    let token_digest: [u8; 32] = sha256(&SHA256, token.as_bytes())
        .as_ref()
        .try_into()
        .unwrap();
    let state = Arc::new(ServerState {
        replica,
        token_digest,
        draining,
    });
    Ok(Router::new()
        .route("/v1/seal", post(handle_seal))
        .route("/v1/append", post(handle_append))
        .route("/v1/install", post(handle_install))
        .route("/v1/base", post(handle_base))
        .route("/v1/read", post(handle_read))
        .route("/v1/due", post(handle_due))
        .route(
            "/v1/hints",
            post(handle_hints).layer(DefaultBodyLimit::max(MAX_HINTS_BODY_BYTES)),
        )
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_and_admit,
        ))
        .with_state(state))
}

/// Serve the replica HTTP API on `listener` until `shutdown` resolves, then
/// drain in-flight requests cleanly.
pub async fn serve<F>(
    listener: TcpListener,
    replica: Arc<SqliteReplica>,
    token: &str,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let draining = Arc::new(AtomicBool::new(false));
    let app = router_with_drain(replica, token, draining.clone()).map_err(io::Error::other)?;
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown.await;
            draining.store(true, Ordering::Release);
        })
        .await
}

/// Wait for `SIGTERM` (on Unix) or `SIGINT` (Ctrl-C).
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .expect("install shutdown handler");
    }
}

async fn auth_and_admit(
    State(state): State<Arc<ServerState>>,
    req: Request,
    next: Next,
) -> Response {
    if state.draining.load(Ordering::Acquire) {
        return (StatusCode::SERVICE_UNAVAILABLE, "replica is shutting down").into_response();
    }
    let mut headers = req.headers().get_all(AUTHORIZATION).iter();
    let Some(token) = headers
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
    else {
        return (StatusCode::UNAUTHORIZED, "missing or invalid bearer token").into_response();
    };
    if headers.next().is_some() {
        return (StatusCode::UNAUTHORIZED, "duplicate authorization header").into_response();
    }
    let provided: [u8; 32] = sha256(&SHA256, token.as_bytes())
        .as_ref()
        .try_into()
        .unwrap();
    if !bool::from(state.token_digest.ct_eq(&provided)) {
        return (StatusCode::UNAUTHORIZED, "missing or invalid bearer token").into_response();
    }
    next.run(req).await
}

fn ok_binary(body: Vec<u8>) -> Response {
    ([(CONTENT_TYPE, OCTET_STREAM)], body).into_response()
}

fn err_response(err: ReplicaError) -> Response {
    match err {
        ReplicaError::Invalid(msg) => (StatusCode::BAD_REQUEST, msg).into_response(),
        ReplicaError::Unavailable(msg) => (StatusCode::SERVICE_UNAVAILABLE, msg).into_response(),
    }
}

async fn handle_seal(State(state): State<Arc<ServerState>>, body: Bytes) -> Response {
    let (key, epoch) = match wire::decode_seal_req(&body) {
        Ok(req) => req,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    match state.replica.seal_async(key, epoch).await {
        Ok(reply) => ok_binary(wire::encode_seal_reply(&reply)),
        Err(e) => err_response(e),
    }
}

async fn handle_append(State(state): State<Arc<ServerState>>, body: Bytes) -> Response {
    let (key, req) = match wire::decode_append_req(&body) {
        Ok(parsed) => parsed,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    match state.replica.append_async(key, req).await {
        Ok(reply) => ok_binary(wire::encode_append_reply(&reply)),
        Err(e) => err_response(e),
    }
}

async fn handle_install(State(state): State<Arc<ServerState>>, body: Bytes) -> Response {
    let (key, req) = match wire::decode_install_req(&body) {
        Ok(parsed) => parsed,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    match state.replica.install_async(key, req).await {
        Ok(reply) => ok_binary(wire::encode_install_reply(&reply)),
        Err(e) => err_response(e),
    }
}

async fn handle_base(State(state): State<Arc<ServerState>>, body: Bytes) -> Response {
    let key = match wire::decode_base_req(&body) {
        Ok(parsed) => parsed,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let replica = Arc::clone(&state.replica);
    let result = tokio::task::spawn_blocking(move || replica.base(&key)).await;
    match result {
        Ok(Ok(base)) => match wire::encode_base_reply(base.as_ref()) {
            Ok(encoded) => ok_binary(encoded),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        },
        Ok(Err(e)) => err_response(e),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("base task failed: {e}"),
        )
            .into_response(),
    }
}

async fn handle_read(State(state): State<Arc<ServerState>>, body: Bytes) -> Response {
    let (key, from, max) = match wire::decode_read_req(&body) {
        Ok(parsed) => parsed,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let replica = Arc::clone(&state.replica);
    let result = tokio::task::spawn_blocking(move || replica.read(&key, from, max)).await;
    match result {
        Ok(Ok(entries)) => match wire::encode_read_reply(&entries) {
            Ok(encoded) => ok_binary(encoded),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        },
        Ok(Err(e)) => err_response(e),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("read task failed: {e}"),
        )
            .into_response(),
    }
}

async fn handle_due(State(state): State<Arc<ServerState>>, body: Bytes) -> Response {
    let (now, limit) = match wire::decode_due_req(&body) {
        Ok(parsed) => parsed,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let replica = Arc::clone(&state.replica);
    let result = tokio::task::spawn_blocking(move || replica.due(now, limit)).await;
    match result {
        Ok(Ok(items)) => match wire::encode_due_reply(&items) {
            Ok(encoded) => ok_binary(encoded),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        },
        Ok(Err(e)) => err_response(e),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("due task failed: {e}"),
        )
            .into_response(),
    }
}

async fn handle_hints(State(state): State<Arc<ServerState>>, body: Bytes) -> Response {
    if body.len() > MAX_HINTS_BODY_BYTES {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            "hints request body too large",
        )
            .into_response();
    }
    let keys = match wire::decode_hints_req(&body) {
        Ok(parsed) => parsed,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let replica = Arc::clone(&state.replica);
    let result = tokio::task::spawn_blocking(move || replica.hints(&keys)).await;
    match result {
        Ok(Ok(hints)) => match wire::encode_hints_reply(&hints) {
            Ok(encoded) => ok_binary(encoded),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        },
        Ok(Err(e)) => err_response(e),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("hints task failed: {e}"),
        )
            .into_response(),
    }
}
