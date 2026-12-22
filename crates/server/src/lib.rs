mod backend;
mod grants;
mod health;
mod internal;
mod recovery;
mod workspace;
use axum::{
    extract::{DefaultBodyLimit, Extension, Path, Query, Request, State},
    http::{header::AUTHORIZATION, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use regional_runtime::{Registry, Runtime, COMMIT_STAGE_BOUNDS_NS};
use ring::digest::{digest as ring_sha256, SHA256};
use serde::Deserialize;
use serde_json::{json, Value};
#[cfg(test)]
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    env,
    fmt::Write as _,
    future::Future,
    io,
    net::SocketAddr,
    path::{Path as FsPath, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

#[derive(Debug)]
pub(crate) struct ApiError {
    pub(crate) status: StatusCode,
    body: Value,
}

impl ApiError {
    pub(crate) fn new(
        status: StatusCode,
        code: &'static str,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self {
            status,
            body: json!({
                "error": code,
                "message": message.into(),
                "retryable": retryable,
            }),
        }
    }

    pub(crate) fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "bad_request", message, false)
    }

    pub(crate) fn unauthorized() -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or invalid bearer token",
            false,
        )
    }

    pub(crate) fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, "forbidden", message, false)
    }

    pub(crate) fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", message, false)
    }

    pub(crate) fn internal(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            message,
            false,
        )
    }

    pub(crate) fn from_runtime(err: regional_runtime::Error) -> Self {
        use regional_runtime::Error as E;
        let code = err.code();
        let http = status(err.status());
        let retryable = err.retryable();
        match err {
            E::Rejected { message, receipt } => Self {
                status: http,
                body: json!({
                    "error": code,
                    "message": message,
                    "retryable": retryable,
                    "receipt": external_receipt(receipt),
                }),
            },
            E::TooLarge {
                what,
                limit,
                actual,
            } => Self::new(
                http,
                code,
                format!("{what} is {actual} bytes, limit {limit}"),
                retryable,
            ),
            E::InvalidKey(_) => Self::new(http, code, "invalid object key", retryable),
            E::UnknownType(_) => Self::new(http, code, "unsupported object kind", retryable),
            E::InvalidEventId(_) => Self::new(http, code, "invalid event id", retryable),
            E::InvalidCommand(_) => Self::new(http, code, "invalid command", retryable),
            E::EventConflict { .. } => Self::new(
                http,
                code,
                "event id already committed with a different command",
                retryable,
            ),
            E::Overloaded(_) => Self::new(http, code, "service overloaded; retry later", retryable),
            E::Contended { .. } => Self::new(
                http,
                code,
                "object contention; retry with the same event id",
                retryable,
            ),
            E::Unconfirmed { .. } => Self::new(
                http,
                code,
                "publication outcome unconfirmed; resend the same event id to verify",
                retryable,
            ),
            E::Backend { .. } => Self::new(http, code, "authority unavailable", retryable),
            E::Handler(_) => Self::new(http, code, "handler execution failed", retryable),
            E::Corrupt(_) => Self::new(
                http,
                code,
                "published object failed integrity check",
                retryable,
            ),
            E::Local(_) => Self::new(http, code, "local storage failure", retryable),
            _ => Self::new(http, code, "runtime error", retryable),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(self.body)).into_response()
    }
}

pub(crate) type Api<T> = Result<T, ApiError>;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
/// One tenant or operator credential from the ingress configuration.
pub struct Entry {
    tenant: String,
    token: String,
    #[serde(default)]
    operator: bool,
    actor: Option<String>,
    #[serde(default)]
    external_tools: bool,
}

impl Entry {
    /// Create a tenant credential.
    pub fn tenant(tenant: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            tenant: tenant.into(),
            token: token.into(),
            operator: false,
            actor: None,
            external_tools: false,
        }
    }

    /// Create an operator credential scoped to `tenant` and audited as `actor`.
    pub fn operator(
        tenant: impl Into<String>,
        token: impl Into<String>,
        actor: impl Into<String>,
    ) -> Self {
        Self {
            tenant: tenant.into(),
            token: token.into(),
            operator: true,
            actor: Some(actor.into()),
            external_tools: false,
        }
    }

    /// Allow or disallow `run_tools` on public agent ingress for this credential.
    pub fn with_external_tools(mut self, enabled: bool) -> Self {
        self.external_tools = enabled;
        self
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
/// Per-process and per-tenant HTTP admission settings.
pub struct Limits {
    pub global_slots: usize,
    tenant_slots: usize,
    tenant_rps: u32,
    tenant_burst: u32,
    /// Memory for warm object databases, in MiB.
    cached_mib: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            global_slots: 8,
            tenant_slots: 2,
            tenant_rps: 20,
            tenant_burst: 40,
            cached_mib: 128,
        }
    }
}
impl Limits {
    pub fn validate(self) -> io::Result<Self> {
        if !(2..=128).contains(&self.global_slots)
            || !(1..self.global_slots).contains(&self.tenant_slots)
            || !(1..=2000).contains(&self.tenant_rps)
            || !(1..=4000).contains(&self.tenant_burst)
            || !(8..=65_536).contains(&self.cached_mib)
        {
            return Err(io::Error::other("invalid REGIONAL_LIMITS"));
        }
        Ok(self)
    }

    fn runtime(self, registry: Registry) -> regional_runtime::Config {
        regional_runtime::Config {
            registry,
            limits: regional_runtime::Limits {
                max_inflight: self.global_slots + 1,
                max_cached_bytes: self.cached_mib << 20,
                ..Default::default()
            },
        }
    }
}
pub(crate) struct Tenant {
    objects: Option<HashSet<grants::Object>>,
    pub(crate) granted_agents: Option<Vec<String>>,
    pub(crate) name: String,
    slots: Arc<Semaphore>,
    bucket: Mutex<(f64, Instant)>,
}
struct Credential {
    digest: [u8; 32],
    tenant: Arc<Tenant>,
    operator: bool,
    actor: Option<String>,
    external_tools: bool,
}
/// Shared owner runtime and admission state for one HTTP server.
pub struct App {
    workspaces: Option<regional_workspace::ArtifactCache>,
    diffs: workspace::DiffCache,
    verifiers: workspace::Verifiers,
    queues: workspace::jobs::Queues,
    limits: Limits,
    runtime: Runtime,
    credentials: Vec<Credential>,
    worker_digest: Option<[u8; 32]>,
    health: health::Registry,
    slots: Arc<Semaphore>,
    // Waiting for a change never holds a database connection or a request
    // slot that the corresponding publication might need.
    wait_slots: Semaphore,
    ready_generation: tokio::sync::watch::Sender<u64>,
    draining: AtomicBool,
    wake_ok: AtomicBool,
    admitted: AtomicU64,
    limited: AtomicU64,
    failures: AtomicU64,
    ticks: AtomicU64,
    alarms_fired: AtomicU64,
    alarm_failures: AtomicU64,
}

pub(crate) fn valid(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}
fn valid_token(token: &str) -> bool {
    token.len() >= 32 && token.bytes().all(|b| b.is_ascii_graphic())
}

impl App {
    /// Open a SQLite-backed owner runtime with a custom [`Registry`] and build the HTTP server.
    ///
    /// Uses an independent worker cache per call so a restarted instance
    /// restores state from the authority file on disk.
    pub fn with_registry(
        authority: &FsPath,
        registry: Registry,
        entries: Vec<Entry>,
        limits: Limits,
        grants_json: Option<&str>,
        worker_token: Option<&str>,
    ) -> io::Result<Arc<Self>> {
        let limits = limits.validate()?;
        let runtime =
            Runtime::open_worker(authority, limits.runtime(registry)).map_err(io::Error::other)?;
        Self::new(runtime, entries, limits, grants_json, worker_token)
    }

    /// Build the server with optional fixed tenant grants and a distinct worker credential.
    ///
    /// Object kinds accepted on HTTP ingress and in `grants_json` are taken from
    /// `runtime.registry()`.
    pub fn new(
        runtime: Runtime,
        entries: Vec<Entry>,
        limits: Limits,
        grants_json: Option<&str>,
        worker_token: Option<&str>,
    ) -> io::Result<Arc<Self>> {
        let limits = limits.validate()?;
        if runtime.registry().types().next().is_none()
            || runtime.registry().types().any(|kind| !valid(kind))
        {
            return Err(io::Error::other("invalid handler registry"));
        }
        let invalid = || io::Error::other("invalid REGIONAL_CREDENTIALS");
        if entries.is_empty() || entries.len() > 512 {
            return Err(invalid());
        }
        let mut grants = grants_json
            .map(|s| grants::parse(s, &entries, runtime.registry()))
            .transpose()?;
        let worker_digest = worker_token
            .map(|token| {
                if !valid_token(token) {
                    return Err(io::Error::other("invalid REGIONAL_WORKER_TOKEN"));
                }
                Ok(sha256_bytes(token.as_bytes()))
            })
            .transpose()?;
        let mut seen: HashSet<_> = worker_digest.into_iter().collect();
        let mut tenants = std::collections::HashMap::new();
        let mut credentials = Vec::new();
        for e in entries {
            if e.actor.as_deref().is_some_and(|v| !valid(v))
                || e.operator != e.actor.is_some()
                || !valid(&e.tenant)
                || e.token.len() > 256
                || !valid_token(&e.token)
            {
                return Err(invalid());
            }
            let digest: [u8; 32] = sha256_bytes(e.token.as_bytes());
            if !seen.insert(digest) {
                return Err(invalid());
            }
            let tenant = tenants
                .entry(e.tenant.clone())
                .or_insert_with(|| {
                    let objects = grants
                        .as_mut()
                        .map(|g| g.remove(&e.tenant).expect("validated tenant grants"));
                    let granted_agents = objects.as_ref().map(|objs| {
                        let mut names: Vec<String> = objs
                            .iter()
                            .filter(|o| o.kind == "agent" && !regional_jobs::is_scratch(&o.name))
                            .map(|o| o.name.clone())
                            .collect();
                        names.sort();
                        names
                    });
                    Arc::new(Tenant {
                        objects,
                        granted_agents,
                        name: e.tenant,
                        slots: Arc::new(Semaphore::new(limits.tenant_slots)),
                        bucket: Mutex::new((f64::from(limits.tenant_burst), Instant::now())),
                    })
                })
                .clone();
            credentials.push(Credential {
                digest,
                tenant,
                operator: e.operator,
                actor: e.actor,
                external_tools: e.external_tools,
            });
        }
        Ok(Arc::new(Self {
            workspaces: None,
            diffs: workspace::DiffCache::default(),
            verifiers: workspace::Verifiers::default(),
            queues: workspace::jobs::Queues::default(),
            runtime,
            credentials,
            worker_digest,
            health: health::Registry::default(),
            slots: Arc::new(Semaphore::new(limits.global_slots)),
            wait_slots: Semaphore::new(limits.global_slots),
            ready_generation: tokio::sync::watch::channel(0).0,
            limits,
            draining: false.into(),
            wake_ok: false.into(),
            admitted: 0.into(),
            limited: 0.into(),
            failures: 0.into(),
            ticks: 0.into(),
            alarms_fired: 0.into(),
            alarm_failures: 0.into(),
        }))
    }

    fn begin_drain(&self) {
        self.draining.store(true, Ordering::Release);
        // Release waiting requests without prompting a new ready scan.
        self.ready_generation.send_modify(|_| {});
    }

    fn wake_workers(&self) {
        self.ready_generation
            .send_modify(|n| *n = n.wrapping_add(1));
    }

    /// Access the underlying owner runtime.
    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }
}
#[derive(Clone)]
pub(crate) struct Access {
    pub(crate) tenant: Arc<Tenant>,
    pub(crate) operator: bool,
    actor: Option<String>,
    external_tools: bool,
}

pub(crate) fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    ring_sha256(&SHA256, bytes).as_ref().try_into().unwrap()
}

fn bearer_digest(app: &App, req: &Request) -> Api<[u8; 32]> {
    if app.draining.load(Ordering::Acquire) {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "draining",
            "service is draining",
            true,
        ));
    }
    if req.uri().path().contains('%') {
        return Err(ApiError::bad_request(
            "percent-encoded path segments are not allowed",
        ));
    }
    let mut headers = req.headers().get_all(AUTHORIZATION).iter();
    let token = headers
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .filter(|s| s.len() >= 32)
        .ok_or_else(ApiError::unauthorized)?;
    if headers.next().is_some() {
        return Err(ApiError::unauthorized());
    }
    Ok(sha256_bytes(token.as_bytes()))
}

async fn admit(State(app): State<Arc<App>>, mut req: Request, next: Next) -> Api<Response> {
    let digest = bearer_digest(&app, &req)?;
    let mut found = None;
    for c in &app.credentials {
        if bool::from(c.digest.ct_eq(&digest)) {
            found = Some(c);
        }
    }
    let c = found.ok_or_else(ApiError::unauthorized)?;
    if c.operator != req.uri().path().starts_with("/operator/") {
        return Err(ApiError::forbidden(
            "credential role does not permit this route",
        ));
    }
    {
        let mut bucket = c
            .tenant
            .bucket
            .lock()
            .map_err(|_| ApiError::internal("rate limiter unavailable"))?;
        let now = Instant::now();
        bucket.0 = (bucket.0
            + now.duration_since(bucket.1).as_secs_f64() * f64::from(app.limits.tenant_rps))
        .min(f64::from(app.limits.tenant_burst));
        bucket.1 = now;
        if bucket.0 < 1. {
            return Err(limited(&app));
        }
        bucket.0 -= 1.;
    }
    let tenant = c
        .tenant
        .slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| limited(&app))?;
    req.extensions_mut().insert(Access {
        tenant: c.tenant.clone(),
        operator: c.operator,
        actor: c.actor.clone(),
        external_tools: c.external_tools,
    });
    dispatch(app, req, next, Some(tenant)).await
}

fn limited(app: &App) -> ApiError {
    app.limited.fetch_add(1, Ordering::Relaxed);
    ApiError::new(
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limited",
        "tenant or process rate/concurrency limit reached",
        true,
    )
}

async fn dispatch(
    app: Arc<App>,
    mut req: Request,
    next: Next,
    tenant: Option<tokio::sync::OwnedSemaphorePermit>,
) -> Api<Response> {
    let global = app
        .slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| limited(&app))?;
    req.extensions_mut().insert(Arc::new((tenant, global)));
    app.admitted.fetch_add(1, Ordering::Relaxed);
    let timeout = if req.uri().path().ends_with("/workspace/imports") {
        180
    } else {
        30
    };
    // External submissions can enqueue new work. The worker that published
    // an internal turn wakes its scheduler directly on completion.
    let arrival = app.worker_digest.is_some()
        && req.method() == axum::http::Method::POST
        && (req.uri().path().starts_with("/v1/agent/")
            || req.uri().path().starts_with("/v1/jobs/")
            || req.uri().path().starts_with("/operator/v1/agent/"));
    let response = tokio::time::timeout(Duration::from_secs(timeout), next.run(req))
        .await
        .map_err(|_| {
            ApiError::new(
                StatusCode::REQUEST_TIMEOUT,
                "request_timeout",
                "request timed out",
                true,
            )
        })?;
    if arrival && response.status().is_success() {
        app.wake_workers();
    }
    Ok(response)
}
pub(crate) type Leases = Arc<(
    Option<tokio::sync::OwnedSemaphorePermit>,
    tokio::sync::OwnedSemaphorePermit,
)>;
pub(crate) async fn work<F>(app: Arc<App>, leases: Leases, f: F) -> Api<Json<Value>>
where
    F: FnOnce(&Runtime) -> Api<Value> + Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let _leases = leases;
        let result = f(&app.runtime);
        if result.as_ref().is_err_and(|e| e.status.is_server_error()) {
            app.failures.fetch_add(1, Ordering::Relaxed);
        }
        result.map(Json)
    })
    .await
    .map_err(|_| ApiError::internal("worker task failed"))?
}
fn object_key(app: &App, kind: &str, tenant: &str, name: &str) -> Api<String> {
    if !valid(kind)
        || app.runtime.registry().get(kind).is_none()
        || !valid(tenant)
        || !(valid(name) || kind == "agent" && regional_jobs::is_scratch(name))
    {
        return Err(ApiError::bad_request("invalid object kind, tenant or name"));
    }
    Ok(format!("{kind}/{tenant}/{name}"))
}

pub(crate) fn key(app: &App, a: &Access, kind: &str, name: &str) -> Api<String> {
    if kind == "agent" && regional_jobs::is_scratch(name) {
        return Err(ApiError::forbidden("use the jobs API for this queue"));
    }
    granted_key(app, a, kind, name)
}

fn granted_key(app: &App, a: &Access, kind: &str, name: &str) -> Api<String> {
    let key = object_key(app, kind, &a.tenant.name, name)?;
    if a.tenant.objects.as_ref().is_some_and(|objects| {
        !objects.contains(&grants::Object {
            kind: kind.to_owned(),
            name: name.to_owned(),
        })
    }) {
        return Err(ApiError::forbidden("object is not granted to this tenant"));
    }
    Ok(key)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    event_id: String,
    command: Value,
}

impl Envelope {
    fn validate(&self) -> Api<()> {
        if !valid(&self.event_id) || !self.command.is_object() {
            return Err(ApiError::bad_request("invalid event_id or command"));
        }
        Ok(())
    }
}

async fn send(
    State(app): State<Arc<App>>,
    Extension(a): Extension<Access>,
    Extension(l): Extension<Leases>,
    Path((kind, name)): Path<(String, String)>,
    Json(body): Json<Envelope>,
) -> Api<Json<Value>> {
    let key = key(&app, &a, &kind, &name)?;
    body.validate()?;
    let handler = app
        .runtime
        .registry()
        .get(&kind)
        .ok_or_else(|| ApiError::bad_request("invalid object kind, tenant or name"))?;
    if kind == "agent" && body.command["op"] == "run_tools" && !a.external_tools {
        return Err(ApiError::forbidden("credential lacks external tool access"));
    }
    if handler.admit_public(&body.command).is_err()
        || handler.admit_external(&body.command).is_err()
    {
        return Err(ApiError::forbidden(
            "internal command is not allowed on public ingress",
        ));
    }
    work(app, l, move |r| {
        r.send(&key, &format!("public:{}", body.event_id), body.command)
            .map_err(ApiError::from_runtime)
            .map(external_receipt)
    })
    .await
}
fn status(code: u16) -> StatusCode {
    StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
}
fn external_receipt(mut value: Value) -> Value {
    if let Some((_, id)) = value["event_id"].as_str().and_then(|v| v.split_once(':')) {
        value["event_id"] = Value::String(id.to_owned());
    }
    value
}
async fn inspect(
    State(app): State<Arc<App>>,
    Extension(a): Extension<Access>,
    Extension(l): Extension<Leases>,
    Path((kind, name)): Path<(String, String)>,
) -> Api<Json<Value>> {
    let key = key(&app, &a, &kind, &name)?;
    inspect_key(app, l, key).await
}

async fn inspect_key(app: Arc<App>, l: Leases, key: String) -> Api<Json<Value>> {
    work(app, l, move |r| {
        r.inspect(&key)
            .map_err(ApiError::from_runtime)?
            .ok_or_else(|| ApiError::not_found("object not found"))
    })
    .await
}
async fn inspect_run(
    State(app): State<Arc<App>>,
    Extension(a): Extension<Access>,
    Extension(l): Extension<Leases>,
    Path((kind, name, run_id)): Path<(String, String, String)>,
) -> Api<Json<Value>> {
    let key = key(&app, &a, &kind, &name)?;
    if kind != "agent" {
        return Err(ApiError::not_found(
            "run inspection is only available for agents",
        ));
    }
    work(app, l, move |r| {
        r.inspect_agent_run(&key, &run_id)
            .map_err(ApiError::from_runtime)?
            .ok_or_else(|| ApiError::not_found("run not found"))
    })
    .await
}
async fn receipt(
    State(app): State<Arc<App>>,
    Extension(a): Extension<Access>,
    Extension(l): Extension<Leases>,
    Path((kind, name, id)): Path<(String, String, String)>,
) -> Api<Json<Value>> {
    let key = key(&app, &a, &kind, &name)?;
    if !valid(&id) {
        return Err(ApiError::bad_request("invalid receipt event_id"));
    }
    work(app, l, move |r| {
        r.receipt(&key, &format!("public:{id}"))
            .map_err(ApiError::from_runtime)?
            .map(external_receipt)
            .ok_or_else(|| ApiError::not_found("receipt not found"))
    })
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Resolution {
    result: Option<Value>,
    exit_code: Option<u8>,
    event_id: String,
    call_id: String,
    reason: String,
    text: Option<String>,
}
async fn reconcile(
    State(app): State<Arc<App>>,
    Extension(a): Extension<Access>,
    Extension(l): Extension<Leases>,
    Path(name): Path<String>,
    Json(body): Json<Resolution>,
) -> Api<Json<Value>> {
    if !a.operator {
        return Err(ApiError::forbidden("operator credential required"));
    }
    let key = key(&app, &a, "agent", &name)?;
    validate_action(&body.call_id, &body.event_id, &body.reason)?;
    if body.text.as_ref().is_some_and(|text| text.len() > 4096) {
        return Err(ApiError::bad_request("resolution text exceeds 4096 bytes"));
    }
    let actor = a
        .actor
        .ok_or_else(|| ApiError::forbidden("operator actor required"))?;
    let command = match (body.exit_code, body.text, body.result) {
        (None, None, Some(result)) => {
            serde_json::json!({"op":"resolve_github","call_id":body.call_id,"reason":body.reason,"actor":actor,"result":result})
        }
        (Some(code), Some(text), None) => {
            serde_json::json!({"op":"resolve_sandbox","call_id":body.call_id,
            "reason":body.reason,"actor":actor,"text":text,"exit_code":code})
        }
        (None, Some(text), None) => {
            serde_json::json!({"op":"resolve","call_id":body.call_id,"reason":body.reason,
            "actor":actor,"text":text,"tools":[]})
        }
        _ => {
            return Err(ApiError::bad_request(
                "supply a GitHub result or a text resolution",
            ))
        }
    };
    work(app, l, move |r| {
        r.send(&key, &format!("operator:{}", body.event_id), command)
            .map_err(ApiError::from_runtime)
            .map(external_receipt)
    })
    .await
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Cursor {
    after: i64,
    limit: usize,
}
impl Default for Cursor {
    fn default() -> Self {
        Self {
            after: 0,
            limit: 50,
        }
    }
}
async fn events(
    State(app): State<Arc<App>>,
    Extension(a): Extension<Access>,
    Extension(l): Extension<Leases>,
    Path((kind, name)): Path<(String, String)>,
    Query(cursor): Query<Cursor>,
) -> Api<Json<Value>> {
    let key = key(&app, &a, &kind, &name)?;
    if cursor.after < 0 || !(1..=100).contains(&cursor.limit) {
        return Err(ApiError::bad_request("invalid cursor parameters"));
    }
    work(app, l, move |r| {
        let rows = r
            .events(&key, cursor.after, cursor.limit)
            .map_err(ApiError::from_runtime)?
            .ok_or_else(|| ApiError::not_found("object not found"))?;
        let mut events = Vec::with_capacity(rows.len());
        let mut next = cursor.after;
        for row in rows {
            let rev = row["revision"]
                .as_i64()
                .filter(|v| *v > next)
                .ok_or_else(|| ApiError::internal("invalid event revision order"))?;
            next = rev;
            let mut item = serde_json::json!({"revision":rev});
            if let Some(id) = row["event_id"]
                .as_str()
                .and_then(|v| v.strip_prefix("public:"))
            {
                item["event_id"] = Value::from(id);
            }
            events.push(item);
        }
        Ok(serde_json::json!({"events":events,"next_after":next}))
    })
    .await
}

pub(crate) fn valid_call_id(call: &str) -> bool {
    call.rsplit_once(':').is_some_and(|(run, n)| {
        (1..=64).contains(&run.len())
            && run
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            && n.parse::<u64>().is_ok_and(|v| v > 0 && v.to_string() == n)
    })
}

fn validate_action(call: &str, event: &str, reason: &str) -> Api<()> {
    if !valid_call_id(call) || !valid(event) || reason.trim().is_empty() || reason.len() > 1024 {
        return Err(ApiError::bad_request(
            "invalid call_id, event_id, or reason",
        ));
    }
    Ok(())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OperatorAction {
    event_id: String,
    call_id: String,
    reason: String,
}
async fn operator_action(
    Extension(operation): Extension<&'static str>,
    State(app): State<Arc<App>>,
    Extension(a): Extension<Access>,
    Extension(l): Extension<Leases>,
    Path(name): Path<String>,
    Json(body): Json<OperatorAction>,
) -> Api<Json<Value>> {
    if !a.operator {
        return Err(ApiError::forbidden("operator credential required"));
    }
    let key = key(&app, &a, "agent", &name)?;
    let actor = a
        .actor
        .ok_or_else(|| ApiError::forbidden("operator actor required"))?;
    validate_action(&body.call_id, &body.event_id, &body.reason)?;
    let command = serde_json::json!({"op":operation,"actor":actor,"reason":body.reason,"call_id":body.call_id});
    work(app, l, move |r| {
        r.send(&key, &format!("operator:{}", body.event_id), command)
            .map_err(ApiError::from_runtime)
            .map(external_receipt)
    })
    .await
}

/// Build the HTTP routes for this owner.
pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/v1/jobs/{queue}", get(workspace::jobs::handle))
        .route(
            "/v1/jobs/{queue}/{id}",
            get(workspace::jobs::handle)
                .post(workspace::jobs::handle)
                .delete(workspace::jobs::handle),
        )
        .route(
            "/v1/jobs/{queue}/{id}/files",
            get(workspace::jobs::handle).layer(Extension(workspace::Files)),
        )
        .route("/v1/workspaces/{name}", get(workspace::handle))
        .route(
            "/v1/workspaces/{name}/files",
            get(workspace::handle)
                .put(workspace::handle)
                .layer(Extension(workspace::Files)),
        )
        .route("/v1/agent/{name}/workspace", get(workspace::handle))
        .route(
            "/v1/agent/{name}/workspace/{*op}",
            axum::routing::any(workspace::handle),
        )
        .route("/v1/{kind}/{name}", get(inspect))
        .route("/v1/{kind}/{name}/events", post(send).get(events))
        .route("/v1/{kind}/{name}/receipts/{id}", get(receipt))
        .route("/v1/{kind}/{name}/runs/{run_id}", get(inspect_run))
        .route(
            "/operator/v1/interrupted-calls",
            get(recovery::list_interrupted_calls),
        )
        .route(
            "/operator/v1/agent/{name}/evidence",
            get(recovery::agent_evidence),
        )
        .route("/operator/v1/agent/{name}/resolve", post(reconcile))
        .route(
            "/operator/v1/agent/{name}/mark-unknown",
            post(operator_action).layer(Extension("operator_mark_unknown")),
        )
        .route(
            "/operator/v1/agent/{name}/confirm-cleanup",
            post(operator_action).layer(Extension("operator_confirm_cleanup")),
        )
        .route("/operator/metrics", get(metrics))
        .route_layer(middleware::from_fn_with_state(app.clone(), admit))
        .layer(DefaultBodyLimit::max(32 * 1024))
        .merge(internal::routes(&app))
        .route("/health", get(|| async { StatusCode::OK }))
        .route(
            "/ready",
            get(|State(app): State<Arc<App>>| async move {
                if app.draining.load(Ordering::Acquire) || !app.wake_ok.load(Ordering::Acquire) {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::OK
                }
            }),
        )
        .with_state(app)
}
async fn metrics(State(a): State<Arc<App>>) -> impl IntoResponse {
    let load = |v: &AtomicU64| v.load(Ordering::Relaxed);
    let mut body = format!("regional_admitted_total {}\nregional_limited_total {}\nregional_runtime_errors_total {}\nregional_wake_success_total {}\nregional_alarms_fired_total {}\nregional_alarm_failures_total {}\n",
        load(&a.admitted),load(&a.limited),load(&a.failures),load(&a.ticks),load(&a.alarms_fired),load(&a.alarm_failures));
    let commit = a.runtime.commit_metrics();
    body.push_str("# TYPE regional_commit_stage_nanoseconds histogram\n");
    for stage in commit.stages {
        for (bound, count) in COMMIT_STAGE_BOUNDS_NS
            .into_iter()
            .zip(stage.cumulative_buckets)
        {
            writeln!(
                body,
                "regional_commit_stage_nanoseconds_bucket{{stage=\"{}\",le=\"{bound}\"}} {count}",
                stage.stage,
            )
            .unwrap();
        }
        writeln!(
            body,
            "regional_commit_stage_nanoseconds_bucket{{stage=\"{0}\",le=\"+Inf\"}} {1}\nregional_commit_stage_nanoseconds_count{{stage=\"{0}\"}} {1}\nregional_commit_stage_nanoseconds_sum{{stage=\"{0}\"}} {2}",
            stage.stage, stage.count, stage.nanoseconds_total,
        )
        .unwrap();
    }
    writeln!(
        body,
        "regional_commit_restored_bytes_total {}\nregional_commit_snapshot_read_bytes_total {}\nregional_commit_publish_attempt_bytes_total {}",
        commit.restored_bytes_total, commit.snapshot_read_bytes_total, commit.publish_attempt_bytes_total,
    )
    .unwrap();
    writeln!(
        body,
        "# TYPE regional_cached_object_bytes gauge\nregional_cached_object_bytes {}",
        a.runtime.cached_bytes(),
    )
    .unwrap();
    body
}

async fn wake(app: Arc<App>, mut stop: tokio::sync::watch::Receiver<bool>) {
    let mut period = tokio::time::interval(Duration::from_secs(1));
    period.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! { biased;
            _ = stop.changed() => break,
            _ = period.tick() => {}
        }
        let worker = app.clone();
        let ok = tokio::task::spawn_blocking(move || {
            let Ok(time) = SystemTime::now().duration_since(UNIX_EPOCH) else {
                return false;
            };
            let Ok(report) = worker.runtime.tick_report(time.as_secs() as i64) else {
                return false;
            };
            if report.fired != 0 {
                worker.wake_workers();
            }
            worker
                .alarms_fired
                .fetch_add(report.fired as u64, Ordering::Relaxed);
            worker
                .alarm_failures
                .fetch_add(report.failures.len() as u64, Ordering::Relaxed);
            true
        })
        .await
        .unwrap_or(false);
        app.wake_ok.store(ok, Ordering::Release);
        if ok {
            app.ticks.fetch_add(1, Ordering::Relaxed);
        } else {
            app.failures.fetch_add(1, Ordering::Relaxed);
        }
    }
}
async fn signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! { _=term.recv()=>{}, _=tokio::signal::ctrl_c()=>{} }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c()
        .await
        .expect("install shutdown handler");
}
/// Serve requests and drive scheduled alarms until `shutdown` resolves.
pub async fn serve_until(
    listener: tokio::net::TcpListener,
    app: Arc<App>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error>> {
    let (stop, rx) = tokio::sync::watch::channel(false);
    let timer = tokio::spawn(wake(app.clone(), rx));
    let draining = app.clone();
    let stopping = stop.clone();
    let result = axum::serve(listener, router(app))
        .with_graceful_shutdown(async move {
            shutdown.await;
            draining.begin_drain();
            stopping.send_replace(true);
        })
        .await;
    stop.send_replace(true);
    timer.await?;
    result?;
    Ok(())
}

/// Serve requests and drive scheduled alarms until a shutdown signal arrives.
pub async fn serve(
    listener: tokio::net::TcpListener,
    app: Arc<App>,
) -> Result<(), Box<dyn std::error::Error>> {
    serve_until(listener, app, signal()).await
}

fn optional_setting(name: &str) -> io::Result<Option<String>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(io::Error::other(format!("invalid {name}"))),
    }
}

fn open_env_runtime(registry: Registry, limits: Limits) -> io::Result<Runtime> {
    let db = PathBuf::from(env::var_os("REGIONAL_DB").unwrap_or_else(|| "authority.sqlite".into()));
    backend::open(&db, limits.runtime(registry))
}

async fn run_env(registry: Registry, limits: Limits) -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = env::var("REGIONAL_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8080".into())
        .parse()?;
    let entries: Vec<Entry> = serde_json::from_str(&env::var("REGIONAL_CREDENTIALS")?)
        .map_err(|_| io::Error::other("invalid REGIONAL_CREDENTIALS JSON"))?;
    let grants = optional_setting("REGIONAL_OBJECT_GRANTS")?;
    let worker_token = optional_setting("REGIONAL_WORKER_TOKEN")?;
    let runtime = tokio::task::spawn_blocking(move || open_env_runtime(registry, limits)).await??;
    let mut app = App::new(
        runtime,
        entries,
        limits,
        grants.as_deref(),
        worker_token.as_deref(),
    )?;
    if let Some(token) = optional_setting("REGIONAL_HEARTBEAT_TOKEN")? {
        Arc::get_mut(&mut app)
            .unwrap()
            .set_heartbeat_token(&token)?;
    }
    let path = env::var_os("REGIONAL_WORKSPACE_DB").map(PathBuf::from);
    if path
        .as_ref()
        .is_some_and(|p| !p.is_absolute() || !p.is_file())
    {
        return Err("expected absolute existing REGIONAL_WORKSPACE_DB".into());
    }
    let workspaces =
        tokio::task::spawn_blocking(move || regional_workspace::ArtifactCache::configured(path))
            .await??;
    if let Some(json) = optional_setting("REGIONAL_VERIFIERS")? {
        if workspaces.is_none() {
            return Err("REGIONAL_VERIFIERS requires workspace storage".into());
        }
        Arc::get_mut(&mut app).unwrap().verifiers = workspace::Verifiers::parse(&json)?;
    }
    if let Some(json) = optional_setting("REGIONAL_JOB_QUEUES")? {
        if workspaces.is_none() {
            return Err("REGIONAL_JOB_QUEUES requires workspace storage".into());
        }
        let queues = workspace::jobs::Queues::parse(&json)?;
        Arc::get_mut(&mut app).unwrap().queues = queues;
    }
    Arc::get_mut(&mut app).unwrap().workspaces = workspaces;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    serve(listener, app).await
}

/// Start the environment-configured HTTP daemon serving every handler in `registry`.
///
/// Configures the Tokio blocking pool from `REGIONAL_LIMITS`, opens the selected
/// storage backend (`REGIONAL_BACKEND`, `REGIONAL_DB`, etc.), validates
/// `REGIONAL_CREDENTIALS` and optional `REGIONAL_OBJECT_GRANTS` against
/// `registry`, and serves until SIGTERM or Ctrl-C.
pub fn run_from_env(registry: Registry) -> Result<(), Box<dyn std::error::Error>> {
    let limits = serde_json::from_str::<Limits>(
        &env::var("REGIONAL_LIMITS").unwrap_or_else(|_| "{}".into()),
    )?
    .validate()?;
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .max_blocking_threads(limits.global_slots + 4)
        .build()?
        .block_on(run_env(registry, limits))
}

#[cfg(test)]
mod tests;
