//! Worker ingress shares the owner's runtime and process admission slots.
use super::*;

const WAIT: &str = "/internal/v1/ready-changes";

pub(super) fn routes(app: &Arc<App>) -> Router<Arc<App>> {
    let mut health = Router::new();
    if app.worker_digest.is_some() || app.health.digest.is_some() {
        health = health
            .route("/internal/v1/heartbeat", post(health::receive))
            .route_layer(middleware::from_fn_with_state(app.clone(), admit_worker))
            .layer(DefaultBodyLimit::max(256 * 1024));
    }
    if app.worker_digest.is_none() {
        return health;
    }
    // The worker serializes compact JSON. Allow room for the envelope and ID
    // around a command at the runtime's atomic command limit.
    let body_limit = app.runtime.limits().max_command_bytes.saturating_add(1024);
    Router::new()
        .route(
            "/internal/v1/objects/{kind}/{tenant}/{name}/send",
            post(send),
        )
        .route("/internal/v1/objects/{kind}/{tenant}/{name}", get(inspect))
        .route("/internal/v1/ready-agents", get(ready_agents))
        .route("/internal/v1/limits", get(limits))
        .route(WAIT, get(ready_changes))
        .route_layer(middleware::from_fn_with_state(app.clone(), admit_worker))
        .layer(DefaultBodyLimit::max(body_limit))
        .merge(health)
}

async fn admit_worker(State(app): State<Arc<App>>, req: Request, next: Next) -> Api<Response> {
    let digest = bearer_digest(&app, &req)?;
    // A local reporter must never acquire the owner's object RPC permissions.
    let matches = |expected: [u8; 32]| bool::from(expected.ct_eq(&digest));
    let reporter =
        req.uri().path() == "/internal/v1/heartbeat" && app.health.digest.is_some_and(matches);
    if !reporter && !app.worker_digest.is_some_and(matches) {
        return Err(ApiError::unauthorized());
    }
    if req.uri().path() == WAIT {
        let _permit = app.wait_slots.try_acquire().map_err(|_| limited(&app))?;
        return Ok(next.run(req).await);
    }
    dispatch(app, req, next, None).await
}

async fn send(
    State(app): State<Arc<App>>,
    Extension(leases): Extension<Leases>,
    Path((kind, tenant, name)): Path<(String, String, String)>,
    Json(body): Json<Envelope>,
) -> Api<Json<Value>> {
    let key = object_key(&app, &kind, &tenant, &name)?;
    body.validate()?;
    if kind == "agent"
        && matches!(
            body.command["op"].as_str(),
            Some("operator_confirm_cleanup" | "sandbox_cleaned" | "sandbox_plan")
        )
    {
        return Err(ApiError::forbidden(
            "legacy execution is retired. Only operators may confirm cleanup",
        ));
    }
    work(app, leases, move |runtime| {
        // An older worker may still have a delayed, unconditional cancellation
        // or a null-image denial in flight. Only replay an existing receipt.
        if kind == "agent"
            && (body.command["op"] == "cancel"
                || (body.command["op"] == "offline_claim"
                    && body.command["image_digest"].is_null()))
            && runtime
                .receipt(&key, &body.event_id)
                .map_err(ApiError::from_runtime)?
                .is_none()
        {
            return Err(ApiError::forbidden("worker denial requires cancel_pending"));
        }
        // Allow receipt lookup after arbitrary delay, but don't arm a new
        // 35-second lease from a remote clock outside the launch margin.
        if kind == "agent" && body.command["op"] == "offline_renew" {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| ApiError::internal("invalid owner clock"))?
                .as_secs();
            let sent = body.command["now"].as_u64();
            if sent.is_none_or(|t| now.abs_diff(t) > 4) {
                return Err(ApiError::bad_request(
                    "offline renewal time outside owner clock tolerance",
                ));
            }
        }
        if kind == "agent" && body.command["op"] == "offline_claim" {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| ApiError::internal("invalid owner clock"))?
                .as_secs();
            let claimed_at = body.command["now"].as_u64();
            let outside_margin = claimed_at.is_none_or(|t| now.abs_diff(t) > 4);
            let check_deadline = regional_jobs::is_scratch(&name) && claimed_at != Some(now);
            if (outside_margin || check_deadline)
                && runtime
                    .receipt(&key, &body.event_id)
                    .map_err(ApiError::from_runtime)?
                    .is_none()
            {
                if outside_margin {
                    return Err(ApiError::bad_request(
                        "offline claim time outside owner clock tolerance",
                    ));
                }
                // A skew inside the lease margin can still straddle a short
                // queue deadline. Leave expiry to the owner in that case.
                // Rewriting "now" would change the digest of an exact retry.
                let view = runtime.inspect(&key).map_err(ApiError::from_runtime)?;
                let deadline = view
                    .as_ref()
                    .and_then(|s| s["calls"].as_array())
                    .and_then(|calls| {
                        calls
                            .iter()
                            .find(|c| c["call_id"] == body.command["call_id"])
                    })
                    .and_then(|c| c["job"]["due"].as_u64());
                if deadline.is_some_and(|due| (now >= due) != (claimed_at.unwrap() >= due)) {
                    return Err(ApiError::new(
                        StatusCode::CONFLICT,
                        "deadline_skew",
                        "worker clock crosses the owner queue deadline",
                        true,
                    ));
                }
            }
        }
        let (fresh, receipt) = runtime
            .send_fresh(&key, &body.event_id, body.command)
            .map_err(ApiError::from_runtime)?;
        Ok(json!({"fresh":fresh, "receipt":receipt}))
    })
    .await
}

async fn inspect(
    State(app): State<Arc<App>>,
    Extension(leases): Extension<Leases>,
    Path((kind, tenant, name)): Path<(String, String, String)>,
) -> Api<Json<Value>> {
    let key = object_key(&app, &kind, &tenant, &name)?;
    inspect_key(app, leases, key).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadyQuery {
    now: i64,
}

async fn ready_agents(
    State(app): State<Arc<App>>,
    Extension(leases): Extension<Leases>,
    Query(query): Query<ReadyQuery>,
) -> Api<Json<Value>> {
    work(app, leases, move |runtime| {
        runtime
            .ready_agents(query.now)
            .map(Value::from)
            .map_err(ApiError::from_runtime)
    })
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct After {
    after: u64,
}

// Generation is an advisory cursor scoped to this owner process. A worker
// seeing a different number (even a lower one after restart) rescans.
async fn ready_changes(
    State(app): State<Arc<App>>,
    Query(query): Query<After>,
) -> impl IntoResponse {
    let mut generation = app.ready_generation.subscribe();
    if *generation.borrow_and_update() == query.after && !app.draining.load(Ordering::Acquire) {
        let _ = tokio::time::timeout(Duration::from_secs(2), generation.changed()).await;
    }
    let current = *generation.borrow();
    (
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(current),
    )
}

async fn limits(State(app): State<Arc<App>>) -> Json<Value> {
    Json(json!({
        "max_command_bytes": app.runtime.limits().max_command_bytes,
        "heartbeat": true,
        "ready_generation": *app.ready_generation.borrow(),
    }))
}
