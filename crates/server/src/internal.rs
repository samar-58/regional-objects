//! Worker ingress shares the owner's runtime and process admission slots.
use super::*;

pub(super) fn routes(app: &Arc<App>) -> Router<Arc<App>> {
    if app.worker_digest.is_none() {
        return Router::new();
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
        .route_layer(middleware::from_fn_with_state(app.clone(), admit_worker))
        .layer(DefaultBodyLimit::max(body_limit))
}

async fn admit_worker(State(app): State<Arc<App>>, req: Request, next: Next) -> Api<Response> {
    let digest = bearer_digest(&app, &req)?;
    if !app
        .worker_digest
        .is_some_and(|expected| bool::from(expected.ct_eq(&digest)))
    {
        return Err(ApiError::unauthorized());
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
        if kind == "agent" && body.command["op"] == "offline_claim" {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| ApiError::internal("invalid owner clock"))?
                .as_secs();
            if body.command["now"]
                .as_u64()
                .is_none_or(|t| now.abs_diff(t) > 4)
                && runtime
                    .receipt(&key, &body.event_id)
                    .map_err(ApiError::from_runtime)?
                    .is_none()
            {
                return Err(ApiError::bad_request(
                    "offline claim time outside owner clock tolerance",
                ));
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

async fn limits(State(app): State<Arc<App>>) -> Json<Value> {
    Json(json!({"max_command_bytes": app.runtime.limits().max_command_bytes}))
}
