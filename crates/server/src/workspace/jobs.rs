//! An operator provisions a queue as a private scratch tree. Authorize both
//! sides on every request, including retries and historical artifact reads.
use super::*;
use regional_jobs::{Error, Queue, Request as Job};

#[derive(Default)]
pub(crate) struct Queues(HashMap<String, Lane>);

struct Lane {
    queue: Queue,
    // Do not consume the losing caller's event ID if two requests race to
    // install the next fork. The persisted base check is still authoritative.
    admission: Mutex<()>,
}

impl Queues {
    pub(crate) fn parse(raw: &str) -> io::Result<Self> {
        let entries: Vec<Queue> = serde_json::from_str(raw)
            .map_err(|_| io::Error::other("invalid REGIONAL_JOB_QUEUES JSON"))?;
        let mut queues = Self::default();
        for q in entries {
            if !valid(&q.name) || q.name.len() > 60 || !valid(&q.tenant) {
                return Err(io::Error::other("invalid queue name or tenant"));
            }
            q.limits().map_err(io::Error::other)?;
            let dest = format!("agent/{}/job.{}", q.tenant, q.name);
            let lane = Lane {
                queue: q,
                admission: Mutex::new(()),
            };
            if queues.0.insert(dest, lane).is_some() {
                return Err(io::Error::other("queue must have a dedicated scratch tree"));
            }
        }
        Ok(queues)
    }
}

fn policy(e: Error) -> ApiError {
    match e {
        Error::Invalid(msg) => ApiError::bad_request(msg),
        Error::Unsupported(msg) => ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_job",
            msg,
            false,
        ),
    }
}

fn gone() -> ApiError {
    ApiError::new(
        StatusCode::GONE,
        "expired",
        "job result no longer retained",
        false,
    )
}

fn admission(rt: &Runtime, dest: &str, id: &str) -> Api<Option<Value>> {
    let Some(mut receipt) = rt
        .receipt(dest, &format!("job:{id}"))
        .map_err(ApiError::from_runtime)?
    else {
        return Ok(None);
    };
    let reply = receipt["reply"].take();
    if reply["accepted"] != true || reply["job"]["run_id"] != id {
        return Err(conflict());
    }
    Ok(Some(reply))
}

fn submit(
    app: &App,
    access: &Access,
    dest: &str,
    queue: &Queue,
    id: &str,
    request: Job,
) -> Api<Value> {
    let rt = &app.runtime;
    let source = key(app, access, "agent", &request.workspace)?;
    if app.verifiers.contains(&source) {
        return Err(ApiError::forbidden("a verifier is not a source workspace"));
    }
    let fingerprint = request.fingerprint();
    let replay = |reply: Value| {
        if reply["job"]["fingerprint"] != fingerprint {
            Err(conflict())
        } else {
            Ok(reply)
        }
    };
    if let Some(reply) = admission(rt, dest, id)? {
        return replay(reply);
    }
    let pin = queue.admit(&request).map_err(policy)?;
    let src = inspect(rt, &source)?;
    pinned(&src, &request.head)?;
    let state = inspect(rt, dest)?;
    if !state["calls"]
        .as_array()
        .is_some_and(|calls| calls.iter().any(|c| c["job"].is_object()))
        && (state["workspace"]["generation"] != 0
            || state["workspace"]["digest"] != Tree::empty_digest()
            || state["runs"].as_array().is_none_or(|runs| !runs.is_empty())
            || !state["versions"].is_null())
    {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "queue_not_empty",
            "initialize the queue with an empty private workspace",
            false,
        ));
    }
    if state["runs"]
        .as_array()
        .is_some_and(|runs| runs.iter().any(|r| r["status"] == "active"))
    {
        if let Some(reply) = admission(rt, dest, id)? {
            return replay(reply);
        }
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "queue_busy",
            "queue is occupied",
            true,
        ));
    }
    let store = app.workspaces.as_ref().ok_or_else(conflict)?;
    store
        .open(&source)
        .map_err(fs_err)?
        .fork_into(&request.head, dest)
        .map_err(fs_err)?;
    let submitted_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ApiError::internal("invalid owner clock"))?
        .as_secs();
    let command = json!({"op":"submit_job","job":{
        "base":state["workspace"], "source":request.workspace, "head":request.head,
        "profile":request.profile,"command":request.command,"fingerprint":fingerprint,
        "image_digest":pin,"run_id":id,"submitted_at":submitted_at,
        "queue_timeout_seconds":queue.queue_timeout_seconds
    }});
    match rt.send(dest, &format!("job:{id}"), command) {
        Ok(mut receipt) if receipt["reply"]["accepted"] == true => Ok(receipt["reply"].take()),
        Ok(_) => Err(conflict()),
        // Two first submissions may differ in owner time or scratch generation.
        // Only the original client request determines equality.
        Err(regional_runtime::Error::EventConflict { .. }) => {
            replay(admission(rt, dest, id)?.ok_or_else(conflict)?)
        }
        Err(err) => Err(ApiError::from_runtime(err)),
    }
}

fn report(
    app: &App,
    access: &Access,
    dest: &str,
    queue: &Queue,
    reply: &Value,
    cancel: bool,
) -> Api<Value> {
    let job = &reply["job"];
    let id = job["run_id"].as_str().ok_or_else(conflict)?;
    let source = key(
        app,
        access,
        "agent",
        job["source"].as_str().ok_or_else(conflict)?,
    )?;
    let rt = &app.runtime;
    if cancel {
        rt.send(
            dest,
            &format!("job-cancel:{id}"),
            json!({"op":"cancel","run_id":id}),
        )
        .map_err(ApiError::from_runtime)?;
    }
    let state = inspect(rt, dest)?;
    let call = state["calls"]
        .as_array()
        .and_then(|calls| {
            calls
                .iter()
                .find(|c| c["run_id"] == id && c["job"].is_object())
        })
        .ok_or_else(gone)?;
    let attempt = &call["offline"];
    let status = match call["status"].as_str() {
        Some("pending") => "queued",
        Some("started") => "running",
        Some("cancelled") if call["job"]["expired"] == true => "expired",
        Some("cancelled") => "cancelled",
        Some("completed")
            if call["result"]["ok"] == true
                && attempt["base"] == reply["workspace"]
                && attempt["output"].is_object() =>
        {
            "succeeded"
        }
        Some("completed") => "failed",
        _ => return Err(ApiError::internal("invalid job state")),
    };
    let output = &attempt["output"];
    let retained = call["status"] == "completed"
        && attempt["base"] == reply["workspace"]
        && output["digest"]
            .as_str()
            .is_some_and(|d| pinned(&state, d).is_ok());
    let current = inspect(rt, &source)?["workspace"]["digest"] == job["head"];
    Ok(
        json!({"id":id,"queue":queue.name,"workspace":job["source"],"head":job["head"],
        "profile":call["job"]["profile"], "status":status, "source_current":current,
        "output":retained.then_some(output),"result":call["result"],
        "image_digest":attempt["image_digest"],"attempt":attempt["attempt"].as_u64().unwrap_or_default()}),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileQuery {
    path: Option<String>,
}

pub(crate) async fn handle(
    State(app): State<Arc<App>>,
    Extension(access): Extension<Access>,
    Extension(leases): Extension<Leases>,
    Path(path): Path<HashMap<String, String>>,
    Query(query): Query<FileQuery>,
    files: Option<Extension<Files>>,
    req: Request,
) -> Api<Response> {
    if !access.external_tools {
        return Err(ApiError::forbidden("external tool grant required"));
    }
    let scratch = format!("job.{}", path["queue"]);
    if !regional_jobs::is_scratch(&scratch) {
        return Err(ApiError::bad_request("invalid queue name"));
    }
    let dest = granted_key(&app, &access, "agent", &scratch)?;
    let queue = app
        .queues
        .0
        .get(&dest)
        .map(|lane| &lane.queue)
        .ok_or_else(|| ApiError::not_found("unknown job queue"))?;
    let Some(id) = path.get("id").cloned() else {
        let limits = queue.limits().map_err(ApiError::internal)?;
        let mut info = json!(limits);
        info["profile"] = json!(queue.profile);
        info["network"] = json!("none");
        info["writable"] = json!("fork");
        info["queue_timeout_seconds"] = json!(queue.queue_timeout_seconds);
        info["image_digest"] = json!(queue.image_digest);
        info["health"] =
            app.health
                .status_pinned(&dest, &queue.profile, queue.image_digest.as_deref());
        return Ok(([(header::CACHE_CONTROL, "no-store")], Json(info)).into_response());
    };
    if !valid(&id) || files.is_some() != query.path.is_some() {
        return Err(ApiError::bad_request("invalid job ID or file path"));
    }
    let (parts, body) = req.into_parts();
    let request = if parts.method == Method::POST {
        let bytes = to_bytes(body, 32 * 1024).await.map_err(|_| {
            ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "body_limit",
                "job request too large",
                false,
            )
        })?;
        Some(
            serde_json::from_slice::<Job>(&bytes)
                .map_err(|_| ApiError::bad_request("invalid job request"))?,
        )
    } else {
        None
    };
    let mut response = tokio::task::spawn_blocking(move || {
        let _leases = leases;
        let lane = &app.queues.0[&dest];
        let queue = &lane.queue;
        let reply = match request {
            Some(req) => {
                let _guard = lane
                    .admission
                    .lock()
                    .map_err(|_| ApiError::internal("queue unavailable"))?;
                submit(&app, &access, &dest, queue, &id, req)?
            }
            None => admission(&app.runtime, &dest, &id)?
                .ok_or_else(|| ApiError::not_found("unknown job"))?,
        };
        let view = report(
            &app,
            &access,
            &dest,
            queue,
            &reply,
            parts.method == Method::DELETE,
        )?;
        if let Some(file) = query.path {
            let head = view["output"]["digest"].as_str().ok_or_else(|| {
                if matches!(view["status"].as_str(), Some("succeeded" | "failed")) {
                    gone()
                } else {
                    conflict()
                }
            })?;
            let store = app
                .workspaces
                .as_ref()
                .ok_or_else(conflict)?
                .open(&dest)
                .map_err(fs_err)?;
            return read_file(
                Tree::open(store, head).map_err(fs_err)?,
                head,
                &file,
                &parts.headers,
            );
        }
        Ok(result(view))
    })
    .await
    .map_err(|_| ApiError::internal("job handler failed"))??;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    Ok(response)
}
