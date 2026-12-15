//! Bulk workspace I/O stays outside the durable command ledger. Only a
//! verified digest and its expected base cross the owner transaction boundary.
pub(crate) mod jobs;
mod verify;

#[derive(Clone, Copy)]
pub(super) struct Files;
use super::*;
use axum::{
    body::{to_bytes, Body, Bytes},
    http::{header, HeaderMap, Method},
};
use futures_util::StreamExt;
use regional_workspace::{archive, Change, Tree, Upload, CHUNK, MAX_FILE};
use std::collections::HashMap;
pub(crate) use verify::Verifiers;

// Avoid re-walking the same tree for every page. Entries carry no authority.
// The caller must recheck both pins and the exact object grant on every read.
#[derive(Default)]
pub(super) struct DiffCache(Mutex<Option<CachedDiff>>);
struct CachedDiff {
    key: String,
    base: String,
    head: String,
    changes: Arc<Vec<Change>>,
}
impl DiffCache {
    fn get(
        &self,
        key: &str,
        base: &str,
        head: &str,
        load: impl FnOnce() -> Api<Vec<Change>>,
    ) -> Api<Arc<Vec<Change>>> {
        if let Some(cached) = self.0.lock().unwrap().as_ref() {
            if cached.key == key && cached.base == base && cached.head == head {
                return Ok(cached.changes.clone());
            }
        }
        let changes = Arc::new(load()?);
        let bytes = changes.capacity() * std::mem::size_of::<Change>()
            + changes
                .iter()
                .map(|c| c.path.capacity() + c.target.as_ref().map_or(0, String::capacity))
                .sum::<usize>();
        if bytes <= 16 << 20 {
            *self.0.lock().unwrap() = Some(CachedDiff {
                key: key.into(),
                base: base.into(),
                head: head.into(),
                changes: changes.clone(),
            });
        }
        Ok(changes)
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Params {
    id: String,
    path: String,
    base: String,
    head: String,
    generation: Option<u64>,
    offset: usize,
    limit: Option<usize>,
    name: String,
    source: String,
    repository: String,
    branch: String,
    commit: String,
    sha256: String,
    size: Option<usize>,
}

fn conflict() -> ApiError {
    ApiError::new(
        StatusCode::CONFLICT,
        "conflict",
        "stale workspace, active agent or conflicting request",
        false,
    )
}
fn fs_err(e: &'static str) -> ApiError {
    match e {
        "ENOENT" => ApiError::not_found("missing file or upload"),
        "EIO" => ApiError::internal("missing or corrupt workspace artifact"),
        "ECONFLICT" => conflict(),
        "ERANGE" => ApiError::new(StatusCode::RANGE_NOT_SATISFIABLE, "invalid_range", e, false),
        _ => ApiError::bad_request(e),
    }
}
fn inspect(rt: &Runtime, key: &str) -> Api<Value> {
    let state = rt
        .inspect(key)
        .map_err(ApiError::from_runtime)?
        .ok_or_else(|| ApiError::not_found("agent not found"))?;
    if !state["workspace"].is_object() {
        return Err(ApiError::bad_request("tree workspace required"));
    }
    Ok(state)
}
fn pinned<'a>(s: &'a Value, requested: &'a str) -> Api<&'a str> {
    let current = s["workspace"]["digest"].as_str().ok_or_else(conflict)?;
    if requested.is_empty() {
        return Ok(current);
    }
    let v = &s["versions"];
    if current == requested
        || v["origin"]["digest"] == requested
        || v["recent"]
            .as_array()
            .is_some_and(|a| a.iter().any(|d| d == requested))
        || v["checkpoints"]
            .as_object()
            .is_some_and(|m| m.values().any(|r| r["digest"] == requested))
    {
        Ok(requested)
    } else {
        Err(conflict())
    }
}
fn expected(s: &Value, q: &Params) -> Api<Value> {
    if q.base.is_empty() || q.generation.is_none() {
        return Err(ApiError::bad_request("base and generation required"));
    }
    let base = json!({"digest":q.base,"generation":q.generation});
    if base != s["workspace"]
        || s["runs"]
            .as_array()
            .is_some_and(|runs| runs.iter().any(|r| r["status"] == "active"))
    {
        return Err(conflict());
    }
    Ok(base)
}
fn publish(rt: &Runtime, key: &str, id: &str, base: Value, action: Value) -> Api<Value> {
    let receipt = rt
        .send(
            key,
            &format!("ws:{id}"),
            json!({"op":"publish_workspace","base":base,"action":action}),
        )
        .map_err(ApiError::from_runtime)?;
    if receipt["reply"]["accepted"] != true {
        return Err(conflict());
    }
    Ok(receipt["reply"].clone())
}
fn result(value: Value) -> Response {
    Json(value).into_response()
}

fn read_file(mut tree: Tree, head: &str, path: &str, headers: &HeaderMap) -> Api<Response> {
    let (size, _) = tree.file_info(path).map_err(fs_err)?;
    let (start, end) = if let Some(range) = headers.get(header::RANGE) {
        let (start, end) = range
            .to_str()
            .ok()
            .and_then(|s| s.strip_prefix("bytes="))
            .and_then(|s| s.split_once('-'))
            .ok_or_else(|| fs_err("ERANGE"))?;
        let start = start.parse::<usize>().map_err(|_| fs_err("ERANGE"))?;
        let end = if end.is_empty() {
            size
        } else {
            end.parse::<usize>()
                .map_err(|_| fs_err("ERANGE"))?
                .saturating_add(1)
                .min(size)
        };
        if start >= end {
            return Ok(Response::builder()
                .status(416)
                .header(header::CONTENT_RANGE, format!("bytes */{size}"))
                .header("x-workspace-root", head)
                .header("x-file-size", size)
                .body(Body::empty())
                .unwrap());
        }
        (start, end)
    } else {
        (0, size)
    };
    let bytes = tree.read_range(path, start, end).map_err(fs_err)?;
    let mut r = Response::builder()
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::ACCEPT_RANGES, "bytes")
        .header("x-workspace-root", head)
        .header("x-file-size", size);
    if headers.contains_key(header::RANGE) {
        r = r.status(206).header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{}/{size}", end - 1),
        );
    }
    r.body(Body::from(bytes))
        .map_err(|_| ApiError::internal("invalid file response"))
}

// A bounded channel lets the archive decoder apply backpressure. A disconnect
// closes the channel without an EOF marker and can never publish a partial tree.
struct Input {
    rx: tokio::sync::mpsc::Receiver<Option<Bytes>>,
    buf: Bytes,
    eof: bool,
}
impl io::Read for Input {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        while self.buf.is_empty() && !self.eof {
            match self.rx.blocking_recv() {
                Some(Some(b)) => self.buf = b,
                Some(None) => self.eof = true,
                None => return Err(io::ErrorKind::UnexpectedEof.into()),
            }
        }
        let n = out.len().min(self.buf.len());
        out[..n].copy_from_slice(&self.buf.split_to(n));
        Ok(n)
    }
}

pub(super) async fn handle(
    State(app): State<Arc<App>>,
    Extension(a): Extension<Access>,
    Extension(leases): Extension<Leases>,
    Path(path): Path<HashMap<String, String>>,
    Query(q): Query<Params>,
    files: Option<Extension<Files>>,
    req: Request,
) -> Api<Response> {
    if !a.external_tools {
        return Err(ApiError::forbidden("external tool grant required"));
    }
    let artifacts = app
        .workspaces
        .clone()
        .ok_or_else(|| ApiError::not_found("workspace service disabled"))?;
    let key = key(&app, &a, "agent", &path["name"])?;
    let op = if files.is_some() {
        "files".to_owned()
    } else {
        path.get("op").cloned().unwrap_or_default()
    };
    let method = req.method().clone();
    if method != Method::GET && !valid(&q.id) {
        return Err(ApiError::bad_request("operation id required"));
    }
    let (parts, body) = req.into_parts();
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let streaming = method == Method::POST && op == "imports";
    let (bytes, body) = if streaming {
        (Bytes::new(), body)
    } else {
        let max = match (method.as_str(), op.as_str()) {
            ("POST", "verify") => 8192,
            ("PUT", "files") => MAX_FILE,
            ("PATCH", "uploads") => CHUNK,
            _ => 0,
        };
        (
            to_bytes(body, max).await.map_err(|_| {
                ApiError::new(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "body_limit",
                    "body too large",
                    false,
                )
            })?,
            Body::empty(),
        )
    };
    let mut stream = body.into_data_stream();
    let src = if matches!(op.as_str(), "fork" | "verify-capabilities")
        || (op == "verify" && method == Method::POST)
    {
        Some(super::key(&app, &a, "agent", &q.source)?)
    } else {
        None
    };
    let job = tokio::task::spawn_blocking(move || {
        let _leases = leases;
        let rt = &app.runtime;
        if method == Method::GET && op == "verify" && valid(&q.id) {
            return verify::report(&app, &a, &key, &q.id);
        }
        let state = inspect(rt, &key)?;
        let store = || artifacts.open(&key).map_err(fs_err);
        let open = |id: &str| Tree::open(store()?, id).map_err(fs_err);
        let publish = |base, action| publish(rt, &key, &q.id, base, action);
        let write = |base: Value, path: &str, data: &[u8]| {
            let mut tree = open(base["digest"].as_str().ok_or_else(conflict)?)?;
            tree.write_file(path, data).map_err(fs_err)?;
            let (digest, _) = tree.finish().map_err(fs_err)?;
            publish(
                base,
                json!({"kind":"write","path":path,"bytes":data.len(),"digest":digest}),
            )
            .map(result)
        };
        match (method.as_str(), op.as_str()) {
            ("GET", "") => Ok(result(
                json!({"workspace":state["workspace"],"versions":state["versions"],
                       "empty":state["workspace"]["digest"] == Tree::empty_digest()}),
            )),
            ("GET", "receipts") if valid(&q.id) => {
                let receipt = rt
                    .receipt(&key, &format!("ws:{}", q.id))
                    .map_err(ApiError::from_runtime)?
                    .ok_or_else(|| ApiError::not_found("no receipt"))?;
                Ok(result(receipt))
            }
            ("GET", "files") => {
                let head = pinned(&state, &q.head)?;
                read_file(open(head)?, head, &q.path, &parts.headers)
            }
            ("GET", "diff") => {
                if q.base.is_empty() || q.offset != 0 && q.head.is_empty() {
                    return Err(ApiError::bad_request("pin both roots for continuation"));
                }
                let base = pinned(&state, &q.base)?;
                let head = pinned(&state, &q.head)?;
                let limit = q.limit.unwrap_or(256).clamp(1, 512);
                let changes = app.diffs.get(&key, base, head, || {
                    open(head)?.diff(&mut open(base)?, 131072).map_err(fs_err)
                })?;
                let total = changes.len();
                if q.offset > total {
                    return Err(fs_err("ERANGE"));
                }
                let end = (q.offset + limit).min(total);
                let page = &changes[q.offset..end];
                Ok(result(
                    json!({"base":base,"head":head,"changes":page,"total":total,"next":(end<total).then_some(end)}),
                ))
            }
            ("PUT", "files") => {
                // A retry after a lost PUT response may name the previous root. Rebuild
                // the exact command from a retained base and let the ledger compare
                // its hash. Never grant a fresh write against a stale generation.
                let base = match expected(&state, &q) {
                    Ok(base) => base,
                    Err(e) if files.is_some() && !q.base.is_empty() && q.generation.is_some() => {
                        if rt
                            .receipt(&key, &format!("ws:{}", q.id))
                            .map_err(ApiError::from_runtime)?
                            .is_none()
                        {
                            return Err(e);
                        }
                        pinned(&state, &q.base)?;
                        json!({"digest":q.base,"generation":q.generation})
                    }
                    Err(e) => return Err(e),
                };
                write(base, &q.path, &bytes)
            }
            ("POST", "uploads") => {
                expected(&state, &q)?;
                if rt
                    .receipt(&key, &format!("ws:{}", q.id))
                    .map_err(ApiError::from_runtime)?
                    .is_some()
                {
                    return Err(conflict());
                }
                let spec = Upload {
                    generation: q.generation.unwrap(),
                    digest: q.base,
                    path: q.path,
                    size: q.size.ok_or_else(|| fs_err("EINVAL"))?,
                    sha256: q.sha256,
                };
                store()?.begin(&q.id, &spec).map_err(fs_err)?;
                Ok(result(json!({"id":q.id,"chunk":CHUNK})))
            }
            ("PATCH", "uploads") => {
                store()?.part(&q.id, q.offset, &bytes).map_err(fs_err)?;
                Ok(result(json!({"stored":bytes.len()})))
            }
            ("GET", "uploads") => Ok(result(
                json!({"offsets":store()?.parts(&q.id).map_err(fs_err)?}),
            )),
            ("DELETE", "uploads") => {
                store()?.discard(&q.id).map_err(fs_err)?;
                Ok(result(json!({"discarded":true})))
            }
            ("POST", "uploads/commit") => {
                let db = store()?;
                let (spec, data) = db.assemble(&q.id).map_err(fs_err)?;
                let base = json!({"generation":spec.generation,"digest":spec.digest});
                if base != state["workspace"] {
                    return Err(conflict());
                }
                let reply = write(base, &spec.path, &data)?;
                db.discard(&q.id).map_err(fs_err)?;
                Ok(reply)
            }
            ("POST", "imports") => {
                let base = expected(&state, &q)?;
                if q.repository.split('/').count() != 2
                    || !q.repository.split('/').all(|s| {
                        !s.is_empty()
                            && s.len() <= 128
                            && s.bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                    })
                    || q.branch.is_empty()
                    || q.branch.len() > 255
                    || q.branch.chars().any(char::is_control)
                {
                    return Err(fs_err("invalid_repository"));
                }
                let (digest, report) = archive::import(
                    store()?,
                    Input {
                        rx,
                        buf: Bytes::new(),
                        eof: false,
                    },
                    &q.commit,
                )
                .map_err(fs_err)?;
                if report.files == 0 && report.skipped_count != 0 {
                    return Err(fs_err("no_supported_files"));
                }
                let mut reply = publish(
                    base,
                    json!({"kind":"import","files":report.files,"skipped_count":report.skipped_count,
                        "bytes":report.bytes,"origin":{"repository":q.repository,"branch":q.branch,"commit":q.commit,"digest":digest}}),
                )?;
                reply["import"] = json!(report);
                Ok(result(reply))
            }
            ("POST", "checkpoints" | "restore") => {
                let base = expected(&state, &q)?;
                if op == "restore" {
                    let digest = state["versions"]["checkpoints"][&q.name]["digest"]
                        .as_str()
                        .ok_or_else(|| ApiError::not_found("unknown checkpoint"))?;
                    open(digest)?;
                }
                let kind = if op == "restore" {
                    "restore"
                } else {
                    "checkpoint"
                };
                publish(base, json!({"kind":kind,"name":q.name})).map(result)
            }
            ("GET", "verify-capabilities") => {
                verify::capabilities(&app, &artifacts, &key, &src.unwrap(), &q)
            }
            ("POST", "verify") => verify::submit(
                &app,
                &a,
                &key,
                &src.unwrap(),
                &q,
                expected(&state, &q)?,
                &bytes,
            ),
            ("POST", "fork") => {
                let base = expected(&state, &q)?;
                let source = src.unwrap();
                let source_state = inspect(rt, &source)?;
                let digest = pinned(&source_state, &q.head)?;
                artifacts
                    .open(&source)
                    .map_err(fs_err)?
                    .fork_into(digest, &key)
                    .map_err(fs_err)?;
                publish(base, json!({"kind":"fork","source":source,"digest":digest})).map(result)
            }
            _ => Err(ApiError::not_found("unknown workspace operation")),
        }
    });
    if streaming {
        let mut size = 0;
        while let Some(frame) = stream.next().await {
            let frame = frame.map_err(|_| fs_err("invalid_archive_stream"))?;
            size += frame.len() as u64;
            if size > archive::MAX_COMPRESSED {
                return Err(fs_err("archive_too_large"));
            }
            if tx.send(Some(frame)).await.is_err() {
                break;
            }
        }
        let _ = tx.send(None).await;
    }
    drop(tx);
    let mut response = job
        .await
        .map_err(|_| ApiError::internal("workspace task failed"))??;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    Ok(response)
}
