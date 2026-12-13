//! Only the deployment can designate scratch agents and select tenant layers.
//! No installer, project command or build script runs in the HTTP process.
use super::*;
use regional_workspace::ArtifactCache;

use regional_verification::{Check, Error, Target};

#[derive(Default)]
pub(crate) struct Verifiers(HashMap<String, Target>);

impl Verifiers {
    pub(crate) fn parse(json: &str) -> io::Result<Self> {
        let targets: Vec<Target> = serde_json::from_str(json)
            .map_err(|_| io::Error::other("invalid REGIONAL_VERIFIERS JSON"))?;
        let mut configured = Self::default();
        for t in targets {
            if !valid(&t.tenant) || !valid(&t.agent) {
                return Err(io::Error::other("invalid verification target"));
            }
            t.validate().map_err(io::Error::other)?;
            let key = format!("agent/{}/{}", t.tenant, t.agent);
            if configured.0.insert(key, t).is_some() {
                return Err(io::Error::other("duplicate verification target"));
            }
        }
        Ok(configured)
    }
}

fn unsupported(message: &str) -> ApiError {
    ApiError::new(
        StatusCode::UNPROCESSABLE_ENTITY,
        "unsupported_verification",
        message,
        false,
    )
}

fn policy_error(error: Error) -> ApiError {
    match error {
        Error::Invalid(message) => ApiError::bad_request(message),
        Error::Unsupported(message) => unsupported(message),
        Error::Workspace(code) => fs_err(code),
    }
}

pub(super) fn submit(
    app: &App,
    artifacts: &ArtifactCache,
    dest: &str,
    source: &str,
    q: &Params,
    base: Value,
    body: &[u8],
) -> Api<Response> {
    let target = app
        .verifiers
        .0
        .get(dest)
        .ok_or_else(|| unsupported("verification agent is not configured"))?;
    if dest == source || q.head.is_empty() {
        return Err(ApiError::bad_request(
            "distinct source and explicit head required",
        ));
    }
    let check: Check = serde_json::from_slice(body)
        .map_err(|_| ApiError::bad_request("expected install and command"))?;
    let rt = &app.runtime;
    let current = inspect(rt, source)?;
    if current["workspace"]["digest"] != q.head {
        return Err(conflict());
    }
    let mut tree = Tree::open(artifacts.open(source).map_err(fs_err)?, &q.head).map_err(fs_err)?;
    let plan = target.plan(check, &mut tree).map_err(policy_error)?;
    artifacts
        .open(source)
        .map_err(fs_err)?
        .fork_into(&q.head, dest)
        .map_err(fs_err)?;
    let digest = match plan.mount {
        None => q.head.clone(),
        Some((name, layer)) => artifacts
            .open(dest)
            .map_err(fs_err)?
            .mount_layer(&q.head, name, layer)
            .map_err(fs_err)?,
    };
    let receipt = rt
        .send(
            dest,
            &format!("ws:{}", q.id),
            json!({
                "op":"verify_workspace", "base":base, "head":q.head, "source":q.source,
                "digest":digest, "run_id":q.id, "command":plan.command,
            }),
        )
        .map_err(ApiError::from_runtime)?;
    if receipt["reply"]["accepted"] != true {
        return Err(conflict());
    }
    Ok(result(receipt["reply"].clone()))
}

pub(super) fn report(app: &App, access: &Access, dest: &str, id: &str) -> Api<Response> {
    let rt = &app.runtime;
    let receipt = rt
        .receipt(dest, &format!("ws:{id}"))
        .map_err(ApiError::from_runtime)?
        .ok_or_else(|| ApiError::not_found("missing verification receipt"))?;
    let admission = &receipt["reply"];
    let check = &admission["verification"];
    if check["run_id"] != id {
        return Err(ApiError::not_found("missing verification"));
    }
    let source = crate::key(
        app,
        access,
        "agent",
        check["source"].as_str().ok_or_else(conflict)?,
    )?;
    let state = inspect(rt, dest)?;
    let call = state["calls"]
        .as_array()
        .and_then(|calls| calls.iter().find(|c| c["run_id"] == id))
        .ok_or_else(|| {
            ApiError::new(
                StatusCode::GONE,
                "expired",
                "verification results expired",
                false,
            )
        })?;
    let current = inspect(rt, &source)?["workspace"]["digest"] == check["head"];
    let input = &admission["workspace"];
    let run_completed = state["runs"].as_array().is_some_and(|runs| {
        runs.iter()
            .any(|r| r["run_id"] == id && r["status"] == "completed")
    });
    let completed =
        run_completed && call["status"] == "completed" && call["offline"]["base"] == *input;
    let ok = completed && call["result"]["ok"] == true && current;
    // A later run can replace the scratch tree. Never attribute that root to
    // this report. A failed recovery can also finish without a publication.
    let output = if completed
        && input["generation"]
            .as_u64()
            .and_then(|g| g.checked_add(1))
            .is_some_and(|generation| state["workspace"]["generation"] == generation)
    {
        state["workspace"].clone()
    } else {
        Value::Null
    };
    Ok(result(
        json!({"verification":check,"status":call["status"],"result":call["result"],
        "source_current":current,"ok":ok,"output":output}),
    ))
}
