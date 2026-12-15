//! Only the deployment can designate scratch agents and select tenant layers.
//! No installer, project command or build script runs in the HTTP process.
use super::*;
use regional_verification::{browser, Check, Error, Target};
use regional_workspace::ArtifactCache;

#[derive(Default)]
pub(crate) struct Verifiers(HashMap<String, Target>);

impl Verifiers {
    pub(super) fn contains(&self, key: &str) -> bool {
        self.0.contains_key(key)
    }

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

fn pinned_input<'a>(
    app: &'a App,
    artifacts: &ArtifactCache,
    dest: &str,
    source: &str,
    q: &Params,
) -> Api<(&'a Target, Tree)> {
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
    let rt = &app.runtime;
    let current = inspect(rt, source)?;
    if current["workspace"]["digest"] != q.head {
        return Err(conflict());
    }
    let tree = Tree::open(artifacts.open(source).map_err(fs_err)?, &q.head).map_err(fs_err)?;
    Ok((target, tree))
}

pub(super) fn capabilities(
    app: &App,
    artifacts: &ArtifactCache,
    dest: &str,
    source: &str,
    q: &Params,
) -> Api<Response> {
    let (target, mut tree) = pinned_input(app, artifacts, dest, source, q)?;
    let mut details = target.capabilities(&mut tree).map_err(policy_error)?;
    details["head"] = json!(q.head);
    let profile = details["profile"].as_str().unwrap_or("busybox");
    let health = app.health.status(dest, profile);
    details["worker_available"] = health["worker_available"].clone();
    Ok(result(details))
}

pub(super) fn submit(
    app: &App,
    access: &Access,
    dest: &str,
    source: &str,
    q: &Params,
    base: Value,
    body: &[u8],
) -> Api<Response> {
    let artifacts = app.workspaces.as_ref().ok_or_else(conflict)?;
    let check: Check = serde_json::from_slice(body)
        .map_err(|_| ApiError::bad_request("expected install and command or a preview"))?;
    let (target, mut tree) = pinned_input(app, artifacts, dest, source, q)?;
    let upstream = match &check {
        Check::Browser { preview } => Some(preview.build_id.clone()),
        Check::Build { .. } => None,
    };
    let rt = &app.runtime;
    let plan = target
        .plan(check, &mut tree, &q.id, &q.head)
        .map_err(policy_error)?;
    let mut command = json!({
        "op":"verify_workspace", "base":base, "head":q.head, "source":q.source,
        "run_id":q.id, "command":plan.command,
    });
    if let Some(id) = upstream {
        if !valid(&id) {
            return Err(ApiError::bad_request("invalid upstream build ID"));
        }
        let build = read_report(app, access, source, &id)?;
        let original = &build["verification"];
        if build["ok"] != true
            || build["output"]["digest"] != q.head
            || !original["evidence"].is_null()
            || original["source"].as_str() == dest.rsplit('/').next()
        {
            return Err(conflict());
        }
        command["evidence"] = json!({"kind":browser::KIND,"source":original["source"],
            "head":original["head"],"run_id":id});
    }
    artifacts
        .open(source)
        .map_err(fs_err)?
        .fork_into(&plan.fork_root, dest)
        .map_err(fs_err)?;
    let digest = match plan.mount {
        None => plan.fork_root,
        Some((name, layer)) => artifacts
            .open(dest)
            .map_err(fs_err)?
            .mount_layer(&plan.fork_root, name, layer)
            .map_err(fs_err)?,
    };
    command["digest"] = json!(digest);
    let receipt = rt
        .send(dest, &format!("ws:{}", q.id), command)
        .map_err(ApiError::from_runtime)?;
    if receipt["reply"]["accepted"] != true {
        return Err(conflict());
    }
    Ok(result(receipt["reply"].clone()))
}

pub(super) fn report(app: &App, access: &Access, dest: &str, id: &str) -> Api<Response> {
    read_report(app, access, dest, id).map(result)
}

fn read_report(app: &App, access: &Access, dest: &str, id: &str) -> Api<Value> {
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
    let evidence = &check["evidence"];
    let current = if evidence.is_null() {
        inspect(rt, &source)?["workspace"]["digest"] == check["head"]
    } else {
        let original = crate::key(
            app,
            access,
            "agent",
            evidence["source"].as_str().ok_or_else(conflict)?,
        )?;
        inspect(rt, &original)?["workspace"]["digest"] == evidence["head"]
    };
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
    let published = &call["offline"]["output"];
    let retained = published["digest"]
        .as_str()
        .is_some_and(|digest| pinned(&state, digest).is_ok());
    let output = if completed && !evidence.is_null() && retained {
        published.clone()
    } else if completed
        && input["generation"]
            .as_u64()
            .and_then(|g| g.checked_add(1))
            .is_some_and(|generation| state["workspace"]["generation"] == generation)
    {
        state["workspace"].clone()
    } else {
        Value::Null
    };
    let mut report = json!({"verification":check,"status":call["status"],"result":call["result"],
        "source_current":current,"ok":ok,"output":output});
    if evidence["kind"] == browser::KIND && completed {
        let captures = if let Some(root) = output["digest"].as_str() {
            let store = app
                .workspaces
                .as_ref()
                .ok_or_else(conflict)?
                .open(dest)
                .map_err(fs_err)?;
            browser::read(
                &mut Tree::open(store, root).map_err(fs_err)?,
                id,
                check["head"].as_str().ok_or_else(conflict)?,
            )
        } else {
            None
        };
        if let Some(captures) = captures {
            report["ok"] = json!(ok && captures.passed());
            report["preview"] = json!(captures);
        } else {
            report["ok"] = json!(false);
            let unsupported = matches!(call["result"]["exit_code"].as_u64(), Some(78 | 125..=127));
            report["preview"] =
                json!({"error":"missing or invalid browser evidence", "unsupported":unsupported});
        }
    }
    Ok(report)
}
