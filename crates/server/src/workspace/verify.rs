//! Only the deployment can designate scratch agents and select tenant layers.
//! No installer, project command or build script runs in the HTTP process.
use super::*;
use regional_workspace::ArtifactCache;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Target {
    tenant: String,
    agent: String,
    bun_cache: Option<Cache>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cache {
    layer: String,
    lock_sha256: String,
    package_sha256: String,
}

#[derive(Default)]
pub(crate) struct Verifiers(HashMap<String, Option<Cache>>);

impl Verifiers {
    pub(crate) fn parse(json: &str) -> io::Result<Self> {
        let targets: Vec<Target> = serde_json::from_str(json)
            .map_err(|_| io::Error::other("invalid REGIONAL_VERIFIERS JSON"))?;
        let mut configured = Self::default();
        for t in targets {
            if !valid(&t.tenant) || !valid(&t.agent) {
                return Err(io::Error::other("invalid verification target"));
            }
            if let Some(cache) = &t.bun_cache {
                for hash in [&cache.layer, &cache.lock_sha256, &cache.package_sha256] {
                    if hash.len() != 64
                        || !hash
                            .bytes()
                            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
                    {
                        return Err(io::Error::other("invalid verification cache digest"));
                    }
                }
            }
            let key = format!("agent/{}/{}", t.tenant, t.agent);
            if configured.0.insert(key, t.bun_cache).is_some() {
                return Err(io::Error::other("duplicate verification target"));
            }
        }
        Ok(configured)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Check {
    command: String,
    install: String,
}

fn unsupported(message: &str) -> ApiError {
    ApiError::new(
        StatusCode::UNPROCESSABLE_ENTITY,
        "unsupported_verification",
        message,
        false,
    )
}

impl Cache {
    fn check(&self, tree: &mut Tree) -> Api<()> {
        for (name, hash) in [
            ("bun.lock", &self.lock_sha256),
            ("package.json", &self.package_sha256),
        ] {
            let bytes = tree.read_file(name).map_err(|e| match e {
                "ENOENT" | "EISDIR" => unsupported("regular bun.lock and package.json required"),
                _ => fs_err(e),
            })?;
            if format!("{:x}", Sha256::digest(bytes)) != *hash {
                return Err(unsupported(
                    "no verified cache for this manifest and lockfile",
                ));
            }
        }
        for name in ["node_modules", ".bun-cache", "bunfig.toml", ".npmrc"] {
            match tree.file_info(name) {
                Err("ENOENT") => (),
                Ok(_) | Err("EISDIR") => {
                    return Err(unsupported(
                        "install requires clean dependency and configuration paths",
                    ))
                }
                Err(e) => return Err(fs_err(e)),
            }
        }
        Ok(())
    }
}

// The install runs first in the same offline guest. Never evaluate any of the
// caller's command if the pinned dependency install fails.
const INSTALL: &str = "/opt/tool/bin/bun install --frozen-lockfile --ignore-scripts --backend=copyfile --cache-dir /work/.bun-cache --registry=http://127.0.0.1:1 --silent || exit $?\n";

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
    if check.command.trim().is_empty() || check.command.contains('\0') {
        return Err(ApiError::bad_request("invalid verification command"));
    }
    let cache = match check.install.as_str() {
        "none" => None,
        "bun-frozen" => Some(
            target
                .as_ref()
                .ok_or_else(|| unsupported("offline Bun cache unavailable"))?,
        ),
        _ => return Err(unsupported("unsupported install method")),
    };
    let command = if cache.is_some() {
        format!("{INSTALL}{}", check.command)
    } else {
        check.command
    };
    if command.len() > 4096 {
        return Err(ApiError::bad_request(
            "verification command exceeds guest limit",
        ));
    }
    let rt = &app.runtime;
    let current = inspect(rt, source)?;
    if current["workspace"]["digest"] != q.head {
        return Err(conflict());
    }
    if let Some(cache) = cache {
        cache.check(
            &mut Tree::open(artifacts.open(source).map_err(fs_err)?, &q.head).map_err(fs_err)?,
        )?;
    }
    artifacts
        .open(source)
        .map_err(fs_err)?
        .fork_into(&q.head, dest)
        .map_err(fs_err)?;
    let digest = match cache {
        None => q.head.clone(),
        Some(cache) => artifacts
            .open(dest)
            .map_err(fs_err)?
            .mount_layer(&q.head, ".bun-cache", &cache.layer)
            .map_err(fs_err)?,
    };
    let receipt = rt
        .send(
            dest,
            &format!("ws:{}", q.id),
            json!({
                "op":"verify_workspace", "base":base, "head":q.head, "source":q.source,
                "digest":digest, "run_id":q.id, "command":command,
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
