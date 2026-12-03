//! Deployment-owned GitHub grants. Each client belongs to one named agent.
use crate::{event_id, Object};
use agent_driver::{GithubTool, Receipt, Result, Runtime};
use regional_github::Github;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::HashMap, env, fs::File, sync::Arc};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    owner: String,
    repo: String,
    base: String,
    token_env: String,
}

pub fn load() -> Result<HashMap<String, Arc<Github>>> {
    let Some(path) = env::var_os("REGIONAL_GITHUB_CONFIG") else {
        return Ok(HashMap::new());
    };
    let file = File::open(path).map_err(|_| "cannot open REGIONAL_GITHUB_CONFIG")?;
    let grants: HashMap<String, Grant> = serde_json::from_reader(file)
        .map_err(|err| format!("invalid REGIONAL_GITHUB_CONFIG at line {}", err.line()))?;
    let mut clients = HashMap::new();
    for (key, grant) in grants {
        let mut parts = key.split('/');
        if parts.next() != Some("agent")
            || !parts.next().is_some_and(crate::effects::valid_tenant)
            || !parts.next().is_some_and(crate::effects::valid_tenant)
            || parts.next().is_some()
        {
            return Err("GitHub grant requires agent/TENANT/NAME".into());
        }
        let token = env::var(grant.token_env).map_err(|_| "missing GitHub grant token")?;
        let client = Github::new(&grant.owner, &grant.repo, token, &grant.base)?;
        clients.insert(key, Arc::new(client));
    }
    Ok(clients)
}

pub struct Bound {
    pub object: Object,
    pub client: Arc<Github>,
}

impl GithubTool for Bound {
    fn execute(&mut self, run_id: &str, call_id: &str, tool: &Value) -> Result<Value> {
        let binding = json!({"op":"github_bind","call_id":call_id,"target":self.client.target()});
        match self.object.send(&event_id()?, binding)? {
            Receipt::Fresh(reply) if reply["accepted"] == true => {
                self.client.execute(&self.object.key, run_id, call_id, tool)
            }
            _ => Err("GitHub target binding was not confirmed".into()),
        }
    }
}

pub fn recover_pr(object: &mut Object, call_id: &str, client: &Github) -> Result<Value> {
    let state = object.inspect()?;
    let call = state["calls"]
        .as_array()
        .and_then(|calls| calls.iter().find(|c| c["call_id"] == call_id))
        .ok_or("unknown call")?;
    if call["status"] != "unknown"
        || call["tool"]["op"] != "github_open_pr"
        || call["kind"] != "github"
    {
        return Err("lookup requires an unknown GitHub pull request call".into());
    }
    let run_id = call["run_id"].as_str().ok_or("missing run identity")?;
    if call["github_target"] != client.target() {
        return Err("GitHub target differs from dispatch record".into());
    }
    let result = client
        .lookup_pr(&object.key, run_id)?
        .ok_or("no matching PR found; call remains unknown")?;
    match object.send(&event_id()?, json!({"op":"resolve_github","call_id":call_id,"actor":"github-lookup",
        "reason":"Verified the existing pull request against the configured repository, base and agent run branch.","result":result}))? {
        Receipt::Fresh(reply) if reply["accepted"] == true => Ok(reply),
        _ => Err("call changed; inspect its current status".into())
    }
}

#[cfg(test)]
mod tests;
