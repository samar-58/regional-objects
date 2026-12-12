//! Only trusted internal worker commands can attach a staged root. Artifact I/O
//! never runs in an object turn. The owner decides which root becomes visible.
use super::*;

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Root {
    pub generation: u64,
    pub digest: String,
}

fn check_digest(digest: &str) -> Result<(), String> {
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err("invalid tree digest".into());
    }
    Ok(())
}

impl State {
    pub(super) fn import_tree(
        &mut self,
        inline_digest: &str,
        digest: String,
    ) -> Result<Value, String> {
        check_digest(&digest)?;
        if self.workspace.is_some()
            || workspace_digest(&self.files) != inline_digest
            || self.runs.iter().any(|r| r.status == Active)
            || self
                .calls
                .iter()
                .any(|c| matches!(c.status, Started | Unknown | Awaiting | Pending))
        {
            return Ok(json!({"accepted":false}));
        }
        self.files.clear();
        self.workspace = Some(Root {
            generation: 0,
            digest,
        });
        self.format_floor = TREE_STORAGE_VERSION;
        Ok(json!({"accepted":true,"workspace":self.workspace}))
    }

    pub(super) fn finish_tree(
        &mut self,
        tx: &Transaction,
        id: &str,
        base: Root,
        attempt: Option<u8>,
        digest: String,
        mut result: Value,
    ) -> Result<Value, String> {
        let (r, c) = self.call(id)?;
        let call = &self.calls[c];
        let declined = json!({"accepted":false,"status":call.status});
        if self.workspace.as_ref() != Some(&base)
            || self.runs[r].status != Active
            || !self.prior_calls_completed(c)
        {
            return Ok(declined);
        }
        check_digest(&digest)?;
        match (&call.tool, &call.offline, attempt) {
            (Some(Tool::Exec { .. }), Some(pin), Some(n))
                if call.status == Started
                    && n == pin.attempt
                    && pin.base.as_ref() == Some(&base) =>
            {
                let code = result["exit_code"]
                    .as_u64()
                    .filter(|&v| v <= 255)
                    .ok_or("invalid exit code")?;
                let text = result["text"].as_str().ok_or("missing command text")?;
                bounded(text, MAX_TEXT)?;
                result = json!({"ok":code==0,"exit_code":code,"text":text});
            }
            (Some(tool), None, None) if call.kind == "tool" && call.status == Pending => {
                if !result["ok"].is_boolean()
                    || serde_json::to_vec(&result).map_err(error)?.len() > 32768
                {
                    return Err("invalid tree tool result".into());
                }
                if digest != base.digest
                    && (result["ok"] != true
                        || matches!(
                            tool,
                            Tool::ReadFile { .. }
                                | Tool::ListFiles {}
                                | Tool::Changes { .. }
                                | Tool::ReadBlob { .. }
                        ))
                {
                    return Err("non-mutating result changed the tree".into());
                }
            }
            _ => return Ok(declined),
        }
        let generation = base
            .generation
            .checked_add(1)
            .ok_or("workspace generation exhausted")?;
        offline::disarm(tx, call)?;
        self.workspace = Some(Root { generation, digest });
        self.complete_tool(r, c, &result);
        Ok(json!({"accepted":true,"status":"completed","workspace":self.workspace}))
    }
}
