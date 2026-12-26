//! Deterministic per-object agent. The host owns transaction publication and I/O.
use rusqlite::{OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub mod handler;
mod jobs;
mod offline;
mod tree;
pub use tree::Root;

const MAX_RUNS: usize = 32;
const MAX_ARCHIVED_RUNS: usize = 4096;
const MAX_CALLS: usize = 64; // Per run, including model requests.
const MAX_FILES: usize = 64;
const MAX_TEXT: usize = 4096;
const MAX_GITHUB_CALLS: usize = 16;
const MAX_GITHUB_RESULT: usize = 16 * 1024;
const MAX_GITHUB_RESULT_DEPTH: usize = 32;

/// Provenance of the upstream run when a verifier consumes another run's output.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Evidence {
    kind: String,
    source: String,
    head: String,
    run_id: String,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    Start {
        run_id: String,
        prompt: String,
    },
    RunTools {
        run_id: String,
        tools: Vec<Tool>,
    },
    Cancel {
        run_id: String,
    },
    CancelPending {
        call_id: String,
        previous_attempt: u8,
    },
    Claim {
        call_id: String,
    },
    SubmitJob {
        job: jobs::Admission,
    },
    ExpireJob {
        call_id: String,
        previous_attempt: u8,
    },
    VerifyWorkspace {
        base: Root,
        source: String,
        head: String,
        digest: String,
        run_id: String,
        command: String,
        evidence: Option<Evidence>,
    },
    PublishWorkspace {
        base: Root,
        action: tree::Action,
    },
    ImportTree {
        inline_digest: String,
        digest: String,
    },
    TreeResult {
        call_id: String,
        base: Root,
        attempt: Option<u8>,
        digest: String,
        result: Value,
    },
    OfflineClaim {
        profile: Option<String>,
        base: Option<Root>,
        call_id: String,
        previous_attempt: u8,
        image_digest: Option<String>,
        now: i64,
    },
    OfflineRenew {
        call_id: String,
        attempt: u8,
        now: i64,
    },
    OfflineExpire {
        call_id: String,
        attempt: u8,
    },
    ModelResult {
        call_id: String,
        text: String,
        tools: Vec<Tool>,
    },
    SandboxPlan {
        call_id: String,
        execution: Execution,
    },
    SandboxSubmitAttempt {
        call_id: String,
        sandbox_id: String,
    },
    SandboxHandle {
        call_id: String,
        command_id: String,
    },
    SandboxCleaned {
        call_id: String,
    },
    WorkspaceResult {
        attempt: Option<u8>,
        call_id: String,
        text: String,
        exit_code: u8,
        base_digest: String,
        changes: BTreeMap<String, Option<String>>,
    },
    SandboxResult {
        call_id: String,
        text: String,
        exit_code: u8,
    },
    ResolveSandbox {
        call_id: String,
        actor: String,
        reason: String,
        text: String,
        exit_code: u8,
    },
    GithubBind {
        call_id: String,
        target: String,
    },
    GithubResult {
        call_id: String,
        result: Value,
    },
    ResolveGithub {
        call_id: String,
        actor: String,
        reason: String,
        result: Value,
    },
    OperatorConfirmCleanup {
        call_id: String,
        actor: String,
        reason: String,
    },
    OperatorMarkUnknown {
        call_id: String,
        actor: String,
        reason: String,
    },
    MarkUnknown {
        call_id: String,
    },
    Resolve {
        call_id: String,
        actor: String,
        reason: String,
        text: String,
        tools: Vec<Tool>,
    },
    DecideApproval {
        call_id: String,
        approved: bool,
    },
}

#[derive(Deserialize, Serialize, Clone)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Tool {
    Exec {
        command: String,
    },
    WriteFile {
        path: String,
        content: String,
    },
    ReadFile {
        path: String,
    },
    ListFiles {},
    EditFile {
        path: String,
        old_text: String,
        new_text: String,
    },
    DeleteFile {
        path: String,
    },
    RequestApproval {
        prompt: String,
    }, // Parks the run; must be the last intent.
    GithubReadFile {
        path: String,
    },
    GithubChecks {
        sha: String,
    },
    GithubCreateBranch {},
    GithubWriteFile {
        path: String,
        content: String,
        message: String,
    },
    GithubOpenPr {
        title: String,
        body: String,
    },
    // Tree workspaces only. The worker downloads a GitHub archive from a signed
    // codeload URL and publishes it as the whole workspace.
    ImportArchive {
        url: String,
        sha: String,
    },
    // Tree workspaces only. Paths that differ from an earlier root.
    Changes {
        base: String,
    },
    // Tree workspaces only. A base64 chunk of one file.
    ReadBlob {
        path: String,
        offset: u64,
    },
    // Tree workspaces only. Writes base64 bytes at an offset; `truncate` first
    // empties the file, so a sequence of chunks can replace a large file.
    WriteBlob {
        path: String,
        offset: u64,
        data: String,
        truncate: bool,
    },
}

impl Tool {
    fn kind(&self) -> &'static str {
        match self {
            Self::Exec { .. } => "sandbox",
            Self::RequestApproval { .. } => "approval",
            Self::GithubReadFile { .. }
            | Self::GithubChecks { .. }
            | Self::GithubCreateBranch { .. }
            | Self::GithubWriteFile { .. }
            | Self::GithubOpenPr { .. } => "github",
            Self::WriteFile { .. }
            | Self::ReadFile { .. }
            | Self::ListFiles {}
            | Self::EditFile { .. }
            | Self::DeleteFile { .. }
            | Self::ImportArchive { .. }
            | Self::Changes { .. }
            | Self::ReadBlob { .. }
            | Self::WriteBlob { .. } => "tool",
        }
    }

    fn validate(&self) -> Result<(), String> {
        let path = match self {
            Self::Exec { command } => {
                if command.trim().is_empty() {
                    return Err("empty sandbox command".into());
                }
                return bounded(command, MAX_TEXT);
            }
            Self::RequestApproval { prompt } => {
                if prompt.trim().is_empty() {
                    return Err("empty approval prompt".into());
                }
                return bounded(prompt, MAX_TEXT);
            }
            Self::WriteFile { path, content } => {
                bounded(content, MAX_TEXT)?;
                path
            }
            Self::ReadFile { path } | Self::DeleteFile { path } => path,
            Self::ListFiles {} => return Ok(()),
            Self::EditFile {
                path,
                old_text,
                new_text,
            } => {
                if old_text.is_empty() {
                    return Err("empty old_text".into());
                }
                bounded(old_text, MAX_TEXT)?;
                bounded(new_text, MAX_TEXT)?;
                path
            }
            Self::GithubReadFile { path } => return github_path(path, false),
            Self::GithubChecks { sha } => {
                return if sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()) {
                    Ok(())
                } else {
                    Err("invalid GitHub commit SHA".into())
                };
            }
            Self::GithubCreateBranch { .. } => return Ok(()),
            Self::GithubWriteFile {
                path,
                content,
                message,
            } => {
                bounded(content, MAX_TEXT)?;
                github_label(message, 1024)?;
                return github_path(path, true);
            }
            Self::GithubOpenPr { title, body } => {
                github_label(title, 256)?;
                return bounded(body, MAX_TEXT);
            }
            // Keep decoding old calls. Bulk transfers never enter new run histories.
            Self::ImportArchive { .. }
            | Self::Changes { .. }
            | Self::WriteBlob { .. }
            | Self::ReadBlob { .. } => return Err("use the workspace API".into()),
        };
        validate_path(path)
    }

    fn execute(&self, files: &mut BTreeMap<String, String>) -> Result<Value, String> {
        Ok(match self {
            Self::Exec { .. } => return Err("sandbox requires external dispatch".into()),
            Self::RequestApproval { .. } => return Err("approval requires a decision".into()),
            Self::WriteFile { path, content }
                if files.len() < MAX_FILES || files.contains_key(path) =>
            {
                files.insert(path.clone(), content.clone());
                json!({"ok":true})
            }
            Self::WriteFile { .. } => json!({"ok":false,"error":"file_limit"}),
            Self::ReadFile { path } => match files.get(path) {
                Some(content) => json!({"ok":true,"content":content}),
                None => json!({"ok":false,"error":"missing_file"}),
            },
            Self::DeleteFile { path } => json!({"ok":true,"removed":files.remove(path).is_some()}),
            Self::ListFiles {} => json!({"ok":true,"paths":files.keys().collect::<Vec<_>>()}),
            Self::EditFile {
                path,
                old_text,
                new_text,
            } => {
                let Some(content) = files.get_mut(path) else {
                    return Ok(json!({"ok":false,"error":"missing_file"}));
                };
                let Some(start) = content.find(old_text) else {
                    return Ok(json!({"ok":false,"error":"match_not_found"}));
                };
                // Searching from both ends also detects overlapping occurrences.
                if content.rfind(old_text) != Some(start) {
                    return Ok(json!({"ok":false,"error":"ambiguous_match"}));
                }
                if content.len() - old_text.len() + new_text.len() > MAX_TEXT {
                    return Ok(json!({"ok":false,"error":"file_too_large"}));
                }
                content.replace_range(start..start + old_text.len(), new_text);
                json!({"ok":true})
            }
            Self::GithubReadFile { .. }
            | Self::GithubChecks { .. }
            | Self::GithubCreateBranch { .. }
            | Self::GithubWriteFile { .. }
            | Self::GithubOpenPr { .. } => return Err("GitHub requires external dispatch".into()),
            Self::ImportArchive { .. }
            | Self::Changes { .. }
            | Self::ReadBlob { .. }
            | Self::WriteBlob { .. } => {
                json!({"ok":false,"error":"tree_workspace_required"})
            }
        })
    }
}

fn github_path(path: &str, write: bool) -> Result<(), String> {
    validate_path(path)?;
    let mut parts = path.split('/');
    if parts.clone().any(|p| p.eq_ignore_ascii_case(".git")) {
        return Err("Git metadata is outside the repository file tools".into());
    }
    if write
        && parts
            .next()
            .is_some_and(|p| p.eq_ignore_ascii_case(".github"))
        && parts
            .next()
            .is_some_and(|p| p.eq_ignore_ascii_case("workflows"))
    {
        return Err("GitHub workflow writes are unavailable".into());
    }
    Ok(())
}

fn github_label(value: &str, max: usize) -> Result<(), String> {
    if value.trim().is_empty() || value.contains('\0') {
        return Err("invalid GitHub title or commit message".into());
    }
    bounded(value, max)
}

fn validate_github_result(result: &Value) -> Result<(), String> {
    fn check_depth(value: &Value, remaining: usize) -> Result<(), String> {
        let child_depth = remaining
            .checked_sub(1)
            .ok_or("GitHub result nesting limit exceeded")?;
        match value {
            Value::Array(values) => values.iter().try_for_each(|v| check_depth(v, child_depth)),
            Value::Object(values) => values
                .values()
                .try_for_each(|v| check_depth(v, child_depth)),
            _ => Ok(()),
        }
    }

    check_depth(result, MAX_GITHUB_RESULT_DEPTH)?;
    if serde_json::to_vec(result).map_err(error)?.len() > MAX_GITHUB_RESULT {
        return Err("GitHub result size limit exceeded".into());
    }
    Ok(())
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    encode_hex(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref())
}

/// A deterministic revision of the logical workspace contents, independent of JSON encoding.
pub fn workspace_digest(files: &BTreeMap<String, String>) -> String {
    let mut h = ring::digest::Context::new(&ring::digest::SHA256);
    for (path, content) in files {
        for value in [path, content] {
            h.update(&(value.len() as u64).to_be_bytes());
            h.update(value.as_bytes());
        }
    }
    encode_hex(h.finish().as_ref())
}

fn validate_path(path: &str) -> Result<(), String> {
    if path.len() > 240
        || !path
            .split('/')
            .all(|segment| valid_name(segment, 64) && segment != "." && segment != "..")
    {
        return Err("invalid relative file key".into());
    }
    Ok(())
}

fn validate_tools(tools: &[Tool]) -> Result<(), String> {
    if tools.len() > 8 {
        return Err("tool batch limit exceeded".into());
    }
    for (i, t) in tools.iter().enumerate() {
        t.validate()?;
        if matches!(t, Tool::RequestApproval { .. }) && i + 1 != tools.len() {
            return Err("request_approval must be the last tool".into());
        }
    }
    Ok(())
}

fn bounded(s: &str, max: usize) -> Result<(), String> {
    if s.len() <= max {
        Ok(())
    } else {
        Err("text limit exceeded".into())
    }
}

/// Identifier grammar shared by command admission and scoped run inspection.
pub fn valid_run_id(id: &str) -> bool {
    valid_name(id, 64)
}

fn valid_name(s: &str, max: usize) -> bool {
    !s.is_empty()
        && s.len() <= max
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

/// Fail closed for unknown operations. apply performs full argument validation.
pub fn is_internal(cmd: &Value) -> bool {
    !matches!(
        cmd.get("op").and_then(Value::as_str),
        Some("start" | "run_tools" | "cancel" | "decide_approval")
    )
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum Status {
    Active,
    Pending,
    /// An approval call parked until a decision. Never claimable.
    Awaiting,
    Started,
    Unknown,
    Completed,
    Cancelled,
}
use Status::*;

#[derive(Serialize, Deserialize)]
struct Run {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    external: bool,
    run_id: String,
    status: Status,
    transcript: Vec<Value>,
}
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Execution {
    tenant: String,
    name: String,
}

fn provider_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

#[derive(Serialize, Deserialize)]
struct Call {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    job: Option<jobs::Grant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    offline: Option<offline::Attempt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    github_target: Option<String>,
    call_id: String,
    run_id: String,
    kind: String,
    status: Status,
    tool: Option<Tool>,
    result: Option<Value>,
    resolution: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    execution: Option<Execution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sandbox_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    command_id: Option<String>,
    #[serde(default)]
    cleanup_pending: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unknown_audit: Option<Value>,
}

impl Call {
    fn cleanup_ready(&self) -> bool {
        self.cleanup_pending && matches!(self.status, Unknown | Cancelled | Completed)
    }
}

#[derive(Default, Serialize, Deserialize)]
struct State {
    #[serde(skip)]
    // v6 and later keep their format fence even after all affected runs are archived.
    format_floor: i64,
    #[serde(default, skip_serializing_if = "is_zero")]
    archived_runs: usize,
    runs: Vec<Run>,
    calls: Vec<Call>,
    files: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workspace: Option<Root>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    versions: Option<tree::Versions>,
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

impl State {
    fn enqueue(&mut self, run: usize, tool: Option<Tool>) {
        let id = &self.runs[run].run_id;
        let ordinal = self.calls.iter().filter(|c| c.run_id == *id).count() + 1;
        let approval = matches!(tool, Some(Tool::RequestApproval { .. }));
        let kind = tool.as_ref().map_or("model", Tool::kind);
        if matches!(tool, Some(Tool::ListFiles {} | Tool::EditFile { .. })) {
            self.format_floor = self.format_floor.max(WORKSPACE_TOOLS_STORAGE_VERSION);
        } else if kind == "github" {
            self.format_floor = self.format_floor.max(GITHUB_STORAGE_VERSION);
        }
        self.calls.push(Call {
            job: None,
            offline: None,
            call_id: format!("{id}:{ordinal}"),
            run_id: id.clone(),
            kind: kind.into(),
            status: if approval { Awaiting } else { Pending },
            tool,
            result: None,
            resolution: None,
            execution: None,
            sandbox_id: None,
            command_id: None,
            github_target: None,
            cleanup_pending: false,
            unknown_audit: None,
        });
    }

    fn run(&self, id: &str) -> Result<usize, String> {
        self.runs
            .iter()
            .position(|r| r.run_id == id)
            .ok_or_else(|| "unknown run".into())
    }

    fn call(&self, id: &str) -> Result<(usize, usize), String> {
        let call = self
            .calls
            .iter()
            .position(|c| c.call_id == id)
            .ok_or("unknown call")?;
        Ok((self.run(&self.calls[call].run_id)?, call))
    }

    // Install the fork and its only command in one turn. An existing run ID
    // must never certify a different input, even after its receipt expires.
    fn fork_command(
        &mut self,
        tx: &Transaction,
        base: Root,
        source: &str,
        digest: String,
        run_id: &str,
        command: String,
    ) -> Result<Value, String> {
        if self.run(run_id).is_ok() || self.archived_run(tx, run_id)?.is_some() {
            return Ok(json!({"accepted":false}));
        }
        let reply = self.publish_workspace(
            base,
            tree::Action::Fork {
                source: source.into(),
                digest,
            },
        )?;
        if reply["accepted"] == true {
            self.start(
                tx,
                run_id.into(),
                String::new(),
                Some(vec![Tool::Exec { command }]),
            )?;
        }
        Ok(reply)
    }

    fn start(
        &mut self,
        tx: &Transaction,
        id: String,
        prompt: String,
        tools: Option<Vec<Tool>>,
    ) -> Result<Value, String> {
        if !valid_run_id(&id) {
            return Err("invalid run_id".into());
        }
        bounded(&prompt, MAX_TEXT)?;
        if let Ok(r) = self.run(&id) {
            let same_input = match &tools {
                Some(batch) => {
                    self.runs[r].external && self.runs[r].transcript[0]["tools"] == json!(batch)
                }
                None => !self.runs[r].external && self.runs[r].transcript[0]["text"] == prompt,
            };
            if !same_input {
                return Err("run_id conflict".into());
            }
            return Ok(json!({"run_id":id,"status":self.runs[r].status}));
        }
        let input = if let Some(batch) = &tools {
            if batch.is_empty() {
                return Err("empty tool batch".into());
            }
            validate_tools(batch)?;
            json!({"role":"user","tools":batch})
        } else {
            json!({"role":"user","text":prompt})
        };
        if let Some((status, digest)) = self.archived_run(tx, &id)? {
            if digest != input_digest(&input)? {
                return Err("run_id conflict".into());
            }
            return Ok(json!({"run_id":id,"status":status}));
        }
        if self.runs.iter().any(|r| r.status == Active) {
            return Err("another run is active".into());
        }
        if self.runs.len() >= MAX_RUNS {
            self.archive_oldest_settled(tx)?;
        }
        self.runs.push(Run {
            external: tools.is_some(),
            run_id: id.clone(),
            status: Active,
            transcript: vec![input],
        });
        let r = self.runs.len() - 1;
        if let Some(batch) = tools {
            for tool in batch {
                self.enqueue(r, Some(tool));
            }
        } else {
            self.enqueue(r, None);
        }
        Ok(json!({"run_id":id,"status":"active"}))
    }

    fn archived_run(
        &self,
        tx: &Transaction,
        id: &str,
    ) -> Result<Option<(String, Vec<u8>)>, String> {
        if self.archived_runs == 0 {
            return Ok(None);
        }
        tx.query_row(
            "SELECT status, digest FROM regional_agent_archive WHERE run_id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(error)
    }

    fn archive_oldest_settled(&mut self, tx: &Transaction) -> Result<(), String> {
        if self.archived_runs >= MAX_ARCHIVED_RUNS {
            return Err("archived run limit exceeded".into());
        }
        let index = self
            .runs
            .iter()
            .position(|run| {
                matches!(run.status, Completed | Cancelled)
                    && self
                        .calls
                        .iter()
                        .filter(|call| call.run_id == run.run_id)
                        .all(|call| {
                            matches!(call.status, Completed | Cancelled)
                                && !call.cleanup_pending
                                && call.resolution.is_none()
                                && call.unknown_audit.is_none()
                        })
            })
            .ok_or("run limit exceeded: all retained runs require detailed evidence")?;
        let run = &self.runs[index];
        let status = if run.status == Completed {
            "completed"
        } else {
            "cancelled"
        };
        let digest = input_digest(run.transcript.first().ok_or("missing original run input")?)?;
        if self.archived_runs == 0 {
            tx.execute_batch(
                "CREATE TABLE regional_agent_archive (
                    run_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    digest BLOB NOT NULL
                 ) WITHOUT ROWID;
                 CREATE TABLE regional_agent_used_execution (
                    tenant TEXT NOT NULL,
                    name TEXT NOT NULL,
                    PRIMARY KEY (tenant, name)
                 ) WITHOUT ROWID;",
            )
            .map_err(error)?;
        }
        tx.execute(
            "INSERT INTO regional_agent_archive VALUES (?1,?2,?3)",
            rusqlite::params![run.run_id, status, digest],
        )
        .map_err(error)?;
        for identity in self
            .calls
            .iter()
            .filter(|call| call.run_id == run.run_id)
            .filter_map(|call| call.execution.as_ref())
        {
            tx.execute(
                "INSERT INTO regional_agent_used_execution VALUES (?1,?2)",
                [&identity.tenant, &identity.name],
            )
            .map_err(error)?;
        }
        self.calls.retain(|call| call.run_id != run.run_id);
        self.runs.remove(index);
        self.archived_runs += 1;
        Ok(())
    }

    fn claim(&mut self, id: String) -> Result<Value, String> {
        let (r, c) = self.call(&id)?;
        let run_id = self.runs[r].run_id.clone();
        if self.runs[r].status != Active
            || self.calls[c].offline.is_some()
            || (self.workspace.is_some()
                && matches!(self.calls[c].kind.as_str(), "tool" | "sandbox"))
            || self.calls[c].status != Pending
            || !self.prior_calls_completed(c)
        {
            return Ok(json!({"claimed":false}));
        }
        if let Some(Tool::Exec { command }) = &self.calls[c].tool {
            let receipt = json!({"claimed":true,"kind":"sandbox","call_id":id,"run_id":run_id,"command":command});
            self.calls[c].status = Started;
            return Ok(receipt);
        }
        if let Some(tool) = &self.calls[c].tool {
            if self.calls[c].kind == "github" {
                let receipt = json!({"claimed":true,"kind":"github","run_id":run_id,"call_id":id,"tool":tool});
                self.calls[c].status = Started;
                return Ok(receipt);
            }
            let result = tool.execute(&mut self.files)?;
            self.complete_tool(r, c, &result);
            Ok(json!({"claimed":true,"run_id":run_id,"call_id":id,"kind":"tool","result":result}))
        } else {
            self.calls[c].status = Started;
            Ok(
                json!({"claimed":true,"run_id":run_id,"call_id":id,"kind":"model","transcript":self.runs[r].transcript}),
            )
        }
    }

    fn complete_tool(&mut self, r: usize, c: usize, result: &Value) {
        self.calls[c].result = Some(result.clone());
        self.calls[c].status = Completed;
        if self.runs[r].status != Active {
            return;
        }
        self.runs[r]
            .transcript
            .push(json!({"role":"tool","call_id":self.calls[c].call_id,"result":result}));
        if !self
            .calls
            .iter()
            .any(|x| x.run_id == self.runs[r].run_id && matches!(x.status, Pending | Awaiting))
        {
            if self.runs[r].external {
                self.runs[r].status = Completed;
            } else {
                self.enqueue(r, None);
            }
        }
    }

    fn finish_sandbox(
        &mut self,
        id: String,
        text: String,
        exit_code: u8,
        audit: Option<Value>,
    ) -> Result<Value, String> {
        let (r, c) = self.call(&id)?;
        if self.calls[c].offline.is_some() || self.calls[c].kind != "sandbox" {
            return Err("expected sandbox call".into());
        }
        let expected = if audit.is_some() { Unknown } else { Started };
        if self.calls[c].status != expected {
            return Ok(json!({"accepted":false,"status":self.calls[c].status}));
        }
        bounded(&text, MAX_TEXT)?;
        self.calls[c].resolution = audit;
        self.complete_tool(
            r,
            c,
            &json!({"ok":exit_code==0,"text":text,"exit_code":exit_code}),
        );
        Ok(json!({"accepted":true,"status":"completed"}))
    }

    fn finish_github(
        &mut self,
        id: String,
        result: Value,
        resolution: Option<Value>,
    ) -> Result<Value, String> {
        let (r, c) = self.call(&id)?;
        let call = &self.calls[c];
        if call.kind != "github" {
            return Err("expected GitHub call".into());
        }
        let eligible = if resolution.is_some() {
            call.status == Unknown && matches!(self.runs[r].status, Active | Cancelled)
        } else {
            call.status == Started && self.runs[r].status == Active
        };
        if !eligible {
            return Ok(json!({"accepted":false,"status":call.status}));
        }
        validate_github_result(&result)?;
        self.calls[c].resolution = resolution;
        self.complete_tool(r, c, &result);
        Ok(json!({"accepted":true,"status":"completed"}))
    }

    fn finish(
        &mut self,
        id: String,
        text: String,
        tools: Vec<Tool>,
        resolution: Option<Value>,
    ) -> Result<Value, String> {
        let (r, c) = self.call(&id)?;
        if self.calls[c].tool.is_some() {
            return Err("expected model call".into());
        }
        let expected = if resolution.is_some() {
            Unknown
        } else {
            Started
        };
        if self.calls[c].status != expected || self.runs[r].status != Active {
            return Ok(json!({"accepted":false,"status":self.calls[c].status}));
        }
        bounded(&text, MAX_TEXT)?;
        validate_tools(&tools)?;
        let run_id = &self.runs[r].run_id;
        let count = self.calls.iter().filter(|x| x.run_id == *run_id).count();
        if !tools.is_empty() && count + tools.len() + 1 > MAX_CALLS {
            return Err("run call limit exceeded".into());
        }
        let new_github = tools.iter().filter(|tool| tool.kind() == "github").count();
        if new_github > 0
            && self
                .calls
                .iter()
                .filter(|call| call.run_id == *run_id && call.kind == "github")
                .count()
                + new_github
                > MAX_GITHUB_CALLS
        {
            return Err("run GitHub call limit exceeded".into());
        }
        let intents: Vec<_> = tools
            .iter()
            .enumerate()
            .map(|(i, t)| json!({"call_id":format!("{}:{}",run_id,count+i+1),"tool":t}))
            .collect();
        let message = json!({"role":"assistant","call_id":id,"text":text,"tools":intents});
        self.calls[c].status = Completed;
        self.calls[c].result = Some(message.clone());
        self.calls[c].resolution = resolution;
        self.runs[r].transcript.push(message);
        if tools.is_empty() {
            self.runs[r].status = Completed
        }
        for tool in tools {
            self.enqueue(r, Some(tool));
        }
        Ok(json!({"accepted":true,"status":"completed"}))
    }

    fn prior_calls_completed(&self, index: usize) -> bool {
        let run_id = &self.calls[index].run_id;
        self.calls[..index]
            .iter()
            .filter(|call| &call.run_id == run_id)
            .all(|call| call.status == Completed)
    }

    fn decide(&mut self, id: String, approved: bool) -> Result<Value, String> {
        let (r, c) = self.call(&id)?;
        if self.calls[c].kind != "approval" {
            return Err("expected approval call".into());
        }
        match self.calls[c].status {
            Completed => {
                return if self.calls[c].result == Some(json!({"approved":approved})) {
                    Ok(json!({"accepted":false,"status":"completed","approved":approved}))
                } else {
                    Err("approval decision conflict".into())
                };
            }
            Awaiting if self.runs[r].status == Active => {}
            status => return Ok(json!({"accepted":false,"status":status})),
        }
        if !self.prior_calls_completed(c) {
            return Err("approval is not parked yet".into());
        }
        let result = json!({"approved":approved});
        self.calls[c].status = Completed;
        self.calls[c].result = Some(result.clone());
        self.runs[r]
            .transcript
            .push(json!({"role":"tool","call_id":id,"result":result}));
        if approved && !self.runs[r].external {
            self.enqueue(r, None);
        } else {
            self.runs[r].status = Completed;
        }
        Ok(json!({"accepted":true,"status":"completed","approved":approved}))
    }

    fn transition(&mut self, tx: &Transaction, cmd: Command) -> Result<Value, String> {
        match cmd {
            Command::Start { run_id, prompt } => self.start(tx, run_id, prompt, None),
            Command::RunTools { run_id, tools } => {
                self.start(tx, run_id, String::new(), Some(tools))
            }
            Command::Cancel { run_id } => {
                if let Some((status, _)) = self.archived_run(tx, &run_id)? {
                    return Ok(json!({"run_id":run_id,"status":status}));
                }
                let r = self.run(&run_id)?;
                if self.runs[r].status == Active {
                    self.cancel_run(tx, r)?;
                }
                Ok(json!({"run_id":run_id,"status":self.runs[r].status}))
            }
            Command::CancelPending {
                call_id,
                previous_attempt,
            } => self.cancel_pending(tx, &call_id, previous_attempt),
            Command::Claim { call_id } => self.claim(call_id),
            Command::SubmitJob { job } => self.submit_job(tx, job),
            Command::ExpireJob {
                call_id,
                previous_attempt,
            } => self.expire_job(tx, &call_id, previous_attempt),
            Command::VerifyWorkspace {
                base,
                source,
                head,
                digest,
                run_id,
                command,
                evidence,
            } => {
                tree::check_digest(&head)?;
                let mut reply = self.fork_command(tx, base, &source, digest, &run_id, command)?;
                if reply["accepted"] == true {
                    reply["verification"] = json!({"run_id":run_id,"source":source,"head":head});
                    if let Some(input) = evidence {
                        tree::check_digest(&input.head)?;
                        if !valid_name(&input.kind, 64)
                            || !valid_name(&input.source, 64)
                            || !valid_run_id(&input.run_id)
                        {
                            return Err("invalid verification evidence".into());
                        }
                        reply["verification"]["evidence"] = json!(input);
                    }
                }
                Ok(reply)
            }
            Command::PublishWorkspace { base, action } => self.publish_workspace(base, action),
            Command::ImportTree {
                inline_digest,
                digest,
            } => self.import_tree(&inline_digest, digest),
            Command::TreeResult {
                call_id,
                base,
                attempt,
                digest,
                result,
            } => self.finish_tree(tx, &call_id, base, attempt, digest, result),
            Command::OfflineClaim {
                profile,
                base,
                call_id,
                previous_attempt,
                image_digest,
                now,
            } => {
                if base != self.workspace {
                    return Ok(json!({"claimed":false}));
                }
                self.claim_offline(
                    tx,
                    call_id,
                    previous_attempt,
                    image_digest,
                    now,
                    profile.as_deref(),
                )
            }
            Command::OfflineRenew {
                call_id,
                attempt,
                now,
            } => self.renew_offline(tx, &call_id, attempt, now),
            Command::OfflineExpire { call_id, attempt } => {
                self.expire_offline(tx, &call_id, attempt)
            }
            Command::DecideApproval { call_id, approved } => self.decide(call_id, approved),
            Command::ModelResult {
                call_id,
                text,
                tools,
            } => self.finish(call_id, text, tools, None),
            Command::SandboxPlan { call_id, execution } => {
                if !provider_id(&execution.tenant) || !provider_id(&execution.name) {
                    return Err("invalid execution identity".into());
                }
                let (r, c) = self.call(&call_id)?;
                let call = &self.calls[c];
                if let Some(old) = &call.execution {
                    return replay(old == &execution);
                }
                if call.offline.is_some()
                    || call.kind != "sandbox"
                    || call.status != Started
                    || self.runs[r].status != Active
                {
                    return Ok(json!({"accepted":false}));
                }
                if self
                    .calls
                    .iter()
                    .any(|other| other.execution.as_ref() == Some(&execution))
                {
                    return Err("execution identity already in use".into());
                }
                if self.archived_runs > 0 && tx.query_row("SELECT EXISTS(SELECT 1 FROM regional_agent_used_execution WHERE tenant=?1 AND name=?2)", [&execution.tenant,&execution.name], |row| row.get::<_,bool>(0)).map_err(error)? {
                    return Err("execution identity already in use".into());
                }
                self.calls[c].execution = Some(execution);
                self.calls[c].cleanup_pending = true;
                Ok(json!({"accepted":true}))
            }
            Command::SandboxSubmitAttempt {
                call_id,
                sandbox_id,
            } => {
                if !provider_id(&sandbox_id) {
                    return Err("invalid sandbox_id".into());
                }
                let (r, c) = self.call(&call_id)?;
                let call = &mut self.calls[c];
                if let Some(old) = &call.sandbox_id {
                    return replay(old == &sandbox_id);
                }
                if call.execution.is_none()
                    || call.status != Started
                    || self.runs[r].status != Active
                {
                    return Ok(json!({"accepted":false}));
                }
                call.sandbox_id = Some(sandbox_id);
                Ok(json!({"accepted":true}))
            }
            Command::SandboxHandle {
                call_id,
                command_id,
            } => {
                if !provider_id(&command_id) {
                    return Err("invalid command_id".into());
                }
                let (_, c) = self.call(&call_id)?;
                let call = &mut self.calls[c];
                if let Some(old) = &call.command_id {
                    return replay(old == &command_id);
                }
                if call.sandbox_id.is_none()
                    || !call.cleanup_pending
                    || !matches!(call.status, Started | Unknown)
                {
                    return Ok(json!({"accepted":false}));
                }
                call.command_id = Some(command_id);
                Ok(json!({"accepted":true}))
            }
            Command::OperatorConfirmCleanup {
                call_id,
                actor,
                reason,
            } => {
                let (_, c) = self.call(&call_id)?;
                let call = &mut self.calls[c];
                if !call.cleanup_ready() || call.execution.is_none() || call.offline.is_some() {
                    return Ok(json!({"accepted":false}));
                }
                let mut evidence = audit(actor, reason)?;
                evidence["execution"] = json!(call.execution);
                // Keep audit records independently of the bounded call history so
                // settled runs can be archived and older readers retain the proof.
                tx.execute_batch(
                    "CREATE TABLE IF NOT EXISTS regional_agent_cleanup_audit (
                        run_id TEXT NOT NULL, call_id TEXT NOT NULL, evidence TEXT NOT NULL,
                        PRIMARY KEY (run_id, call_id)
                     ) WITHOUT ROWID;",
                )
                .map_err(error)?;
                tx.execute(
                    "INSERT INTO regional_agent_cleanup_audit VALUES (?1, ?2, ?3)",
                    rusqlite::params![call.run_id, call_id, evidence.to_string()],
                )
                .map_err(error)?;
                call.cleanup_pending = false;
                Ok(json!({"accepted":true,"call_id":call_id,"cleanup_audit":evidence}))
            }
            Command::SandboxCleaned { call_id } => {
                let (_, c) = self.call(&call_id)?;
                let call = &mut self.calls[c];
                if call.execution.is_some() && !call.cleanup_pending {
                    return replay(true);
                }
                if !call.cleanup_ready() {
                    return Ok(json!({"accepted":false}));
                }
                call.cleanup_pending = false;
                Ok(json!({"accepted":true}))
            }
            Command::WorkspaceResult {
                call_id,
                attempt,
                text,
                exit_code,
                base_digest,
                changes,
            } => self.finish_workspace(
                tx,
                &call_id,
                attempt,
                &base_digest,
                offline::Patch {
                    text,
                    exit_code,
                    changes,
                },
            ),
            Command::SandboxResult {
                call_id,
                text,
                exit_code,
            } => self.finish_sandbox(call_id, text, exit_code, None),
            Command::ResolveSandbox {
                call_id,
                actor,
                reason,
                text,
                exit_code,
            } => self.finish_sandbox(call_id, text, exit_code, Some(audit(actor, reason)?)),
            Command::GithubBind { call_id, target } => {
                bounded(&target, 512)?;
                if target.is_empty() {
                    return Err("empty GitHub target".into());
                }
                let (r, c) = self.call(&call_id)?;
                let call = &self.calls[c];
                if self.runs[r].status != Active
                    || call.kind != "github"
                    || call.status != Started
                    || call.github_target.is_some()
                {
                    return Ok(json!({"accepted":false}));
                }
                if self
                    .calls
                    .iter()
                    .filter(|x| x.run_id == call.run_id)
                    .filter_map(|x| x.github_target.as_ref())
                    .any(|previous| previous != &target)
                {
                    return Err("GitHub target changed during run".into());
                }
                self.calls[c].github_target = Some(target);
                Ok(json!({"accepted":true}))
            }
            Command::GithubResult { call_id, result } => self.finish_github(call_id, result, None),
            Command::ResolveGithub {
                call_id,
                actor,
                reason,
                result,
            } => self.finish_github(call_id, result, Some(audit(actor, reason)?)),
            Command::OperatorMarkUnknown {
                call_id,
                actor,
                reason,
            } => {
                let evidence = audit(actor, reason)?;
                let (_, c) = self.call(&call_id)?;
                let call = &mut self.calls[c];
                if call.offline.is_some() || call.status != Started {
                    return Ok(json!({"accepted":false,"status":call.status}));
                }
                call.status = Unknown;
                call.unknown_audit = Some(evidence);
                Ok(json!({"accepted":true,"status":"unknown"}))
            }
            Command::MarkUnknown { call_id } => {
                let (_, c) = self.call(&call_id)?;
                if self.calls[c].offline.is_none() && self.calls[c].status == Started {
                    self.calls[c].status = Unknown
                }
                Ok(json!({"status":self.calls[c].status}))
            }
            Command::Resolve {
                call_id,
                actor,
                reason,
                text,
                tools,
            } => {
                let audit = audit(actor, reason)?;
                let (r, c) = self.call(&call_id)?;
                if self.calls[c].kind != "model" {
                    return Err("expected model call".into());
                }
                if self.calls[c].status == Unknown && self.runs[r].status == Cancelled {
                    bounded(&text, MAX_TEXT)?;
                    if !tools.is_empty() {
                        return Err("cancelled resolution requires empty tools".into());
                    }
                    self.calls[c].resolution = Some(audit);
                    self.calls[c].result = Some(json!({"text":text}));
                    self.calls[c].status = Completed;
                    return Ok(json!({"accepted":true,"status":"completed"}));
                }
                self.finish(call_id, text, tools, Some(audit))
            }
        }
    }
}

fn replay(matches: bool) -> Result<Value, String> {
    if matches {
        Ok(json!({"accepted":false,"replayed":true}))
    } else {
        Err("sandbox identity conflict".into())
    }
}

fn audit(actor: String, reason: String) -> Result<Value, String> {
    if !valid_name(&actor, 64) || reason.trim().is_empty() {
        return Err("resolution requires actor and reason".into());
    }
    bounded(&reason, 1024)?;
    Ok(json!({"actor":actor,"reason":reason}))
}

fn error(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// Keep the lowest format that older readers can safely drive. External runs
/// must never enqueue a model continuation, so they fence versions 1–3.
const STORAGE_VERSION: i64 = 2;
const APPROVAL_STORAGE_VERSION: i64 = 3;
const EXTERNAL_STORAGE_VERSION: i64 = 4;
const ARCHIVE_STORAGE_VERSION: i64 = 5;
const GITHUB_STORAGE_VERSION: i64 = 6;
const WORKSPACE_TOOLS_STORAGE_VERSION: i64 = 7;
const OFFLINE_STORAGE_VERSION: i64 = 8;
const TREE_STORAGE_VERSION: i64 = 9;
const VERSIONS_STORAGE_VERSION: i64 = 10;
// Older owners cannot enforce typed claims or job deadlines.
const JOB_STORAGE_VERSION: i64 = 11;
const INSPECT_VERSION: i64 = 1;

fn load(tx: &Transaction) -> Result<State, String> {
    let exists: bool = tx
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='regional_agent')",
        )
        .map_err(error)?
        .query_row([], |row| row.get(0))
        .map_err(error)?;
    if !exists {
        return Ok(State::default());
    }
    let data: Option<(i64, String)> = tx
        .prepare_cached("SELECT version, body FROM regional_agent WHERE id=1")
        .map_err(error)?
        .query_row([], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()
        .map_err(error)?;
    match data {
        Some((
            version @ (1
            | STORAGE_VERSION
            | APPROVAL_STORAGE_VERSION
            | EXTERNAL_STORAGE_VERSION
            | ARCHIVE_STORAGE_VERSION
            | GITHUB_STORAGE_VERSION
            | WORKSPACE_TOOLS_STORAGE_VERSION
            | OFFLINE_STORAGE_VERSION
            | TREE_STORAGE_VERSION
            | VERSIONS_STORAGE_VERSION
            | JOB_STORAGE_VERSION),
            body,
        )) => {
            let mut state: State = serde_json::from_str(&body).map_err(error)?;
            if (version >= TREE_STORAGE_VERSION) != state.workspace.is_some()
                || (version >= VERSIONS_STORAGE_VERSION) != state.versions.is_some()
                || state.workspace.is_some() && !state.files.is_empty()
                || version < JOB_STORAGE_VERSION && state.calls.iter().any(|c| c.job.is_some())
            {
                return Err("invalid workspace format".into());
            }
            if version >= GITHUB_STORAGE_VERSION {
                state.format_floor = version;
            }
            Ok(state)
        }
        Some((_, _)) => Err("unsupported regional agent version".into()),
        None => Err("missing regional agent record".into()),
    }
}

fn input_digest(input: &Value) -> Result<Vec<u8>, String> {
    let mut canonical = input.clone();
    canonical.sort_all_objects();
    let bytes = serde_json::to_vec(&canonical).map_err(error)?;
    Ok(ring::digest::digest(&ring::digest::SHA256, &bytes)
        .as_ref()
        .to_vec())
}

fn storage_version(state: &State) -> i64 {
    if state.format_floor >= GITHUB_STORAGE_VERSION {
        state.format_floor
    } else if state.archived_runs > 0 {
        ARCHIVE_STORAGE_VERSION
    } else if state.runs.iter().any(|r| r.external) {
        EXTERNAL_STORAGE_VERSION
    } else if state.calls.iter().any(|c| c.kind == "approval") {
        APPROVAL_STORAGE_VERSION
    } else {
        STORAGE_VERSION
    }
}

pub fn apply(tx: &Transaction, cmd: &Value) -> Result<Value, String> {
    let command = Command::deserialize(cmd).map_err(error)?;
    let mut state = load(tx)?;
    let result = state.transition(tx, command)?;
    let body = serde_json::to_string(&state).map_err(error)?;
    tx.execute_batch("CREATE TABLE IF NOT EXISTS regional_agent(id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL, body TEXT NOT NULL) STRICT").map_err(error)?;
    // Publish the format fence with the body, including for declined claims.
    tx.prepare_cached(
        "INSERT INTO regional_agent VALUES(1,?1,?2)
         ON CONFLICT(id) DO UPDATE SET version=excluded.version, body=excluded.body",
    )
    .map_err(error)?
    .execute(rusqlite::params![storage_version(&state), body])
    .map_err(error)?;
    tx.execute_batch("CREATE TABLE IF NOT EXISTS regional_agent_cleanup_ready(id INTEGER PRIMARY KEY CHECK(id=1)) STRICT").map_err(error)?;
    if state.calls.iter().any(Call::cleanup_ready) {
        tx.prepare_cached("INSERT OR IGNORE INTO regional_agent_cleanup_ready VALUES(1)")
            .map_err(error)?
            .execute([])
            .map_err(error)?;
    } else {
        tx.prepare_cached("DELETE FROM regional_agent_cleanup_ready WHERE id=1")
            .map_err(error)?
            .execute([])
            .map_err(error)?;
    }
    Ok(result)
}

/// Fast readiness probe for [`handler::AgentHandler::pending`]: parses only
/// run/call statuses directly from the stored state without materializing full
/// transcripts, files, tool payloads, or `serde_json::Value` trees.
pub fn readiness(tx: &Transaction, cleanup: bool) -> Result<Option<Value>, String> {
    #[derive(Deserialize)]
    struct RunBrief {
        run_id: String,
        status: Status,
    }
    #[derive(Deserialize)]
    struct CallBrief {
        call_id: String,
        run_id: String,
        status: Status,
    }
    #[derive(Deserialize)]
    struct StateBrief {
        #[serde(default)]
        runs: Vec<RunBrief>,
        #[serde(default)]
        calls: Vec<CallBrief>,
    }

    let exists: bool = tx
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='regional_agent')",
        )
        .map_err(error)?
        .query_row([], |row| row.get(0))
        .map_err(error)?;
    if !exists {
        return Ok(cleanup
            .then(|| json!({"claimable": [], "cleanup": true, "started": [], "unknown": []})));
    }
    let data: Option<(i64, String)> = tx
        .prepare_cached("SELECT version, body FROM regional_agent WHERE id=1")
        .map_err(error)?
        .query_row([], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()
        .map_err(error)?;
    let body = match data {
        Some((
            1
            | STORAGE_VERSION
            | APPROVAL_STORAGE_VERSION
            | EXTERNAL_STORAGE_VERSION
            | ARCHIVE_STORAGE_VERSION
            | GITHUB_STORAGE_VERSION
            | WORKSPACE_TOOLS_STORAGE_VERSION
            | OFFLINE_STORAGE_VERSION
            | TREE_STORAGE_VERSION
            | VERSIONS_STORAGE_VERSION
            | JOB_STORAGE_VERSION,
            body,
        )) => body,
        Some(_) => return Err("unsupported regional agent version".into()),
        None => return Err("missing regional agent record".into()),
    };
    let brief: StateBrief = serde_json::from_str(&body).map_err(error)?;
    let mut active: std::collections::BTreeSet<&str> = brief
        .runs
        .iter()
        .filter(|r| r.status == Active)
        .map(|r| r.run_id.as_str())
        .collect();
    let mut claimable = Vec::new();
    let mut started = Vec::new();
    let mut unknown = Vec::new();
    for c in &brief.calls {
        if c.status == Completed {
            continue;
        }
        let first = active.remove(c.run_id.as_str());
        match c.status {
            Pending if first => claimable.push(Value::String(c.call_id.clone())),
            Started => started.push(Value::String(c.call_id.clone())),
            Unknown => unknown.push(Value::String(c.call_id.clone())),
            _ => {}
        }
    }
    if claimable.is_empty() && !cleanup {
        return Ok(None);
    }
    Ok(Some(
        json!({"claimable": claimable, "cleanup": cleanup, "started": started, "unknown": unknown}),
    ))
}

/// Indexed readiness probe for the host scheduler. Legacy objects have no obligations.
pub fn has_pending_cleanup(tx: &Transaction) -> Result<bool, String> {
    let exists: bool = tx
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='regional_agent_cleanup_ready' AND type='table')",
        )
        .map_err(error)?
        .query_row([], |r| r.get(0))
        .map_err(error)?;
    if !exists {
        return Ok(false);
    }
    tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM regional_agent_cleanup_ready WHERE id=1)")
        .map_err(error)?
        .query_row([], |r| r.get(0))
        .map_err(error)
}

fn cleanup_audits(tx: &Transaction, run_id: &str) -> Result<BTreeMap<String, Value>, String> {
    let mut records = BTreeMap::new();
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='regional_agent_cleanup_audit')",
        [],
        |row| row.get(0),
    ).map_err(error)?;
    if exists {
        let mut stmt = tx
            .prepare_cached(
                "SELECT call_id, evidence FROM regional_agent_cleanup_audit WHERE run_id=?1",
            )
            .map_err(error)?;
        let mut rows = stmt.query([run_id]).map_err(error)?;
        while let Some(row) = rows.next().map_err(error)? {
            let evidence: String = row.get(1).map_err(error)?;
            records.insert(
                row.get(0).map_err(error)?,
                serde_json::from_str(&evidence).map_err(error)?,
            );
        }
    }
    Ok(records)
}

/// Read the retained results or compact archived status of a single run.
pub fn inspect_run(tx: &Transaction, run_id: &str) -> Result<Option<Value>, String> {
    let state = load(tx)?;
    if let Ok(index) = state.run(run_id) {
        let status = state.runs[index].status;
        let mut calls = Vec::new();
        let mut view = json!({"run_id":run_id,"status":status,"archived":false});
        for (i, call) in state
            .calls
            .iter()
            .enumerate()
            .filter(|(_, c)| c.run_id == run_id)
        {
            calls.push(json!({"call_id":call.call_id,"kind":call.kind,"status":call.status,"result":call.result}));
            if let Some(Tool::RequestApproval { prompt }) = &call.tool {
                if status == Active && call.status == Awaiting && state.prior_calls_completed(i) {
                    view["pending_approval"] = json!({"call_id":call.call_id,"prompt":prompt});
                }
            }
        }
        view["calls"] = Value::Array(calls);
        return Ok(Some(view));
    }
    let Some((status, _)) = state.archived_run(tx, run_id)? else {
        return Ok(None);
    };
    let mut summary = json!({"run_id":run_id,"status":status,"archived":true,"calls":[]});
    let records = cleanup_audits(tx, run_id)?;
    if !records.is_empty() {
        summary["cleanup_audits"] = json!(records);
    }
    Ok(Some(summary))
}

pub fn inspect(tx: &Transaction) -> Result<Value, String> {
    let state = load(tx)?;
    let mut view = serde_json::to_value(&state).map_err(error)?;
    view["version"] = json!(INSPECT_VERSION);
    // Native calls never have an execution record and avoid the legacy lookup.
    let mut previous_run = None;
    let mut records = BTreeMap::new();
    for (index, call) in state.calls.iter().enumerate() {
        if call.execution.is_none() || call.cleanup_pending {
            continue;
        }
        if previous_run != Some(&call.run_id) {
            records = cleanup_audits(tx, &call.run_id)?;
            previous_run = Some(&call.run_id);
        }
        if let Some(audit) = records.remove(&call.call_id) {
            view["calls"][index]["cleanup_audit"] = audit;
        }
    }
    Ok(view)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_quota_allows_replacement_and_reuse_after_delete() {
        let mut files = BTreeMap::new();
        let write = |id: usize| Tool::WriteFile {
            path: id.to_string(),
            content: "value".into(),
        };
        for i in 0..MAX_FILES {
            assert_eq!(write(i).execute(&mut files).unwrap(), json!({"ok":true}));
        }
        let mut paths: Vec<_> = (0..MAX_FILES).map(|i| i.to_string()).collect();
        paths.sort();
        assert_eq!(
            (Tool::ListFiles {}).execute(&mut files).unwrap(),
            json!({"ok":true,"paths":paths})
        );
        assert_eq!(write(0).execute(&mut files).unwrap()["ok"], true);
        assert_eq!(
            write(MAX_FILES).execute(&mut files).unwrap()["error"],
            "file_limit"
        );
        let delete = Tool::DeleteFile { path: "0".into() };
        assert_eq!(delete.execute(&mut files).unwrap()["removed"], true);
        assert_eq!(write(MAX_FILES).execute(&mut files).unwrap()["ok"], true);
    }

    #[test]
    fn full_archive_refuses_new_ids_but_still_recognizes_retries() {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        let tx = conn.transaction().unwrap();
        let mut state = State::default();
        for n in 0..MAX_ARCHIVED_RUNS + MAX_RUNS {
            let id = format!("r{n}");
            state.start(&tx, id.clone(), "work".into(), None).unwrap();
            state
                .transition(&tx, Command::Cancel { run_id: id })
                .unwrap();
        }
        assert_eq!(storage_version(&state), ARCHIVE_STORAGE_VERSION);
        assert_eq!(state.archived_runs, MAX_ARCHIVED_RUNS);
        assert_eq!(
            state
                .start(&tx, "new".into(), "work".into(), None)
                .unwrap_err(),
            "archived run limit exceeded"
        );
        assert_eq!(
            state.start(&tx, "r0".into(), "work".into(), None).unwrap()["status"],
            "cancelled"
        );
        assert_eq!(
            state
                .start(&tx, "r0".into(), "other".into(), None)
                .unwrap_err(),
            "run_id conflict"
        );
    }

    #[test]
    fn exhausted_run_can_finish_without_new_tools() {
        let mut s = State::default();
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        let tx = conn.transaction().unwrap();
        s.start(&tx, "r".into(), "prompt".into(), None).unwrap();
        for round in 0..31 {
            let model = format!("r:{}", round * 2 + 1);
            s.claim(model.clone()).unwrap();
            s.finish(
                model,
                "read".into(),
                vec![Tool::ReadFile { path: "a".into() }],
                None,
            )
            .unwrap();
            s.claim(format!("r:{}", round * 2 + 2)).unwrap();
        }
        s.claim("r:63".into()).unwrap();
        assert!(s
            .finish(
                "r:63".into(),
                "read".into(),
                vec![Tool::ReadFile { path: "a".into() }],
                None
            )
            .is_err());
        assert_eq!(s.calls.len(), 63);
        assert_eq!(
            s.finish("r:63".into(), "done".into(), vec![], None)
                .unwrap()["accepted"],
            true
        );
    }
}
