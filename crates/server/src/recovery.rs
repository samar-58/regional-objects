use crate::{key, valid, valid_call_id, work, Access, Api, ApiError, App, Leases};
use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    Json,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::{collections::HashMap, sync::Arc};

const DEFAULT_LIST_LIMIT: usize = 25;
const MAX_LIST_LIMIT: usize = 50;

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ListQuery {
    after: Option<String>,
    limit: usize,
}

impl Default for ListQuery {
    fn default() -> Self {
        Self {
            after: None,
            limit: DEFAULT_LIST_LIMIT,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct EvidenceQuery {
    call_id: Option<String>,
}

fn needs_recovery(call: &Value) -> bool {
    matches!(call["status"].as_str(), Some("started" | "unknown"))
        || call["cleanup_pending"] == true
}

fn allowed_actions(status: &str) -> &'static [&'static str] {
    match status {
        "started" => &["mark_unknown"],
        "unknown" => &["resolve"],
        _ => &[],
    }
}

fn last_confirmed_stage(
    status: &str,
    has_execution: bool,
    has_sandbox_id: bool,
    has_command_id: bool,
    has_resolution: bool,
) -> &'static str {
    match status {
        "completed" if has_resolution => "resolved",
        "completed" => "completed",
        "started" | "unknown" if has_command_id => "sandbox_handle_recorded",
        "started" | "unknown" if has_sandbox_id => "sandbox_submit_attempted",
        "started" | "unknown" if has_execution => "sandbox_planned",
        "unknown" => "marked_unknown",
        "started" => "claimed",
        "awaiting" => "awaiting_approval",
        "pending" => "pending",
        "cancelled" => "cancelled",
        _ => "unknown",
    }
}

fn guidance(agent: &str, kind: &str, status: &str) -> String {
    match status {
        "started" => format!(
            "Confirm the worker is stopped, call POST /operator/v1/agent/{agent}/mark-unknown, verify the provider outcome independently, then call POST /operator/v1/agent/{agent}/resolve. Do not automatically replay."
        ),
        "unknown" if kind == "github" => format!(
            "For a pull request, use regional-worker recover-github-pr with the object key and call ID. For other GitHub calls, verify the repository outcome and submit its result to POST /operator/v1/agent/{agent}/resolve."
        ),
        "unknown" if kind == "sandbox" => format!(
            "Verify the sandbox execution outcome independently using the recorded provider identifiers, then call POST /operator/v1/agent/{agent}/resolve with exit_code. Timeout or deletion does not prove non-execution; do not automatically replay."
        ),
        "unknown" => format!(
            "Verify the provider outcome independently before calling POST /operator/v1/agent/{agent}/resolve. Timeout or malformed reply does not prove non-execution; do not automatically replay."
        ),
        _ => "No operator recovery action required for this call.".into(),
    }
}

fn redact_audit(value: &Value) -> Value {
    let Some(obj) = value.as_object() else {
        return Value::Null;
    };
    let (Some(actor), Some(reason)) = (
        obj.get("actor").and_then(Value::as_str),
        obj.get("reason").and_then(Value::as_str),
    ) else {
        return Value::Null;
    };
    json!({"actor": actor, "reason": reason})
}

fn redact_execution(value: &Value) -> Value {
    let Some(obj) = value.as_object() else {
        return Value::Null;
    };
    let (Some(tenant), Some(name)) = (
        obj.get("tenant").and_then(Value::as_str),
        obj.get("name").and_then(Value::as_str),
    ) else {
        return Value::Null;
    };
    json!({"tenant": tenant, "name": name})
}

fn redact_result_summary(kind: &str, result: &Value) -> Value {
    if result.is_null() {
        return Value::Null;
    }
    match kind {
        "sandbox" => {
            let mut summary = Map::new();
            if let Some(ok) = result.get("ok").and_then(Value::as_bool) {
                summary.insert("ok".into(), Value::Bool(ok));
            }
            if let Some(code) = result.get("exit_code").and_then(Value::as_u64) {
                summary.insert("exit_code".into(), Value::from(code));
            }
            if summary.is_empty() {
                Value::Null
            } else {
                Value::Object(summary)
            }
        }
        "approval" => result
            .get("approved")
            .and_then(Value::as_bool)
            .map_or(Value::Null, |approved| json!({"approved": approved})),
        "tool" => result
            .get("ok")
            .and_then(Value::as_bool)
            .map_or(Value::Null, |ok| json!({"ok": ok})),
        "model" | "github" => json!({"present": true}),
        _ => Value::Null,
    }
}

fn redact_call(
    agent: &str,
    revision: Option<i64>,
    call: &Value,
    run_statuses: &HashMap<&str, &str>,
    include_evidence_fields: bool,
) -> Api<Value> {
    let call_id = call["call_id"]
        .as_str()
        .ok_or_else(|| ApiError::internal("corrupt agent call_id"))?;
    let run_id = call["run_id"]
        .as_str()
        .ok_or_else(|| ApiError::internal("corrupt agent run_id"))?;
    let kind = call["kind"]
        .as_str()
        .ok_or_else(|| ApiError::internal("corrupt agent call kind"))?;
    let status = call["status"]
        .as_str()
        .ok_or_else(|| ApiError::internal("corrupt agent call status"))?;
    let run_status = run_statuses.get(run_id).copied().unwrap_or("unknown");
    let tool_op = call
        .get("tool")
        .and_then(|t| t.get("op"))
        .and_then(Value::as_str);
    let execution = redact_execution(&call["execution"]);
    let sandbox_id = call["sandbox_id"].as_str();
    let command_id = call["command_id"].as_str();
    let cleanup_pending = call["cleanup_pending"].as_bool().unwrap_or(false);
    let unknown_audit = redact_audit(&call["unknown_audit"]);
    let resolution = redact_audit(&call["resolution"]);
    let stage = last_confirmed_stage(
        status,
        !execution.is_null(),
        sandbox_id.is_some(),
        command_id.is_some(),
        !resolution.is_null(),
    );

    let mut out = json!({
        "agent": agent,
        "revision": revision,
        "call_id": call_id,
        "run_id": run_id,
        "run_status": run_status,
        "kind": kind,
        "status": status,
        "tool_op": tool_op,
        "last_confirmed_stage": stage,
        "execution": execution,
        "sandbox_id": sandbox_id,
        "command_id": command_id,
        "cleanup_pending": cleanup_pending,
        "unknown_audit": unknown_audit,
        "allowed_actions": allowed_actions(status),
    });
    if include_evidence_fields {
        if kind == "github" {
            out["github_target"] = call["github_target"].clone();
        }
        out["resolution"] = resolution;
        out["result_summary"] = redact_result_summary(kind, &call["result"]);
        out["reconciliation_guidance"] = Value::String(guidance(agent, kind, status));
    }
    if cleanup_pending && matches!(status, "completed" | "cancelled" | "unknown") {
        out["allowed_actions"] = if status == "unknown" {
            json!(["resolve", "confirm_cleanup"])
        } else {
            json!(["confirm_cleanup"])
        };
        if include_evidence_fields {
            let cleanup = format!(
                "After independently confirming removal of the recorded execution, POST /operator/v1/agent/{agent}/confirm-cleanup. Cleanup does not resolve an unknown outcome."
            );
            let message = if status == "unknown" {
                format!("{} {cleanup}", guidance(agent, kind, status))
            } else {
                cleanup
            };
            out["reconciliation_guidance"] = Value::String(message);
        }
    }
    if include_evidence_fields && call["cleanup_audit"].is_object() {
        out["cleanup_audit"] = redact_audit(&call["cleanup_audit"]);
    }
    if let Some(offline) = call.get("offline") {
        out["offline"] = json!({"attempt":offline["attempt"], "expires_at":offline["expires_at"]});
        if status == "started" {
            out["allowed_actions"] = json!([]);
            out["last_confirmed_stage"] = json!("offline_claimed");
            if include_evidence_fields {
                out["reconciliation_guidance"] = json!("The scheduler expires interrupted offline attempts automatically. Check alarm delivery if overdue.");
            }
        }
    }
    Ok(out)
}

fn redact_transition(row: &Value) -> Api<Value> {
    let revision = row["revision"]
        .as_i64()
        .ok_or_else(|| ApiError::internal("missing transition revision"))?;
    let status = row["status"]
        .as_str()
        .ok_or_else(|| ApiError::internal("missing transition status"))?;
    let raw_event_id = row["event_id"].as_str().unwrap_or_default();
    let (source, exposed_event_id) = if let Some(id) = raw_event_id.strip_prefix("public:") {
        ("public", Some(id))
    } else if let Some(id) = raw_event_id.strip_prefix("operator:") {
        ("operator", Some(id))
    } else if raw_event_id.starts_with("rt:alarm:") {
        ("alarm", None)
    } else {
        ("internal", None)
    };

    let mut out = Map::new();
    out.insert("revision".into(), Value::from(revision));
    out.insert("source".into(), Value::from(source));
    if let Some(id) = exposed_event_id {
        out.insert("event_id".into(), Value::from(id));
    }
    out.insert("status".into(), Value::from(status));

    if status == "applied" {
        let mut summary = Map::new();
        if let Some(reply) = row.get("reply").and_then(Value::as_object) {
            for field in ["run_id", "call_id", "kind", "status"] {
                if let Some(val) = reply.get(field).and_then(Value::as_str) {
                    summary.insert(field.into(), Value::from(val));
                }
            }
            for field in ["claimed", "accepted", "approved", "replayed"] {
                if let Some(val) = reply.get(field).and_then(Value::as_bool) {
                    summary.insert(field.into(), Value::from(val));
                }
            }
        }
        out.insert("summary".into(), Value::Object(summary));
    }
    Ok(Value::Object(out))
}

fn run_status_map(state: &Value) -> Api<HashMap<&str, &str>> {
    let runs = state["runs"]
        .as_array()
        .ok_or_else(|| ApiError::internal("corrupt agent runs"))?;
    let mut map = HashMap::with_capacity(runs.len());
    for run in runs {
        let id = run["run_id"]
            .as_str()
            .ok_or_else(|| ApiError::internal("corrupt agent run_id"))?;
        let status = run["status"]
            .as_str()
            .ok_or_else(|| ApiError::internal("corrupt agent run status"))?;
        map.insert(id, status);
    }
    Ok(map)
}

fn ensure_agent_version(state: &Value) -> Api<()> {
    if state["version"].as_i64() != Some(1) {
        return Err(ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "unsupported_agent_version",
            "unsupported agent inspection version",
            false,
        ));
    }
    Ok(())
}

pub(crate) async fn list_interrupted_calls(
    State(app): State<Arc<App>>,
    Extension(a): Extension<Access>,
    Extension(l): Extension<Leases>,
    Query(query): Query<ListQuery>,
) -> Api<Json<Value>> {
    if !a.operator {
        return Err(ApiError::forbidden("operator credential required"));
    }
    if !(1..=MAX_LIST_LIMIT).contains(&query.limit) {
        return Err(ApiError::bad_request("limit must be between 1 and 50"));
    }
    let after = query.after.as_deref().filter(|s| !s.is_empty());
    if let Some(cursor) = after {
        if !valid(cursor) {
            return Err(ApiError::bad_request("invalid after cursor"));
        }
    }
    let Some(granted_agents) = a.tenant.granted_agents.as_ref() else {
        return Err(ApiError::new(
            StatusCode::NOT_IMPLEMENTED,
            "discovery_requires_object_grants",
            "Tenant-wide interrupted-call discovery requires REGIONAL_OBJECT_GRANTS; inspect a known agent directly at GET /operator/v1/agent/{name}/evidence.",
            false,
        ));
    };

    let total_granted_agents = granted_agents.len();
    let start = match after {
        Some(cursor) => granted_agents.partition_point(|name| name.as_str() <= cursor),
        None => 0,
    };
    let remaining = &granted_agents[start..];
    let page_len = remaining.len().min(query.limit);
    let page: Vec<String> = remaining[..page_len].to_vec();
    let has_more = remaining.len() > page_len;
    let next_after = if has_more { page.last().cloned() } else { None };
    let tenant = a.tenant.name.clone();

    if page.is_empty() {
        return Ok(Json(json!({
            "tenant": tenant,
            "discovery_mode": "fixed_grants",
            "scanned_agents": 0,
            "total_granted_agents": total_granted_agents,
            "has_more": false,
            "next_after": Value::Null,
            "items": [],
        })));
    }

    work(app, l, move |r| {
        let scanned_agents = page.len();
        let mut items = Vec::new();
        for name in page {
            let object_key = format!("agent/{tenant}/{name}");
            let Some(head) = r
                .inspect_evidence(&object_key)
                .map_err(ApiError::from_runtime)?
            else {
                continue;
            };
            let state = head.state;
            ensure_agent_version(&state)?;
            let calls = state["calls"]
                .as_array()
                .ok_or_else(|| ApiError::internal("corrupt agent calls"))?;
            let interrupted: Vec<&Value> = calls.iter().filter(|c| needs_recovery(c)).collect();
            if interrupted.is_empty() {
                continue;
            }
            let revision = Some(head.revision);
            let runs = run_status_map(&state)?;
            for call in interrupted {
                items.push(redact_call(&name, revision, call, &runs, false)?);
            }
        }
        Ok(json!({
            "tenant": tenant,
            "discovery_mode": "fixed_grants",
            "scanned_agents": scanned_agents,
            "total_granted_agents": total_granted_agents,
            "has_more": has_more,
            "next_after": next_after,
            "items": items,
        }))
    })
    .await
}

pub(crate) async fn agent_evidence(
    State(app): State<Arc<App>>,
    Extension(a): Extension<Access>,
    Extension(l): Extension<Leases>,
    Path(name): Path<String>,
    Query(query): Query<EvidenceQuery>,
) -> Api<Json<Value>> {
    if !a.operator {
        return Err(ApiError::forbidden("operator credential required"));
    }
    let object_key = key(&app, &a, "agent", &name)?;
    if let Some(ref call_id) = query.call_id {
        if !valid_call_id(call_id) {
            return Err(ApiError::bad_request("invalid call_id"));
        }
    }
    let tenant = a.tenant.name.clone();
    let filter_call_id = query.call_id;

    work(app, l, move |r| {
        let head = r
            .inspect_evidence(&object_key)
            .map_err(ApiError::from_runtime)?
            .ok_or_else(|| ApiError::not_found("agent not found"))?;
        let state = head.state;
        ensure_agent_version(&state)?;
        let revision = head.revision;
        let last_transition = head.receipt.as_ref().map(redact_transition).transpose()?;

        let raw_runs = state["runs"]
            .as_array()
            .ok_or_else(|| ApiError::internal("corrupt agent runs"))?;
        let raw_calls = state["calls"]
            .as_array()
            .ok_or_else(|| ApiError::internal("corrupt agent calls"))?;
        let run_statuses = run_status_map(&state)?;

        let mut call_counts: HashMap<&str, usize> = HashMap::new();
        for call in raw_calls {
            if let Some(run_id) = call["run_id"].as_str() {
                *call_counts.entry(run_id).or_default() += 1;
            }
        }
        let mut runs = Vec::with_capacity(raw_runs.len());
        for run in raw_runs {
            let run_id = run["run_id"]
                .as_str()
                .ok_or_else(|| ApiError::internal("corrupt agent run_id"))?;
            let status = run["status"]
                .as_str()
                .ok_or_else(|| ApiError::internal("corrupt agent run status"))?;
            let transcript_entries = run["transcript"].as_array().map_or(0, Vec::len);
            runs.push(json!({
                "run_id": run_id,
                "status": status,
                "transcript_entries": transcript_entries,
                "call_count": call_counts.get(run_id).copied().unwrap_or(0),
            }));
        }

        let mut all_calls = Vec::with_capacity(raw_calls.len());
        for call in raw_calls {
            all_calls.push(redact_call(
                &name,
                Some(revision),
                call,
                &run_statuses,
                true,
            )?);
        }

        let (selected_call, calls, interrupted_calls) = match filter_call_id {
            Some(target) => {
                let found = all_calls
                    .into_iter()
                    .find(|c| c["call_id"].as_str() == Some(target.as_str()))
                    .ok_or_else(|| {
                        ApiError::new(
                            StatusCode::NOT_FOUND,
                            "call_not_found",
                            "call not found on agent",
                            false,
                        )
                    })?;
                let interrupted = if needs_recovery(&found) {
                    vec![found.clone()]
                } else {
                    vec![]
                };
                (found.clone(), vec![found], interrupted)
            }
            None => {
                let interrupted = all_calls
                    .iter()
                    .filter(|c| needs_recovery(c))
                    .cloned()
                    .collect();
                (Value::Null, all_calls, interrupted)
            }
        };

        Ok(json!({
            "tenant": tenant,
            "agent": name,
            "revision": revision,
            "last_confirmed_transition": last_transition,
            "call": selected_call,
            "interrupted_calls": interrupted_calls,
            "calls": calls,
            "runs": runs,
            "wake": {
                "pending_dispatch": head.pending_dispatch,
                "next_alarm": head.next_alarm,
            },
        }))
    })
    .await
}
