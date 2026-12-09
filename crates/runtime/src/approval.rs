//! Builtin approval object (`approval/<tenant>/<name>`).
//!
//! Commands (JSON, tagged by `type`, unknown fields rejected):
//! - `{"type":"Request","request_id":s,"expires_at":t,"payload":any?}` opens a
//!   new pending request (generation + 1) and schedules `Expire` at `t`.
//!   Rejected while another request is pending.
//! - `{"type":"Approve","request_id":s,"by":s?}` approves the pending request
//!   and cancels its expiry alarm.
//! - `{"type":"Expire","request_id":s,"generation":n}` expires the matching
//!   pending request. Only the alarm delivers it (at `expires_at`, via
//!   `tick`); `send` refuses it. Stale generations are rejected.
//!
//! Approve and Expire race; whichever commits first decides the outcome and
//! the other is rejected. Inspect returns the current request.

use rusqlite::{params, OptionalExtension, Transaction};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::alarms;
use crate::handler::Handler;

#[derive(Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
enum Command {
    Request {
        request_id: String,
        expires_at: i64,
        #[serde(default)]
        payload: Value,
    },
    Approve {
        request_id: String,
        #[serde(default)]
        by: Option<String>,
    },
    Expire {
        request_id: String,
        generation: i64,
    },
}

struct Row {
    generation: i64,
    request_id: String,
    status: String,
    payload: Value,
    expires_at: i64,
    decided_by: Option<String>,
}

pub struct Approval;

fn e(err: impl std::fmt::Display) -> String {
    err.to_string()
}

fn load(tx: &Transaction<'_>) -> Result<Option<Row>, String> {
    let exists: bool = tx
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='approval')",
        )
        .and_then(|mut s| s.query_row([], |r| r.get(0)))
        .map_err(e)?;
    if !exists {
        return Ok(None);
    }
    tx.prepare_cached(
        "SELECT generation, request_id, status, payload, expires_at, decided_by FROM approval WHERE id = 1",
    )
    .and_then(|mut s| s.query_row(
        [],
        |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, Option<String>>(5)?,
            ))
        },
    ))
    .optional()
    .map_err(e)?
    .map(|(generation, request_id, status, payload, expires_at, decided_by)| {
        Ok(Row {
            generation,
            request_id,
            status,
            payload: serde_json::from_str(&payload).map_err(e)?,
            expires_at,
            decided_by,
        })
    })
    .transpose()
}

fn view(r: &Row) -> Value {
    json!({
        "generation": r.generation,
        "request_id": r.request_id,
        "status": r.status,
        "payload": r.payload,
        "expires_at": r.expires_at,
        "decided_by": r.decided_by,
    })
}

fn alarm_name(generation: i64) -> String {
    format!("approval-expire-{generation}")
}

fn decide(
    tx: &Transaction<'_>,
    row: &mut Row,
    status: &str,
    by: Option<String>,
) -> Result<(), String> {
    tx.prepare_cached("UPDATE approval SET status = ?1, decided_by = ?2 WHERE id = 1")
        .and_then(|mut s| s.execute(params![status, by]))
        .map_err(e)?;
    alarms::cancel(tx, &alarm_name(row.generation))?;
    row.status = status.into();
    row.decided_by = by;
    Ok(())
}

impl Handler for Approval {
    fn apply(&self, tx: &Transaction<'_>, command: &Value) -> Result<Value, String> {
        let cmd: Command = serde_json::from_value(command.clone()).map_err(e)?;
        tx.prepare_cached(
            "CREATE TABLE IF NOT EXISTS approval (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                generation INTEGER NOT NULL,
                request_id TEXT NOT NULL,
                status TEXT NOT NULL,
                payload TEXT NOT NULL,
                expires_at INTEGER NOT NULL,
                decided_by TEXT
            ) STRICT",
        )
        .and_then(|mut s| s.execute([]))
        .map_err(e)?;
        let current = load(tx)?;
        match cmd {
            Command::Request {
                request_id,
                expires_at,
                payload,
            } => {
                if request_id.is_empty() || request_id.len() > 128 {
                    return Err("request_id must be 1-128 bytes".into());
                }
                if let Some(r) = &current {
                    if r.status == "pending" {
                        return Err(format!("request {:?} is already pending", r.request_id));
                    }
                }
                let generation = current.as_ref().map_or(1, |r| r.generation + 1);
                tx.prepare_cached(
                    "INSERT INTO approval VALUES (1, ?1, ?2, 'pending', ?3, ?4, NULL)
                     ON CONFLICT(id) DO UPDATE SET generation = excluded.generation,
                       request_id = excluded.request_id, status = 'pending',
                       payload = excluded.payload, expires_at = excluded.expires_at,
                       decided_by = NULL",
                )
                .and_then(|mut s| {
                    s.execute(params![
                        generation,
                        request_id,
                        payload.to_string(),
                        expires_at
                    ])
                })
                .map_err(e)?;
                alarms::schedule(
                    tx,
                    &alarm_name(generation),
                    expires_at,
                    &json!({"type": "Expire", "request_id": request_id, "generation": generation}),
                )?;
                Ok(view(&load(tx)?.expect("just written")))
            }
            Command::Approve { request_id, by } => {
                let mut r = current.ok_or("no request")?;
                if r.request_id != request_id {
                    return Err(format!("unknown request {request_id:?}"));
                }
                if r.status != "pending" {
                    return Err(format!("request is {}", r.status));
                }
                decide(tx, &mut r, "approved", by)?;
                Ok(view(&r))
            }
            Command::Expire {
                request_id,
                generation,
            } => {
                let mut r = current.ok_or("no request")?;
                if r.request_id != request_id || r.generation != generation {
                    return Err("stale expiry".into());
                }
                if r.status != "pending" {
                    return Err(format!("request is {}", r.status));
                }
                decide(tx, &mut r, "expired", None)?;
                Ok(view(&r))
            }
        }
    }

    fn admit_external(&self, command: &Value) -> Result<(), String> {
        if command.get("type").and_then(Value::as_str) == Some("Expire") {
            return Err("Expire is delivered only by the expiry alarm".into());
        }
        Ok(())
    }

    fn admit_public(&self, command: &Value) -> Result<(), String> {
        match command.get("type").and_then(Value::as_str) {
            Some("Request" | "Approve") => Ok(()),
            _ => Err("only Request and Approve are allowed on public ingress".into()),
        }
    }

    fn inspect(&self, tx: &Transaction<'_>) -> Result<Value, String> {
        Ok(match load(tx)? {
            Some(r) => view(&r),
            None => json!({"status": "empty"}),
        })
    }
}
