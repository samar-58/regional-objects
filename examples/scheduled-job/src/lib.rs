//! Standalone custom Rust object (`job/<tenant>/<name>`) with a durable alarm.
//!
//! Demonstrates registering a partner object from a separate crate and serving
//! it through `regional-server` with explicit public, internal, and alarm-only
//! command boundaries and zero sandbox allocations.
//!
//! Commands (JSON, tagged by `op`, unknown fields rejected):
//! - Public (`admit_public` allowlist):
//!   - `{"op":"schedule","job_id":s,"run_at":t,"payload":any?}` schedules one
//!     pending run (generation + 1) and arms the `job-run-<generation>` alarm.
//!   - `{"op":"cancel","job_id":s}` cancels the scheduled run and its alarm.
//! - Internal-only (denied on public HTTP, allowed via `/internal/v1/.../send`):
//!   - `{"op":"record_note","job_id":s,"note":s}` attaches an audit note.
//! - Alarm-only (denied by both `admit_public` and `admit_external`):
//!   - `{"op":"run","job_id":s,"generation":n}` executes when `run_at` is due.

use regional_runtime::{alarms, hint, Handler, Registry};
use rusqlite::{params, OptionalExtension, Transaction};
use serde::Deserialize;
use serde_json::{json, Value};

pub const KIND: &str = "job";

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Schedule {
        job_id: String,
        run_at: i64,
        #[serde(default)]
        payload: Value,
    },
    Cancel {
        job_id: String,
    },
    RecordNote {
        job_id: String,
        note: String,
    },
    Run {
        job_id: String,
        generation: i64,
    },
}

struct Row {
    generation: i64,
    job_id: String,
    status: String,
    run_at: i64,
    payload: Value,
    runs_completed: i64,
    notes: Vec<String>,
}

pub struct ScheduledJob;

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn alarm_name(generation: i64) -> String {
    format!("job-run-{generation}")
}

fn load(tx: &Transaction<'_>) -> Result<Option<Row>, String> {
    let exists: bool = tx
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='scheduled_job')",
        )
        .and_then(|mut s| s.query_row([], |r| r.get(0)))
        .map_err(err)?;
    if !exists {
        return Ok(None);
    }
    tx.prepare_cached(
        "SELECT generation, job_id, status, run_at, payload, runs_completed, notes
         FROM scheduled_job WHERE id = 1",
    )
    .and_then(|mut s| {
        s.query_row([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, String>(6)?,
            ))
        })
    })
    .optional()
    .map_err(err)?
    .map(
        |(generation, job_id, status, run_at, payload, runs_completed, notes)| {
            Ok(Row {
                generation,
                job_id,
                status,
                run_at,
                payload: serde_json::from_str(&payload).map_err(err)?,
                runs_completed,
                notes: serde_json::from_str(&notes).map_err(err)?,
            })
        },
    )
    .transpose()
}

fn view(r: &Row) -> Value {
    json!({
        "generation": r.generation,
        "job_id": r.job_id,
        "status": r.status,
        "run_at": r.run_at,
        "payload": r.payload,
        "runs_completed": r.runs_completed,
        "notes": r.notes,
    })
}

impl Handler for ScheduledJob {
    fn apply(&self, tx: &Transaction<'_>, command: &Value) -> Result<Value, String> {
        let cmd: Command = serde_json::from_value(command.clone()).map_err(err)?;
        tx.prepare_cached(
            "CREATE TABLE IF NOT EXISTS scheduled_job (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                generation INTEGER NOT NULL,
                job_id TEXT NOT NULL,
                status TEXT NOT NULL,
                run_at INTEGER NOT NULL,
                payload TEXT NOT NULL,
                runs_completed INTEGER NOT NULL,
                notes TEXT NOT NULL
            ) STRICT",
        )
        .and_then(|mut s| s.execute([]))
        .map_err(err)?;
        let current = load(tx)?;
        match cmd {
            Command::Schedule {
                job_id,
                run_at,
                payload,
            } => {
                if job_id.is_empty() || job_id.len() > 128 {
                    return Err("job_id must be 1-128 bytes".into());
                }
                if !(0..=hint::MAX_TIME).contains(&run_at) {
                    return Err("run_at out of range".into());
                }
                if let Some(r) = &current {
                    if r.status == "scheduled" {
                        return Err(format!("job {:?} is already scheduled", r.job_id));
                    }
                }
                let generation = current.as_ref().map_or(1, |r| r.generation + 1);
                let runs_completed = current.as_ref().map_or(0, |r| r.runs_completed);
                tx.prepare_cached(
                    "INSERT INTO scheduled_job VALUES (1, ?1, ?2, 'scheduled', ?3, ?4, ?5, '[]')
                     ON CONFLICT(id) DO UPDATE SET
                       generation = excluded.generation,
                       job_id = excluded.job_id,
                       status = 'scheduled',
                       run_at = excluded.run_at,
                       payload = excluded.payload,
                       runs_completed = excluded.runs_completed,
                       notes = '[]'",
                )
                .and_then(|mut s| {
                    s.execute(params![
                        generation,
                        job_id,
                        run_at,
                        payload.to_string(),
                        runs_completed
                    ])
                })
                .map_err(err)?;
                alarms::schedule(
                    tx,
                    &alarm_name(generation),
                    run_at,
                    &json!({"op": "run", "job_id": job_id, "generation": generation}),
                )?;
                Ok(view(&load(tx)?.expect("just written")))
            }
            Command::Cancel { job_id } => {
                let mut row = current.ok_or("no scheduled job")?;
                if row.job_id != job_id {
                    return Err(format!("unknown job {job_id:?}"));
                }
                if row.status != "scheduled" {
                    return Err(format!("job is {}", row.status));
                }
                tx.prepare_cached("UPDATE scheduled_job SET status = 'cancelled' WHERE id = 1")
                    .and_then(|mut s| s.execute([]))
                    .map_err(err)?;
                alarms::cancel(tx, &alarm_name(row.generation))?;
                row.status = "cancelled".into();
                Ok(view(&row))
            }
            Command::RecordNote { job_id, note } => {
                if note.trim().is_empty() || note.len() > 512 {
                    return Err("note must be 1-512 non-empty bytes".into());
                }
                let mut row = current.ok_or("no scheduled job")?;
                if row.job_id != job_id {
                    return Err(format!("unknown job {job_id:?}"));
                }
                row.notes.push(note);
                let encoded = serde_json::to_string(&row.notes).map_err(err)?;
                tx.prepare_cached("UPDATE scheduled_job SET notes = ?1 WHERE id = 1")
                    .and_then(|mut s| s.execute([encoded]))
                    .map_err(err)?;
                Ok(view(&row))
            }
            Command::Run { job_id, generation } => {
                let mut row = current.ok_or("no scheduled job")?;
                if row.job_id != job_id || row.generation != generation {
                    return Err("stale job run".into());
                }
                if row.status != "scheduled" {
                    return Err(format!("job is {}", row.status));
                }
                row.runs_completed = row
                    .runs_completed
                    .checked_add(1)
                    .ok_or("runs_completed overflow")?;
                row.status = "completed".into();
                tx.prepare_cached(
                    "UPDATE scheduled_job SET status = 'completed', runs_completed = ?1 WHERE id = 1",
                )
                .and_then(|mut s| s.execute([row.runs_completed]))
                .map_err(err)?;
                alarms::cancel(tx, &alarm_name(row.generation))?;
                Ok(view(&row))
            }
        }
    }

    fn inspect(&self, tx: &Transaction<'_>) -> Result<Value, String> {
        Ok(match load(tx)? {
            Some(r) => view(&r),
            None => json!({"status": "empty"}),
        })
    }

    fn admit_external(&self, command: &Value) -> Result<(), String> {
        if command.get("op").and_then(Value::as_str) == Some("run") {
            return Err("run is delivered only by the scheduled alarm".into());
        }
        Ok(())
    }

    fn admit_public(&self, command: &Value) -> Result<(), String> {
        match command.get("op").and_then(Value::as_str) {
            Some("schedule" | "cancel") => Ok(()),
            _ => Err("only schedule and cancel are allowed on public ingress".into()),
        }
    }
}

/// Registry containing `ScheduledJob` under `job` alongside the built-in kinds.
pub fn registry() -> Registry {
    let mut r = Registry::builtin();
    r.register(KIND, ScheduledJob)
        .expect("valid scheduled-job kind");
    r
}

/// Minimal registry serving only `ScheduledJob` (`job/<tenant>/<name>`).
pub fn job_only_registry() -> Registry {
    let mut r = Registry::empty();
    r.register(KIND, ScheduledJob)
        .expect("valid scheduled-job kind");
    r
}
