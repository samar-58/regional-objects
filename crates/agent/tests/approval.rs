use regional_agent::{apply, inspect, is_internal};
use rusqlite::{Connection, TransactionBehavior};
use serde_json::{json, Value};

fn try_send(db: &mut Connection, v: Value) -> Result<Value, String> {
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let res = apply(&tx, &v);
    if res.is_ok() {
        tx.commit().unwrap();
    }
    res
}
fn send(db: &mut Connection, v: Value) -> Value {
    try_send(db, v).unwrap()
}
fn state(db: &mut Connection) -> Value {
    inspect(&db.transaction().unwrap()).unwrap()
}
fn storage_version(db: &Connection) -> i64 {
    db.query_row("SELECT version FROM regional_agent", [], |r| r.get(0))
        .unwrap()
}
fn ask(tools: Value) -> Value {
    json!({"op":"model_result","call_id":"r:1","text":"deploy?","tools":tools})
}
fn decide(id: &str, approved: bool) -> Value {
    json!({"op":"decide_approval","call_id":id,"approved":approved})
}
fn approval() -> Value {
    json!({"op":"request_approval","prompt":"Deploy v2 to production?"})
}
fn parked(db: &mut Connection) {
    send(db, json!({"op":"start","run_id":"r","prompt":"deploy"}));
    send(db, json!({"op":"claim","call_id":"r:1"}));
    assert_eq!(send(db, ask(json!([approval()])))["accepted"], true);
}

#[test]
fn approval_parks_until_decided_then_continues() {
    let mut db = Connection::open_in_memory().unwrap();
    parked(&mut db);
    let s = state(&mut db);
    assert_eq!(s["runs"][0]["status"], "active");
    assert_eq!(s["calls"][1]["kind"], "approval");
    assert_eq!(s["calls"][1]["status"], "awaiting");
    assert_eq!(s["calls"][1]["tool"], approval());
    assert_eq!(storage_version(&db), 3);
    // Never claimable while parked.
    assert_eq!(
        send(&mut db, json!({"op":"claim","call_id":"r:2"})),
        json!({"claimed":false})
    );
    let d = decide("r:2", true);
    assert!(!is_internal(&d));
    assert_eq!(
        send(&mut db, d.clone()),
        json!({"accepted":true,"status":"completed","approved":true})
    );
    // Duplicate decisions are idempotent, opposite decisions conflict.
    assert_eq!(send(&mut db, d)["accepted"], false);
    assert!(try_send(&mut db, decide("r:2", false))
        .unwrap_err()
        .contains("conflict"));
    let s = state(&mut db);
    assert_eq!(
        s["runs"][0]["transcript"][2],
        json!({"role":"tool","call_id":"r:2","result":{"approved":true}})
    );
    assert_eq!(s["calls"][2]["kind"], "model");
    assert_eq!(s["calls"][2]["status"], "pending");
    let claim = send(&mut db, json!({"op":"claim","call_id":"r:3"}));
    assert_eq!(claim["transcript"].as_array().unwrap().len(), 3);
    send(
        &mut db,
        json!({"op":"model_result","call_id":"r:3","text":"deployed","tools":[]}),
    );
    assert_eq!(state(&mut db)["runs"][0]["status"], "completed");
    assert_eq!(storage_version(&db), 3);
}

#[test]
fn decline_is_terminal() {
    let mut db = Connection::open_in_memory().unwrap();
    parked(&mut db);
    assert_eq!(send(&mut db, decide("r:2", false))["accepted"], true);
    let s = state(&mut db);
    assert_eq!(s["runs"][0]["status"], "completed");
    assert_eq!(s["calls"].as_array().unwrap().len(), 2);
    assert_eq!(s["calls"][1]["result"], json!({"approved":false}));
    assert!(try_send(&mut db, decide("r:2", true)).is_err());
    assert_eq!(send(&mut db, decide("r:2", false))["accepted"], false);
    // A later run can start because the declined one is terminal.
    send(&mut db, json!({"op":"start","run_id":"s","prompt":"next"}));
}

#[test]
fn cancellation_wins_against_late_decision() {
    let mut db = Connection::open_in_memory().unwrap();
    parked(&mut db);
    assert_eq!(
        send(&mut db, json!({"op":"cancel","run_id":"r"}))["status"],
        "cancelled"
    );
    assert_eq!(
        send(&mut db, decide("r:2", true)),
        json!({"accepted":false,"status":"cancelled"})
    );
    let s = state(&mut db);
    assert_eq!(s["calls"][1]["status"], "cancelled");
    assert_eq!(s["calls"].as_array().unwrap().len(), 2);
    assert_eq!(s["runs"][0]["transcript"].as_array().unwrap().len(), 2);
}

#[test]
fn batches_and_premature_decisions_are_validated() {
    let mut db = Connection::open_in_memory().unwrap();
    send(
        &mut db,
        json!({"op":"start","run_id":"r","prompt":"deploy"}),
    );
    send(&mut db, json!({"op":"claim","call_id":"r:1"}));
    let write = json!({"op":"write_file","path":"plan","content":"v2"});
    for tools in [
        json!([approval(), write.clone()]),
        json!([approval(), approval()]),
        json!([{"op":"request_approval","prompt":" "}]),
        json!([{"op":"request_approval","prompt":"a".repeat(4097)}]),
        json!([{"op":"request_approval"}]),
    ] {
        assert!(try_send(&mut db, ask(tools)).is_err());
    }
    // Nothing was recorded by rejected batches; the old format is retained.
    assert_eq!(state(&mut db)["calls"].as_array().unwrap().len(), 1);
    assert_eq!(storage_version(&db), 2);
    // Preceding intents run first; the decision waits for them.
    send(&mut db, ask(json!([write, approval()])));
    assert!(try_send(&mut db, decide("r:3", true))
        .unwrap_err()
        .contains("not parked"));
    assert!(try_send(&mut db, decide("r:1", true)).is_err());
    assert!(try_send(&mut db, decide("r:2", true)).is_err());
    assert_eq!(
        send(&mut db, json!({"op":"claim","call_id":"r:2"}))["kind"],
        "tool"
    );
    // Finishing the tool does not enqueue a model call past the parked approval.
    let s = state(&mut db);
    assert_eq!(s["calls"].as_array().unwrap().len(), 3);
    assert_eq!(s["calls"][2]["status"], "awaiting");
    assert_eq!(send(&mut db, decide("r:3", true))["accepted"], true);
    assert_eq!(state(&mut db)["calls"][3]["status"], "pending");
}

#[test]
fn agents_without_approval_keep_storage_version_2() {
    let mut db = Connection::open_in_memory().unwrap();
    send(&mut db, json!({"op":"start","run_id":"r","prompt":"x"}));
    send(&mut db, json!({"op":"claim","call_id":"r:1"}));
    send(&mut db, ask(json!([{"op":"read_file","path":"a"}])));
    send(&mut db, json!({"op":"claim","call_id":"r:2"}));
    assert_eq!(storage_version(&db), 2);
    // A version 3 record is readable by the current handler and fenced against
    // version 2 readers, whose load accepts only 1 and 2.
    let mut fenced = Connection::open_in_memory().unwrap();
    parked(&mut fenced);
    assert_eq!(storage_version(&fenced), 3);
    fenced
        .execute("UPDATE regional_agent SET version=99", [])
        .unwrap();
    assert!(inspect(&fenced.transaction().unwrap()).is_err());
}

#[test]
fn external_batch_parks_and_finishes_without_contacting_a_model() {
    let mut db = Connection::open_in_memory().unwrap();
    let batch = json!({"op":"run_tools","run_id":"r","tools":[approval()]});
    assert_eq!(send(&mut db, batch.clone())["status"], "active");
    assert_eq!(storage_version(&db), 4);
    assert!(try_send(&mut db, json!({"op":"start","run_id":"r","prompt":""})).is_err());
    assert!(try_send(
        &mut db,
        json!({"op":"run_tools","run_id":"r","tools":[{"op":"exec","command":"pwd"}]})
    )
    .is_err());
    send(&mut db, decide("r:1", true));
    assert_eq!(send(&mut db, batch)["status"], "completed");
    assert_eq!(state(&mut db)["calls"].as_array().unwrap().len(), 1);
}

#[test]
fn run_view_exposes_question_only_while_a_decision_is_actionable() {
    let mut db = Connection::open_in_memory().unwrap();
    let view = |db: &mut Connection| {
        regional_agent::inspect_run(&db.transaction().unwrap(), "batch")
            .unwrap()
            .unwrap()
    };
    send(
        &mut db,
        json!({"op":"run_tools","run_id":"batch","tools":[
        {"op":"write_file","path":"note","content":"draft"},
        {"op":"request_approval","prompt":"Publish this draft?"}]}),
    );
    assert!(view(&mut db).get("pending_approval").is_none());
    assert!(try_send(&mut db, decide("batch:2", true)).is_err());
    send(&mut db, json!({"op":"claim","call_id":"batch:1"}));
    assert_eq!(
        view(&mut db)["pending_approval"],
        json!({"call_id":"batch:2","prompt":"Publish this draft?"})
    );
    send(&mut db, decide("batch:2", false));
    assert!(view(&mut db).get("pending_approval").is_none());
}
