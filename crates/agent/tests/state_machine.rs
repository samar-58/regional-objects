use regional_agent::{apply, inspect, is_internal};
use rusqlite::{Connection, TransactionBehavior};
use serde_json::{json, Value};
use std::{
    sync::{Arc, Barrier},
    thread,
};
use tempfile::tempdir;

fn send(db: &mut Connection, v: Value) -> Value {
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let res = apply(&tx, &v).unwrap();
    tx.commit().unwrap();
    res
}
fn state(db: &mut Connection) -> Value {
    inspect(&db.transaction().unwrap()).unwrap()
}
fn start(db: &mut Connection) {
    send(db, json!({"op":"start","run_id":"r","prompt":"work"}));
}
fn claim(id: &str) -> Value {
    json!({"op":"claim","call_id":id})
}
fn answer(tools: Value) -> Value {
    json!({"op":"model_result","call_id":"r:1","text":"ok","tools":tools})
}

#[test]
fn committed_claim_survives_lost_reply_and_concurrent_takeover() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("agent.db");
    start(&mut Connection::open(&path).unwrap());
    let gate = Arc::new(Barrier::new(2));
    let racers: Vec<_> = (0..2)
        .map(|_| {
            let gate = gate.clone();
            let path = path.clone();
            thread::spawn(move || {
                let mut db = Connection::open(path).unwrap();
                gate.wait();
                send(&mut db, claim("r:1"))["claimed"] == true
            })
        })
        .collect();
    assert_eq!(
        racers
            .into_iter()
            .map(|t| t.join().unwrap() as u8)
            .sum::<u8>(),
        1
    );
    let mut db = Connection::open(&path).unwrap();
    assert_eq!(send(&mut db, claim("r:1")), json!({"claimed":false}));
    send(&mut db, json!({"op":"mark_unknown","call_id":"r:1"}));
    assert_eq!(send(&mut db, answer(json!([])))["accepted"], false);
    let resolve = json!({"op":"resolve","call_id":"r:1","actor":"operator","reason":"confirmed upstream","text":"confirmed","tools":[]});
    assert!(is_internal(&resolve));
    assert_eq!(send(&mut db, resolve.clone())["accepted"], true);
    assert_eq!(send(&mut db, resolve)["accepted"], false);
    let final_state = state(&mut db);
    assert_eq!(final_state["runs"][0]["status"], "completed");
    assert_eq!(final_state["calls"][0]["resolution"]["actor"], "operator");
    assert_eq!(
        final_state["runs"][0]["transcript"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn cancelling_from_another_connection_suppresses_later_tool() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("agent.db");
    let mut db = Connection::open(&path).unwrap();
    start(&mut db);
    send(&mut db, claim("r:1"));
    let reply = answer(
        json!([{"op":"write_file","path":"docs/a","content":"hello"},{"op":"delete_file","path":"docs/a"}]),
    );
    assert_eq!(send(&mut db, reply.clone())["accepted"], true);
    assert_eq!(send(&mut db, reply)["accepted"], false);
    assert_eq!(send(&mut db, claim("r:3"))["claimed"], false);
    {
        let tx = db.transaction().unwrap();
        apply(&tx, &claim("r:2")).unwrap();
        assert_eq!(inspect(&tx).unwrap()["files"]["docs/a"], "hello");
    }
    assert_eq!(state(&mut db)["files"], json!({}));
    assert_eq!(state(&mut db)["calls"][1]["status"], "pending");
    assert_eq!(send(&mut db, claim("r:2"))["kind"], "tool");
    send(
        &mut Connection::open(path).unwrap(),
        json!({"op":"cancel","run_id":"r"}),
    );
    assert_eq!(send(&mut db, claim("r:3"))["claimed"], false);
    assert_eq!(state(&mut db)["files"]["docs/a"], "hello");
}

#[test]
fn strict_validation_isolation_and_versions() {
    let mut db = Connection::open_in_memory().unwrap();
    let mut other = Connection::open_in_memory().unwrap();
    assert_eq!(
        state(&mut other),
        json!({"version":1,"runs":[],"calls":[],"files":{}})
    );
    assert_eq!(
        other
            .query_row("SELECT count(*) FROM sqlite_schema", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    start(&mut db);
    send(&mut db, claim("r:1"));
    for cmd in [
        answer(json!([{"op":"read_file","path":"../secret"}])),
        answer(json!([{"op":"read_file","path":"a","tenant":"other"}])),
        answer(json!([{"op":"read_file","path":12}])),
        answer(json!([{"op":"read_url","path":"a"}])),
        answer(json!([{"op":"write_file","path":"a","content":"a".repeat(4097)}])),
        json!({"op":"start","run_id":"r","prompt":"changed"}),
        json!({"op":"cancel","run_id":"r","other":true}),
    ] {
        let tx = db.transaction().unwrap();
        assert!(apply(&tx, &cmd).is_err());
        tx.commit().unwrap();
    }
    assert_eq!(state(&mut db)["calls"].as_array().unwrap().len(), 1);
    assert!(is_internal(&json!({"op":"new_privileged_op"})));
    assert!(!is_internal(&json!({"op":"start"})));
    start(&mut other);
    assert_eq!(state(&mut other)["calls"][0]["status"], "pending");
    assert_eq!(state(&mut db)["version"], 1);
    let storage_version: i64 = db
        .query_row("SELECT version FROM regional_agent", [], |row| row.get(0))
        .unwrap();
    assert_eq!(storage_version, 2);
    db.execute("UPDATE regional_agent SET version=99", [])
        .unwrap();
    let tx = db.transaction().unwrap();
    assert!(inspect(&tx).is_err());
    assert!(apply(&tx, &claim("r:1")).is_err());
}

#[test]
fn sandbox_uncertainty_resolution_and_followup_order() {
    let mut db = Connection::open_in_memory().unwrap();
    start(&mut db);
    send(&mut db, claim("r:1"));
    send(
        &mut db,
        answer(json!([{"op":"exec","command":"job"},{"op":"read_file","path":"absent"}])),
    );
    assert_eq!(
        send(&mut db, claim("r:2")),
        json!({"claimed":true,"kind":"sandbox","call_id":"r:2","run_id":"r","command":"job"})
    );
    send(&mut db, json!({"op":"mark_unknown","call_id":"r:2"}));
    assert_eq!(send(&mut db, claim("r:2"))["claimed"], false);
    assert_eq!(send(&mut db, claim("r:3"))["claimed"], false);
    let late = json!({"op":"sandbox_result","call_id":"r:2","exit_code":7,"text":"failed"});
    assert_eq!(send(&mut db, late.clone())["accepted"], false);
    let resolve = json!({"op":"resolve_sandbox","call_id":"r:2","exit_code":7,"text":"failed","actor":"operator","reason":"provider log"});
    assert_eq!(send(&mut db, resolve)["accepted"], true);
    assert_eq!(send(&mut db, late)["accepted"], false);
    assert_eq!(
        send(&mut db, claim("r:3"))["result"]["error"],
        "missing_file"
    );
    let next = send(&mut db, claim("r:4"));
    assert_eq!(next["transcript"][2]["result"]["exit_code"], 7);
    send(&mut db, json!({"op":"cancel","run_id":"r"}));
    assert_eq!(
        send(
            &mut db,
            json!({"op":"model_result","call_id":"r:4","text":"late","tools":[]})
        )["accepted"],
        false
    );
    send(
        &mut db,
        json!({"op":"resolve","call_id":"r:4","actor":"operator","reason":"review","text":"confirmed","tools":[]}),
    );
    let s = state(&mut db);
    assert_eq!(s["runs"][0]["status"], "cancelled");
    assert_eq!(s["runs"][0]["transcript"], next["transcript"]);
}

#[test]
fn sandbox_completion_then_cancellation_of_a_second_sandbox() {
    let mut db = Connection::open_in_memory().unwrap();
    start(&mut db);
    send(&mut db, claim("r:1"));
    send(
        &mut db,
        answer(json!([{"op":"exec","command":"first"},{"op":"exec","command":"second"}])),
    );
    send(&mut db, claim("r:2"));
    let result = json!({"op":"sandbox_result","call_id":"r:2","exit_code":0,"text":"finished"});
    assert_eq!(send(&mut db, result.clone())["accepted"], true);
    assert_eq!(send(&mut db, result)["accepted"], false);
    send(&mut db, claim("r:3"));
    send(&mut db, json!({"op":"cancel","run_id":"r"}));
    let transcript = state(&mut db)["runs"][0]["transcript"].clone();
    assert_eq!(
        send(
            &mut db,
            json!({"op":"sandbox_result","call_id":"r:3","exit_code":0,"text":"late"})
        )["accepted"],
        false
    );
    send(
        &mut db,
        json!({"op":"resolve_sandbox","call_id":"r:3","exit_code":0,"text":"finished","actor":"operator","reason":"provider receipt"}),
    );
    let s = state(&mut db);
    assert_eq!(s["runs"][0]["transcript"], transcript);
    assert_eq!(s["calls"].as_array().unwrap().len(), 3);
    assert_eq!(s["calls"][2]["resolution"]["actor"], "operator");
}

fn cleanup_ready(db: &mut Connection) -> bool {
    regional_agent::has_pending_cleanup(&db.transaction().unwrap()).unwrap()
}

#[test]
fn sandbox_lifecycle_is_conditional_and_cleanup_survives_reopen() {
    for terminal in ["sandbox_result", "cancel", "operator_mark_unknown"] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("agent.db");
        let mut db = Connection::open(&path).unwrap();
        start(&mut db);
        send(&mut db, claim("r:1"));
        send(&mut db, answer(json!([{"op":"exec","command":"work"}])));
        let plan = json!({"op":"sandbox_plan","call_id":"r:2","execution":{"tenant":"t","name":"ro-0123456789abcdef0123456789abcdef"}});
        let attempt = json!({"op":"sandbox_submit_attempt","call_id":"r:2","sandbox_id":"s"});
        let handle = json!({"op":"sandbox_handle","call_id":"r:2","command_id":"c"});
        let cleaned = json!({"op":"sandbox_cleaned","call_id":"r:2"});
        assert_eq!(send(&mut db, plan.clone())["accepted"], false);
        send(&mut db, claim("r:2"));
        assert_eq!(send(&mut db, attempt.clone())["accepted"], false);
        assert_eq!(send(&mut db, plan.clone())["accepted"], true);
        assert_eq!(send(&mut db, plan)["replayed"], true);
        assert_eq!(send(&mut db, handle.clone())["accepted"], false);
        assert_eq!(send(&mut db, attempt.clone())["accepted"], true);
        assert_eq!(send(&mut db, attempt)["replayed"], true);
        assert_eq!(send(&mut db, cleaned.clone())["accepted"], false);
        assert!(!cleanup_ready(&mut db));
        if terminal == "sandbox_result" {
            send(&mut db, handle.clone());
            send(
                &mut db,
                json!({"op":terminal,"call_id":"r:2","text":"done","exit_code":0}),
            );
        } else {
            if terminal == "cancel" {
                send(&mut db, json!({"op":terminal,"run_id":"r"}));
            } else {
                send(
                    &mut db,
                    json!({"op":terminal,"call_id":"r:2","actor":"a","reason":"timeout"}),
                );
                assert_eq!(
                    send(
                        &mut db,
                        json!({"op":terminal,"call_id":"r:2","actor":"b","reason":"override"})
                    )["accepted"],
                    false
                );
            }
            assert_eq!(send(&mut db, handle.clone())["accepted"], true);
            assert_eq!(state(&mut db)["calls"][1]["status"], "unknown");
            if terminal == "operator_mark_unknown" {
                send(
                    &mut db,
                    json!({"op":"resolve_sandbox","call_id":"r:2","actor":"b","reason":"receipt","text":"done","exit_code":0}),
                );
                let call = &state(&mut db)["calls"][1];
                assert_eq!(
                    call["unknown_audit"],
                    json!({"actor":"a","reason":"timeout"})
                );
                assert_eq!(call["resolution"], json!({"actor":"b","reason":"receipt"}));
            }
        }
        drop(db);
        let mut db = Connection::open(&path).unwrap();
        assert!(cleanup_ready(&mut db));
        assert_eq!(send(&mut db, handle)["replayed"], true);
        assert!(apply(
            &db.transaction().unwrap(),
            &json!({"op":"sandbox_handle","call_id":"r:2","command_id":"different"})
        )
        .is_err());
        assert_eq!(send(&mut db, cleaned.clone())["accepted"], true);
        assert_eq!(send(&mut db, cleaned)["replayed"], true);
        assert!(!cleanup_ready(&mut db));
    }
}

#[test]
fn legacy_claim_can_plan_and_cancel_before_submission() {
    let mut db = Connection::open_in_memory().unwrap();
    start(&mut db);
    send(&mut db, claim("r:1"));
    send(&mut db, answer(json!([{"op":"exec","command":"work"}])));
    send(&mut db, claim("r:2"));
    db.execute_batch("DROP TABLE regional_agent_cleanup_ready; UPDATE regional_agent SET body=json_remove(body,'$.calls[0].cleanup_pending','$.calls[1].cleanup_pending')").unwrap();
    assert!(!cleanup_ready(&mut db));
    let mut plan = json!({"op":"sandbox_plan","call_id":"r:2","execution":{"tenant":"t","name":"ro-0123456789abcdef0123456789abcdef"}});
    plan["execution"]["token"] = json!("sensitive");
    assert!(apply(&db.transaction().unwrap(), &plan).is_err());
    plan["execution"].as_object_mut().unwrap().remove("token");
    send(&mut db, plan);
    send(&mut db, json!({"op":"cancel","run_id":"r"}));
    assert!(cleanup_ready(&mut db));
    assert_eq!(
        send(
            &mut db,
            json!({"op":"sandbox_submit_attempt","call_id":"r:2","sandbox_id":"s"})
        )["accepted"],
        false
    );
    send(&mut db, json!({"op":"sandbox_cleaned","call_id":"r:2"}));
    assert!(!cleanup_ready(&mut db));
    assert_eq!(state(&mut db)["runs"][0]["status"], "cancelled");
}

#[test]
fn archive_preserves_uncertainty_cleanup_and_provider_identity() {
    let mut db = Connection::open_in_memory().unwrap();
    let plan = |id: &str| json!({"op":"sandbox_plan","call_id":id,"execution":{"tenant":"a","name":"reserved"}});
    let exec =
        |id: &str| json!({"op":"run_tools","run_id":id,"tools":[{"op":"exec","command":"hello"}]});
    send(&mut db, exec("clean"));
    send(&mut db, claim("clean:1"));
    send(&mut db, plan("clean:1"));
    send(
        &mut db,
        json!({"op":"sandbox_result","call_id":"clean:1","exit_code":0,"text":"ok"}),
    );
    start(&mut db);
    send(&mut db, claim("r:1"));
    send(&mut db, json!({"op":"cancel","run_id":"r"}));
    for i in 0..35 {
        let run = format!("file{i}");
        send(
            &mut db,
            json!({"op":"run_tools","run_id":run,"tools":[{"op":"read_file","path":"a"}]}),
        );
        send(&mut db, claim(&format!("{run}:1")));
    }
    let inspect_one = |db: &mut Connection, id: &str| {
        regional_agent::inspect_run(&db.transaction().unwrap(), id)
            .unwrap()
            .unwrap()
    };
    assert_eq!(inspect_one(&mut db, "clean")["archived"], false);
    assert_eq!(inspect_one(&mut db, "r")["calls"][0]["status"], "unknown");
    assert_eq!(
        inspect_one(&mut db, "file0"),
        json!({"run_id":"file0","status":"completed","archived":true,"calls":[]})
    );
    send(&mut db, json!({"op":"sandbox_cleaned","call_id":"clean:1"}));
    send(&mut db, exec("another"));
    send(&mut db, claim("another:1"));
    assert_eq!(inspect_one(&mut db, "clean")["archived"], true);
    let tx = db.transaction().unwrap();
    assert_eq!(
        apply(&tx, &plan("another:1")).unwrap_err(),
        "execution identity already in use"
    );
}

#[test]
fn archive_and_format_fence_roll_back_with_the_new_run() {
    let mut db = Connection::open_in_memory().unwrap();
    let start = |n| json!({"op":"start","run_id":format!("r{n}"),"prompt":"work"});
    for n in 0..32 {
        send(&mut db, start(n));
        send(&mut db, json!({"op":"cancel","run_id":format!("r{n}")}));
    }
    {
        let tx = db.transaction().unwrap();
        apply(&tx, &start(32)).unwrap();
        assert_eq!(
            regional_agent::inspect_run(&tx, "r0").unwrap().unwrap()["archived"],
            true
        );
        tx.rollback().unwrap();
    }
    let version = |db: &Connection| {
        db.query_row("SELECT version FROM regional_agent", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    };
    assert_eq!(version(&db), 2);
    assert!(state(&mut db).get("archived_runs").is_none());
    send(&mut db, start(32));
    assert_eq!(version(&db), 5);
    assert_eq!(state(&mut db)["archived_runs"], 1);
}

#[test]
fn github_external_calls_dispatch_once_in_order_and_finish_without_a_model() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("agent.db");
    let mut db = Connection::open(&path).unwrap();
    let tools = json!([
        {"op":"github_read_file","path":"docs/a"},
        {"op":"github_checks","sha":"0123456789abcdef0123456789abcdef01234567"},
        {"op":"github_create_branch"},
        {"op":"github_write_file","path":"docs/a","content":"new","message":"Update docs"},
        {"op":"github_open_pr","title":"Update docs","body":""}
    ]);
    let run = json!({"op":"run_tools","run_id":"r","tools":tools});
    assert!(!is_internal(&run));
    send(&mut db, run.clone());
    assert_eq!(send(&mut db, claim("r:2")), json!({"claimed":false}));
    for (i, tool) in tools.as_array().unwrap().iter().enumerate() {
        let id = format!("r:{}", i + 1);
        let report = json!({"op":"github_result","call_id":id,"result":{"index":i}});
        assert!(is_internal(&report));
        assert_eq!(send(&mut db, report.clone())["status"], "pending");
        assert_eq!(
            send(&mut db, claim(&id)),
            json!({"claimed":true,"kind":"github","run_id":"r","call_id":id,"tool":tool})
        );
        db = Connection::open(&path).unwrap();
        assert_eq!(send(&mut db, claim(&id)), json!({"claimed":false}));
        assert_eq!(send(&mut db, report.clone())["accepted"], true);
        assert_eq!(send(&mut db, report)["accepted"], false);
    }
    let snapshot = state(&mut db);
    assert_eq!(snapshot["calls"].as_array().unwrap().len(), 5);
    assert_eq!(
        snapshot["runs"][0]["transcript"].as_array().unwrap().len(),
        6
    );
    assert_eq!(snapshot["files"], json!({}));
    assert_eq!(send(&mut db, run)["status"], "completed");

    for n in 0..32 {
        let id = format!("next-{n}");
        send(&mut db, json!({"op":"start","run_id":id,"prompt":"work"}));
        send(&mut db, json!({"op":"cancel","run_id":id}));
    }
    assert_eq!(state(&mut db)["archived_runs"], 1);
    let version: i64 = db
        .query_row("SELECT version FROM regional_agent", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 6);
}

#[test]
fn github_results_and_audited_resolutions_are_fenced_by_call_and_run_status() {
    let mut db = Connection::open_in_memory().unwrap();
    start(&mut db);
    send(&mut db, claim("r:1"));
    let report = json!({"op":"github_result","call_id":"r:2","result":{"ok":true}});
    let resolve = json!({"op":"resolve_github","call_id":"r:2","actor":"ops","reason":"confirmed","result":{"branch":"observed"}});
    assert!(is_internal(&resolve));
    let mut wrong_kind = report.clone();
    wrong_kind["call_id"] = json!("r:1");
    assert!(apply(&db.transaction().unwrap(), &wrong_kind).is_err());
    send(
        &mut db,
        answer(
            json!([{"op":"github_create_branch"},{"op":"github_open_pr","title":"Docs","body":""}]),
        ),
    );
    send(&mut db, claim("r:2"));
    assert_eq!(send(&mut db, resolve.clone())["status"], "started");
    send(
        &mut db,
        json!({"op":"operator_mark_unknown","call_id":"r:2","actor":"reviewer","reason":"lost reply"}),
    );
    assert_eq!(send(&mut db, report)["status"], "unknown");
    assert_eq!(send(&mut db, claim("r:2")), json!({"claimed":false}));
    assert_eq!(send(&mut db, claim("r:3")), json!({"claimed":false}));
    assert_eq!(send(&mut db, resolve.clone())["accepted"], true);
    assert_eq!(send(&mut db, resolve)["accepted"], false);
    send(&mut db, claim("r:3"));
    send(
        &mut db,
        json!({"op":"github_result","call_id":"r:3","result":[1,true,null]}),
    );
    let continuation = send(&mut db, claim("r:4"));
    assert_eq!(
        continuation["transcript"][2]["result"],
        json!({"branch":"observed"})
    );
    assert_eq!(
        continuation["transcript"][3]["result"],
        json!([1, true, null])
    );
    let snapshot = state(&mut db);
    assert_eq!(snapshot["calls"][1]["unknown_audit"]["actor"], "reviewer");
    assert_eq!(snapshot["calls"][1]["resolution"]["actor"], "ops");
    assert!(!regional_agent::has_pending_cleanup(&db.transaction().unwrap()).unwrap());

    send(&mut db, json!({"op":"cancel","run_id":"r"}));
    send(
        &mut db,
        json!({"op":"run_tools","run_id":"cancel","tools":[{"op":"github_create_branch"},{"op":"github_create_branch"}]}),
    );
    send(&mut db, claim("cancel:1"));
    send(&mut db, json!({"op":"cancel","run_id":"cancel"}));
    assert_eq!(
        send(
            &mut db,
            json!({"op":"github_result","call_id":"cancel:1","result":true})
        )["status"],
        "unknown"
    );
    assert_eq!(send(&mut db, claim("cancel:2")), json!({"claimed":false}));
    assert_eq!(
        send(
            &mut db,
            json!({"op":"resolve_github","call_id":"cancel:1","actor":"ops","reason":"verified","result":true})
        )["accepted"],
        true
    );
    let snapshot = state(&mut db);
    assert_eq!(snapshot["runs"][1]["status"], "cancelled");
    assert_eq!(
        snapshot["runs"][1]["transcript"].as_array().unwrap().len(),
        1
    );
    assert_eq!(snapshot["calls"][4]["result"], true);
    assert_eq!(snapshot["calls"][5]["status"], "cancelled");
}

#[test]
fn github_validates_intent_fields_and_bounds_results_before_recording_them() {
    let mut db = Connection::open_in_memory().unwrap();
    for tool in [
        json!({"op":"github_read_file","path":"../private"}),
        json!({"op":"github_read_file","path":"dir/.git/config"}),
        json!({"op":"github_write_file","path":".GitHub/WorkFlows/test.yml","message":"edit","content":"abc"}),
        json!({"op":"github_checks","sha":"main"}),
        json!({"op":"github_create_branch","branch":"override"}),
        json!({"op":"github_write_file","path":"docs/a","content":"", "message":" "}),
        json!({"op":"github_write_file","path":"docs/a","content":"x".repeat(4097),"message":"ok"}),
        json!({"op":"github_open_pr","title":"x".repeat(257),"body":""}),
        json!({"op":"github_open_pr","title":"Docs","body":"x".repeat(4097)}),
    ] {
        let cmd = json!({"op":"run_tools","run_id":"r","tools":[tool]});
        assert!(apply(&db.transaction().unwrap(), &cmd).is_err(), "{cmd}");
    }
    start(&mut db);
    send(&mut db, claim("r:1"));
    assert!(apply(
        &db.transaction().unwrap(),
        &answer(json!([{"op":"github_checks","sha":"main"}]))
    )
    .is_err());
    send(&mut db, answer(json!([{"op":"github_create_branch"}])));
    send(&mut db, claim("r:2"));
    let too_deep = (0..32).fold(json!(0), |v, _| json!([v]));
    for result in [json!("x".repeat(16383)), too_deep] {
        let cmd = json!({"op":"github_result","call_id":"r:2","result":result});
        assert!(apply(&db.transaction().unwrap(), &cmd).is_err());
    }
    assert_eq!(state(&mut db)["calls"][1]["status"], "started");
    let result = json!("x".repeat(16382));
    assert_eq!(
        send(
            &mut db,
            json!({"op":"github_result","call_id":"r:2","result":result})
        )["accepted"],
        true
    );
}

#[test]
fn github_model_budget_rejects_excess_intents_without_consuming_the_model_call() {
    let mut db = Connection::open_in_memory().unwrap();
    start(&mut db);
    let batch = vec![json!({"op":"github_create_branch"}); 8];
    for first in [1, 10] {
        let model = format!("r:{first}");
        send(&mut db, claim(&model));
        send(
            &mut db,
            json!({"op":"model_result","call_id":model,"text":"","tools":batch}),
        );
        for ordinal in (first + 1)..=(first + 8) {
            let id = format!("r:{ordinal}");
            send(&mut db, claim(&id));
            send(
                &mut db,
                json!({"op":"github_result","call_id":id,"result":true}),
            );
        }
    }
    send(&mut db, claim("r:19"));
    let extra = json!({"op":"model_result","call_id":"r:19","text":"","tools":[batch[0]]});
    assert_eq!(
        apply(&db.transaction().unwrap(), &extra).unwrap_err(),
        "run GitHub call limit exceeded"
    );
    assert_eq!(
        send(
            &mut db,
            json!({"op":"model_result","call_id":"r:19","text":"done","tools":[]})
        )["accepted"],
        true
    );
}

#[test]
fn github_target_is_bound_once_and_cannot_change_mid_run() {
    let mut db = Connection::open_in_memory().unwrap();
    send(
        &mut db,
        json!({"op":"run_tools","run_id":"g","tools":[{"op":"github_create_branch"},{"op":"github_open_pr","title":"Docs","body":""}]}),
    );
    let bind = |id: &str, target: &str| json!({"op":"github_bind","call_id":id,"target":target});
    assert!(is_internal(&bind("g:1", "org/docs@main")));
    send(&mut db, claim("g:1"));
    assert_eq!(
        send(&mut db, bind("g:1", "org/docs@main"))["accepted"],
        true
    );
    assert_eq!(
        send(&mut db, bind("g:1", "org/docs@main"))["accepted"],
        false
    );
    send(
        &mut db,
        json!({"op":"github_result","call_id":"g:1","result":{"branch":"b"}}),
    );
    send(&mut db, claim("g:2"));
    assert!(apply(&db.transaction().unwrap(), &bind("g:2", "org/other@main")).is_err());
    assert!(state(&mut db)["calls"][1]["github_target"].is_null());
    assert_eq!(
        send(&mut db, bind("g:2", "org/docs@main"))["accepted"],
        true
    );
}
