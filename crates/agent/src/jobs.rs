//! Durable admission on a dedicated tree. Reuse the same claim, lease, result
//! and cancellation state machine as every other offline workspace execution.
use super::*;
use regional_handler::alarms;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Admission {
    base: Root,
    source: String,
    head: String,
    run_id: String,
    command: String,
    fingerprint: String,
    profile: String,
    image_digest: Option<String>,
    submitted_at: i64,
    queue_timeout_seconds: u32,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Grant {
    pub(super) profile: String,
    pub(super) image_digest: Option<String>,
    submitted_at: i64,
    queue_timeout_seconds: u32,
    pub(super) due: i64,
    expired: bool,
}

// Queue waits and execution leases are disjoint. A retry gets a new alarm ID,
// so an earlier firing can never cancel an active attempt.
fn name(id: &str, previous: u8) -> String {
    crate::sha256_hex(format!("queued:{id}:{previous}").as_bytes())
}

pub(super) fn disarm(tx: &Transaction, id: &str, previous: u8) -> Result<(), String> {
    alarms::cancel(tx, &name(id, previous)).map(|_| ())
}

impl Grant {
    pub(super) fn arm(
        &mut self,
        tx: &Transaction,
        id: &str,
        previous: u8,
        start: i64,
    ) -> Result<(), String> {
        self.due = start
            .checked_add(self.queue_timeout_seconds.into())
            .ok_or("deadline overflow")?;
        alarms::schedule(
            tx,
            &name(id, previous),
            self.due,
            &json!({"op":"expire_job","call_id":id,"previous_attempt":previous}),
        )
    }
}

impl State {
    pub(super) fn submit_job(&mut self, tx: &Transaction, job: Admission) -> Result<Value, String> {
        let Admission {
            base,
            source,
            head,
            run_id,
            command,
            fingerprint,
            profile,
            image_digest,
            submitted_at,
            queue_timeout_seconds,
        } = job;
        tree::check_digest(&fingerprint)?;
        tree::check_digest(&head)?;
        if let Some(pin) = &image_digest {
            tree::check_digest(pin)?;
        }
        if !valid_name(&source, 64)
            || !valid_name(&profile, 64)
            || !(1..=3600).contains(&queue_timeout_seconds)
            || !(0..=alarms::MAX_TIME - 7300).contains(&submitted_at)
        {
            return Err("invalid job contract".into());
        }
        let mut reply = self.fork_command(tx, base, &source, head.clone(), &run_id, command)?;
        if reply["accepted"] == true {
            let mut grant = Grant {
                profile,
                image_digest,
                submitted_at,
                queue_timeout_seconds,
                due: 0,
                expired: false,
            };
            let call = self.calls.last_mut().ok_or("missing job call")?;
            grant.arm(tx, &call.call_id, 0, submitted_at)?;
            reply["job"] =
                json!({"run_id":run_id,"source":source,"head":head,"fingerprint":fingerprint});
            call.job = Some(grant);
            self.format_floor = JOB_STORAGE_VERSION;
        }
        Ok(reply)
    }

    pub(super) fn expire_job(
        &mut self,
        tx: &Transaction,
        id: &str,
        previous: u8,
    ) -> Result<Value, String> {
        let Ok((r, c)) = self.call(id) else {
            return Ok(json!({"expired":false}));
        };
        let call = &self.calls[c];
        if self.runs[r].status != Active
            || call.status != Pending
            || call.job.is_none()
            || call.offline.as_ref().map_or(0, |pin| pin.attempt) != previous
        {
            return Ok(json!({"expired":false}));
        }
        self.cancel_run(tx, r)?;
        self.calls[c].job.as_mut().unwrap().expired = true;
        Ok(json!({"expired":true,"claimed":false,"status":"cancelled"}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use regional_handler::Handler;
    use rusqlite::Connection;

    fn root(generation: u64, digit: &str) -> Value {
        json!({"generation":generation,"digest":digit.repeat(64)})
    }

    fn job() -> Value {
        json!({"op":"submit_job","job":{
            "base":root(0,"a"),"source":"project","head":"b".repeat(64),"run_id":"build",
            "command":"bun test","fingerprint":"c".repeat(64),"profile":"bun",
            "image_digest":"d".repeat(64),"submitted_at":100,"queue_timeout_seconds":10
        }})
    }

    fn claim(previous: u8, now: i64) -> Value {
        json!({"op":"offline_claim","call_id":"build:1","base":root(1,"b"),
            "previous_attempt":previous,"now":now,"profile":"bun","image_digest":"d".repeat(64)})
    }

    fn finish(attempt: u8) -> Value {
        json!({"op":"tree_result","call_id":"build:1","attempt":attempt,"base":root(1,"b"),
            "digest":"e".repeat(64),"result":{"exit_code":0,"text":"ok"}})
    }

    fn send(db: &mut Connection, command: Value) -> Value {
        let tx = db.transaction().unwrap();
        let reply = apply(&tx, &command).unwrap();
        tx.commit().unwrap();
        reply
    }

    fn state(db: &mut Connection) -> Value {
        inspect(&db.transaction().unwrap()).unwrap()
    }

    fn database() -> Connection {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE rt_alarms(name TEXT PRIMARY KEY,due INTEGER,command TEXT)")
            .unwrap();
        let digest = workspace_digest(&BTreeMap::new());
        let imported = send(
            &mut db,
            json!({"op":"import_tree","inline_digest":digest,"digest":"a".repeat(64)}),
        );
        assert_eq!(imported["workspace"], root(0, "a"));
        db
    }

    fn queued() -> Connection {
        let mut db = database();
        let admitted = send(&mut db, job());
        assert_eq!(admitted["workspace"], root(1, "b"));
        assert_eq!(admitted["job"]["fingerprint"], "c".repeat(64));
        db
    }

    // Match the runtime's atomic alarm delivery, including deletion of the due row.
    fn fire(db: &mut Connection, at: i64) -> Value {
        let tx = db.transaction().unwrap();
        let pending = alarms::list(&tx).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].1, at);
        let command: String = tx
            .query_row("DELETE FROM rt_alarms RETURNING command", [], |row| {
                row.get(0)
            })
            .unwrap();
        let command: Value = serde_json::from_str(&command).unwrap();
        assert!(handler::AgentHandler::regional()
            .admit_external(&command)
            .is_err());
        let reply = apply(&tx, &command).unwrap();
        tx.commit().unwrap();
        reply
    }

    #[test]
    fn fork_deadline_and_format_upgrade_commit_together() {
        let mut db = database();
        let before = state(&mut db);
        assert!(handler::AgentHandler::regional()
            .admit_public(&job())
            .is_err());
        let tx = db.transaction().unwrap();
        assert_eq!(apply(&tx, &job()).unwrap()["accepted"], true);
        assert_eq!(storage_version(&load(&tx).unwrap()), JOB_STORAGE_VERSION);
        assert_eq!(alarms::list(&tx).unwrap(), vec![(name("build:1", 0), 110)]);
        tx.rollback().unwrap();
        let mut stale = job();
        stale["job"]["base"]["generation"] = json!(1);
        assert_eq!(send(&mut db, stale)["accepted"], false);
        assert_eq!(state(&mut db), before);
        assert!(alarms::list(&db).unwrap().is_empty());

        send(&mut db, job());
        send(&mut db, json!({"op":"cancel","run_id":"build"}));
        let cancelled = state(&mut db);
        let mut reused = job();
        reused["job"]["base"] = root(1, "b");
        reused["job"]["head"] = json!("f".repeat(64));
        assert_eq!(send(&mut db, reused)["accepted"], false);
        assert_eq!(state(&mut db), cancelled);
        assert!(alarms::list(&db).unwrap().is_empty());
    }

    #[test]
    fn job_upgrade_preserves_checkpoints_and_legacy_run_history() {
        let mut db = database();
        let checkpoint = json!({"op":"publish_workspace","base":root(0,"a"),
            "action":{"kind":"checkpoint","name":"before"}});
        assert_eq!(send(&mut db, checkpoint)["accepted"], true);
        let legacy = json!({"op":"run_tools","run_id":"legacy",
            "tools":[{"op":"exec","command":"pwd"}]});
        send(&mut db, legacy);
        let cancel = json!({"op":"cancel","run_id":"legacy"});
        assert_eq!(send(&mut db, cancel)["status"], "cancelled");
        let before = state(&mut db);
        assert_eq!(before["calls"][0]["call_id"], "legacy:1");
        let version =
            |db: &mut Connection| storage_version(&load(&db.transaction().unwrap()).unwrap());
        assert_eq!(version(&mut db), VERSIONS_STORAGE_VERSION);

        assert_eq!(send(&mut db, job())["accepted"], true);
        assert_eq!(send(&mut db, claim(0, 101))["claimed"], true);
        assert_eq!(send(&mut db, finish(1))["workspace"], root(2, "e"));
        let after = state(&mut db);
        assert_eq!(
            after["versions"]["checkpoints"],
            before["versions"]["checkpoints"]
        );
        assert_eq!(after["runs"][0], before["runs"][0]);
        assert_eq!(after["calls"][0], before["calls"][0]);
        assert_eq!(version(&mut db), JOB_STORAGE_VERSION);

        let tx = db.transaction().unwrap();
        tx.execute(
            "UPDATE regional_agent SET version=?1",
            [VERSIONS_STORAGE_VERSION],
        )
        .unwrap();
        assert!(matches!(load(&tx), Err(message) if message == "invalid workspace format"));
    }

    #[test]
    fn unclaimed_job_expires_on_alarm_or_claim_at_deadline() {
        for alarm in [true, false] {
            let mut db = queued();
            let result = if alarm {
                fire(&mut db, 110)
            } else {
                send(&mut db, claim(0, 110))
            };
            assert_eq!(result["expired"], true);
            assert_eq!(result["claimed"], false);
            assert_eq!(send(&mut db, claim(0, 111))["claimed"], false);
            let view = state(&mut db);
            assert_eq!(view["workspace"], root(1, "b"));
            assert_eq!(view["runs"][0]["status"], "cancelled");
            assert_eq!(view["calls"][0]["job"]["expired"], true);
            assert!(view["calls"][0]["offline"].is_null());
            assert!(alarms::list(&db).unwrap().is_empty());
        }
    }

    #[test]
    fn wrong_worker_image_or_base_never_consumes_the_queue() {
        let mut db = queued();
        let before = state(&mut db);
        for (field, value) in [
            ("profile", Value::Null),
            ("profile", json!("busybox")),
            ("image_digest", Value::Null),
            ("image_digest", json!("f".repeat(64))),
            ("base", root(0, "b")),
            ("base", root(1, "a")),
            ("previous_attempt", json!(1)),
        ] {
            let mut cmd = claim(0, 109);
            cmd[field] = value;
            assert_eq!(send(&mut db, cmd)["claimed"], false);
        }
        assert_eq!(
            send(&mut db, json!({"op":"claim","call_id":"build:1"}))["claimed"],
            false
        );
        assert_eq!(state(&mut db), before);
        assert_eq!(alarms::list(&db).unwrap(), vec![(name("build:1", 0), 110)]);
        assert_eq!(send(&mut db, claim(0, 109))["claimed"], true);
        assert_eq!(alarms::list(&db).unwrap()[0].1, 144);
    }

    #[test]
    fn retry_pins_first_image_and_rejects_stale_claims_alarms_and_results() {
        let mut db = database();
        let mut request = job();
        request["job"]["image_digest"] = Value::Null;
        send(&mut db, request);
        let first = send(&mut db, claim(0, 101));
        assert_eq!(first["offline"]["attempt"], 1);
        assert_eq!(fire(&mut db, 136)["status"], "pending");
        let retry = state(&mut db);
        let mut wrong = claim(1, 137);
        wrong["image_digest"] = json!("f".repeat(64));
        assert_eq!(send(&mut db, wrong)["claimed"], false);
        assert_eq!(send(&mut db, claim(0, 137))["claimed"], false);
        let stale = json!({"op":"expire_job","call_id":"build:1","previous_attempt":0});
        assert_eq!(send(&mut db, stale)["expired"], false);
        assert_eq!(send(&mut db, finish(1))["accepted"], false);
        assert_eq!(state(&mut db), retry);
        assert_eq!(alarms::list(&db).unwrap(), vec![(name("build:1", 1), 146)]);

        let second = send(&mut db, claim(1, 137));
        assert_eq!(second["offline"]["attempt"], 2);
        assert_eq!(first["offline"]["base"], second["offline"]["base"]);
        let running = state(&mut db);
        let old_lease = json!({"op":"offline_expire","call_id":"build:1","attempt":1});
        assert_eq!(send(&mut db, old_lease)["expired"], false);
        assert_eq!(send(&mut db, finish(1))["accepted"], false);
        let mut stale_root = finish(2);
        stale_root["base"] = root(0, "b");
        assert_eq!(send(&mut db, stale_root)["accepted"], false);
        assert_eq!(state(&mut db), running);
        assert_eq!(send(&mut db, finish(2))["workspace"], root(2, "e"));
        assert_eq!(send(&mut db, finish(2))["accepted"], false);
        assert!(alarms::list(&db).unwrap().is_empty());
        let done = state(&mut db);
        assert_eq!(done["runs"][0]["status"], "completed");
        assert_eq!(done["calls"][0]["offline"]["output"], root(2, "e"));
    }

    #[test]
    fn renewals_extend_only_the_live_attempt_and_stop_at_the_longest_command() {
        let renew = |attempt: u8, now: i64| json!({"op":"offline_renew","call_id":"build:1","attempt":attempt,"now":now});
        let mut db = queued();
        assert_eq!(send(&mut db, renew(1, 101))["renewed"], false);
        send(&mut db, claim(0, 101));
        assert_eq!(send(&mut db, renew(2, 110))["renewed"], false);
        assert_eq!(send(&mut db, renew(1, 116))["expires_at"], 151);
        // Late and early clocks can neither shorten the lease nor backdate it.
        assert_eq!(send(&mut db, renew(1, 110))["expires_at"], 151);
        assert_eq!(send(&mut db, renew(1, 100))["renewed"], false);
        assert_eq!(send(&mut db, renew(1, 131))["expires_at"], 166);
        assert_eq!(alarms::list(&db).unwrap().len(), 1);
        assert_eq!(alarms::list(&db).unwrap()[0].1, 166);

        // A worker lost after renewing is replaced on the renewed schedule.
        assert_eq!(fire(&mut db, 166)["status"], "pending");
        assert_eq!(send(&mut db, renew(1, 167))["renewed"], false);
        assert_eq!(send(&mut db, finish(1))["accepted"], false);
        assert_eq!(send(&mut db, claim(1, 168))["claimed"], true);
        let mut now = 168;
        while send(&mut db, renew(2, now + 15))["renewed"] == true {
            now += 15;
        }
        assert_eq!(now, 168 + MAX_RENEWED);
        assert_eq!(send(&mut db, finish(2))["workspace"], root(2, "e"));
        assert_eq!(send(&mut db, renew(2, now))["renewed"], false);
        assert!(alarms::list(&db).unwrap().is_empty());

        let mut db = queued();
        send(&mut db, claim(0, 101));
        send(&mut db, renew(1, 116));
        send(&mut db, json!({"op":"cancel","run_id":"build"}));
        assert_eq!(send(&mut db, renew(1, 131))["renewed"], false);
        assert!(alarms::list(&db).unwrap().is_empty());
    }

    // The last 15-second step inside the 3,700 seconds an attempt may be held.
    const MAX_RENEWED: i64 = 3690;

    #[test]
    fn cancellation_removes_the_live_alarm_in_each_phase() {
        for phase in 0..=2 {
            let mut db = queued();
            if phase > 0 {
                send(&mut db, claim(0, 101));
            }
            if phase == 2 {
                fire(&mut db, 136);
            }
            let cancel = json!({"op":"cancel","run_id":"build"});
            assert_eq!(send(&mut db, cancel)["status"], "cancelled");
            let cancelled = state(&mut db);
            assert_eq!(cancelled["calls"][0]["job"]["expired"], false);
            assert_eq!(
                send(&mut db, claim(u8::from(phase == 2), 137))["claimed"],
                false
            );
            assert_eq!(send(&mut db, finish(1))["accepted"], false);
            assert_eq!(state(&mut db), cancelled);
            assert!(alarms::list(&db).unwrap().is_empty());
        }
    }

    #[test]
    fn lost_worker_cannot_publish_after_recovery_deadline_or_second_loss() {
        for retry in [false, true] {
            let mut db = queued();
            send(&mut db, claim(0, 101));
            fire(&mut db, 136);
            if retry {
                send(&mut db, claim(1, 137));
                fire(&mut db, 172);
                assert_eq!(state(&mut db)["calls"][0]["result"]["exit_code"], 125);
            } else {
                assert_eq!(fire(&mut db, 146)["expired"], true);
                assert_eq!(state(&mut db)["calls"][0]["job"]["expired"], true);
            }
            assert_eq!(send(&mut db, finish(2))["accepted"], false);
            let view = state(&mut db);
            assert_eq!(view["runs"][0]["status"], "cancelled");
            assert_eq!(view["workspace"], root(1, "b"));
            assert!(view["calls"][0]["offline"]["output"].is_null());
            assert!(alarms::list(&db).unwrap().is_empty());
        }
    }
}
