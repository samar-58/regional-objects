//! The only retryable executor has no external effects. Its private filesystem
//! becomes visible solely through a fenced workspace_result turn.
use super::*;
use regional_handler::alarms;

// A worker stops a guest before its lease can expire. Long commands renew it,
// so a lost worker is noticed equally soon however long the command may run.
const LEASE_SECONDS: i64 = 35;
const MAX_HELD_SECONDS: i64 = 3700; // Longest command, plus time to publish it.
const MAX_ATTEMPTS: u8 = 2;

#[derive(Serialize, Deserialize)]
pub(super) struct Attempt {
    pub(super) attempt: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) base: Option<Root>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) output: Option<Root>,
    image_digest: String,
    base_digest: String,
    expires_at: i64,
    /// When the attempt was claimed. Recorded by the first renewal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    claimed_at: Option<i64>,
}

fn alarm_name(id: &str, attempt: u8) -> String {
    // Call IDs are never reused, including after archival. Alarm names must
    // fit in 64 bytes even for a maximum-length run ID.
    crate::sha256_hex(format!("offline:{id}:{attempt}").as_bytes())
}

pub(super) fn disarm(tx: &Transaction, call: &Call) -> Result<(), String> {
    if let Some(pin) = &call.offline {
        alarms::cancel(tx, &alarm_name(&call.call_id, pin.attempt))?;
    }
    Ok(())
}

pub(super) struct Patch {
    pub text: String,
    pub exit_code: u8,
    pub changes: BTreeMap<String, Option<String>>,
}

type Files = BTreeMap<String, String>;

impl Patch {
    fn apply(self, mut files: Files) -> Result<(Files, Value), String> {
        bounded(&self.text, MAX_TEXT)?;
        for (path, value) in self.changes {
            validate_path(&path)?;
            if let Some(content) = value {
                bounded(&content, MAX_TEXT)?;
                files.insert(path, content);
            } else {
                files.remove(&path);
            }
        }
        if files.len() > MAX_FILES
            || files.keys().any(|p| {
                p.match_indices('/')
                    .any(|(i, _)| files.contains_key(&p[..i]))
            })
        {
            return Err("invalid workspace tree".into());
        }
        Ok((
            files,
            json!({"ok":self.exit_code==0,"text":self.text,"exit_code":self.exit_code}),
        ))
    }
}

impl State {
    pub(super) fn cancel_run(&mut self, tx: &Transaction, r: usize) -> Result<(), String> {
        self.runs[r].status = Cancelled;
        for call in self
            .calls
            .iter_mut()
            .filter(|c| c.run_id == self.runs[r].run_id)
        {
            if call.status == Pending && call.job.is_some() {
                jobs::disarm(
                    tx,
                    &call.call_id,
                    call.offline.as_ref().map_or(0, |pin| pin.attempt),
                )?;
            }
            match call.status {
                Pending | Awaiting => call.status = Cancelled,
                Started if call.offline.is_some() => {
                    disarm(tx, call)?;
                    call.status = Cancelled;
                }
                Started => call.status = Unknown,
                _ => {}
            }
        }
        Ok(())
    }

    // A worker can only report a policy denial for the exact turn it saw.
    // The call ID is unique across runs, even after archival. An expiry can
    // make the same call pending again, so compare the attempt as well.
    pub(super) fn cancel_pending(
        &mut self,
        tx: &Transaction,
        id: &str,
        previous: u8,
    ) -> Result<Value, String> {
        let Ok((r, c)) = self.call(id) else {
            return Ok(json!({"accepted":false}));
        };
        let call = &self.calls[c];
        if self.runs[r].status != Active
            || call.status != Pending
            || !self.prior_calls_completed(c)
            || call.offline.as_ref().map_or(0, |pin| pin.attempt) != previous
        {
            return Ok(json!({"accepted":false}));
        }
        if call.offline.is_some() {
            self.fail_recovery(tx, r, c, "Offline authorization unavailable for retry.")?;
        } else {
            self.cancel_run(tx, r)?;
        }
        Ok(json!({"accepted":true}))
    }

    // A failed recovery cannot authorize later tools or a model continuation.
    fn fail_recovery(
        &mut self,
        tx: &Transaction,
        r: usize,
        c: usize,
        reason: &str,
    ) -> Result<(), String> {
        self.cancel_run(tx, r)?;
        self.complete_tool(r, c, &json!({"ok":false,"text":reason,"exit_code":125}));
        Ok(())
    }

    pub(super) fn claim_offline(
        &mut self,
        tx: &Transaction,
        id: String,
        previous: u8,
        image: Option<String>,
        now: i64,
        profile: Option<&str>,
    ) -> Result<Value, String> {
        let (r, c) = self.call(&id)?;
        let call = &self.calls[c];
        let Some(Tool::Exec { command }) = &call.tool else {
            return Err("expected an exec call".into());
        };
        if self.runs[r].status != Active
            || call.status != Pending
            || !self.prior_calls_completed(c)
            || call.execution.is_some()
            || call.offline.as_ref().map_or(0, |p| p.attempt) != previous
        {
            return Ok(json!({"claimed":false}));
        }
        if let Some(job) = &call.job {
            if now >= job.due {
                return self.expire_job(tx, &id, previous);
            }
            if profile != Some(job.profile.as_str())
                || job
                    .image_digest
                    .as_ref()
                    .is_some_and(|pin| image.as_ref() != Some(pin))
            {
                return Ok(json!({"claimed":false}));
            }
        }
        let base_digest = self
            .workspace
            .as_ref()
            .map_or_else(|| workspace_digest(&self.files), |r| r.digest.clone());
        if let Some(pin) = &call.offline {
            // An incompatible worker cannot consume another worker's retry.
            // A null image is the legacy explicit revocation request.
            if image
                .as_ref()
                .is_some_and(|digest| digest != &pin.image_digest)
            {
                return Ok(json!({"claimed":false}));
            }
            if image.is_none() || pin.base_digest != base_digest || pin.base != self.workspace {
                self.fail_recovery(
                    tx,
                    r,
                    c,
                    "Offline grant, image or workspace unavailable for retry.",
                )?;
                return Ok(json!({"claimed":false,"status":"cancelled"}));
            }
        }
        let image_digest = image.ok_or("missing offline image")?;
        if image_digest.len() != 64 || !image_digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("invalid offline image digest".into());
        }
        if !(0..=alarms::MAX_TIME - LEASE_SECONDS).contains(&now) || previous >= MAX_ATTEMPTS {
            return Err("invalid offline attempt or time".into());
        }
        if call.job.is_some() {
            jobs::disarm(tx, &id, previous)?;
        }
        let attempt = previous + 1;
        let expires_at = now + LEASE_SECONDS;
        let pin = Attempt {
            base: self.workspace.clone(),
            output: None,
            attempt,
            image_digest,
            base_digest,
            expires_at,
            claimed_at: None,
        };
        let receipt = json!({"claimed":true,"kind":"sandbox","call_id":id,
            "run_id":call.run_id,"command":command,"offline":pin});
        let expiry = json!({"op":"offline_expire","call_id":id,"attempt":attempt});
        alarms::schedule(tx, &alarm_name(&id, attempt), expires_at, &expiry)?;
        self.format_floor = self.format_floor.max(OFFLINE_STORAGE_VERSION);
        self.calls[c].offline = Some(pin);
        self.calls[c].status = Started;
        Ok(receipt)
    }

    /// Extend a live attempt's lease. Another attempt, a cancellation or a
    /// finished call refuses it, and the caller must stop its guest.
    pub(super) fn renew_offline(
        &mut self,
        tx: &Transaction,
        id: &str,
        attempt: u8,
        now: i64,
    ) -> Result<Value, String> {
        let refused = Ok(json!({"renewed":false}));
        let Ok((r, c)) = self.call(id) else {
            return refused;
        };
        let active = self.runs[r].status == Active && self.calls[c].status == Started;
        let Some(pin) = self.calls[c]
            .offline
            .as_mut()
            .filter(|pin| active && pin.attempt == attempt)
        else {
            return refused;
        };
        let claimed_at = pin.claimed_at.unwrap_or(pin.expires_at - LEASE_SECONDS);
        if !(claimed_at..=claimed_at + MAX_HELD_SECONDS).contains(&now) {
            return refused;
        }
        pin.claimed_at = Some(claimed_at);
        // A delayed renewal never shortens a lease.
        pin.expires_at = pin.expires_at.max(now + LEASE_SECONDS);
        let expiry = json!({"op":"offline_expire","call_id":id,"attempt":attempt});
        alarms::schedule(tx, &alarm_name(id, attempt), pin.expires_at, &expiry)?;
        Ok(json!({"renewed":true,"expires_at":pin.expires_at}))
    }

    pub(super) fn expire_offline(
        &mut self,
        tx: &Transaction,
        id: &str,
        attempt: u8,
    ) -> Result<Value, String> {
        let Ok((r, c)) = self.call(id) else {
            return Ok(json!({"expired":false}));
        };
        let call = &self.calls[c];
        if self.runs[r].status != Active
            || call.status != Started
            || call.offline.as_ref().map(|p| p.attempt) != Some(attempt)
        {
            return Ok(json!({"expired":false}));
        }
        if attempt < MAX_ATTEMPTS {
            let expired_at = call.offline.as_ref().unwrap().expires_at;
            if let Some(job) = &mut self.calls[c].job {
                job.arm(tx, id, attempt, expired_at)?;
            }
            self.calls[c].status = Pending;
        } else {
            self.fail_recovery(tx, r, c, "Offline worker lost twice. No changes committed.")?;
        }
        Ok(json!({"expired":true,"status":self.calls[c].status}))
    }

    pub(super) fn finish_workspace(
        &mut self,
        tx: &Transaction,
        id: &str,
        attempt: Option<u8>,
        base_digest: &str,
        patch: Patch,
    ) -> Result<Value, String> {
        let (r, c) = self.call(id)?;
        let call = &self.calls[c];
        if call.kind != "sandbox" || call.execution.is_some() {
            return Err("expected a local workspace execution".into());
        }
        if self.workspace.is_some() {
            return Err("inline patches disabled on tree workspaces".into());
        }
        // Absence on both sides preserves the legacy, non-retryable protocol.
        if self.runs[r].status != Active
            || call.status != Started
            || call.offline.as_ref().map(|p| p.attempt) != attempt
        {
            return Ok(json!({"accepted":false,"status":call.status}));
        }
        if call
            .offline
            .as_ref()
            .is_some_and(|p| p.base_digest != base_digest)
            || workspace_digest(&self.files) != base_digest
        {
            return Err("workspace changed during execution".into());
        }
        let result = match patch.apply(self.files.clone()) {
            Ok((files, result)) => {
                self.files = files;
                result
            }
            Err(_) if attempt.is_some() => json!({"ok":false,"exit_code":125,
                "text":"Invalid offline result. No changes committed."}),
            Err(e) => return Err(e),
        };
        disarm(tx, call)?;
        self.complete_tool(r, c, &result);
        Ok(json!({"accepted":true,"status":"completed"}))
    }
}
