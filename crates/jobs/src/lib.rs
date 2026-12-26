//! Application-independent execution policy. No service, storage, or driver dependencies.
//! Clients request a profile. Only the deployment can bind its toolchain and limits.
use regional_profiles::Profile;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const MAX_COMMAND: usize = 4096;

/// Public agent and workspace names exclude dots. Keep this namespace private
/// even when a queue has been removed from the operator configuration.
pub fn is_scratch(name: &str) -> bool {
    name.len() <= 64
        && name.strip_prefix("job.").is_some_and(|id| {
            !id.is_empty()
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        })
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Invalid(&'static str),
    Unsupported(&'static str),
}

pub fn digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub workspace: String,
    pub head: String,
    pub command: String,
    pub profile: String,
    #[serde(default = "offline")]
    pub network: String,
    #[serde(default = "fork")]
    pub writable: String,
    pub image_digest: Option<String>,
}

fn offline() -> String {
    "none".into()
}
fn fork() -> String {
    "fork".into()
}

impl Request {
    /// Independent of live queue settings, time, the current source and the scratch generation.
    pub fn fingerprint(&self) -> String {
        let bytes = serde_json::to_vec(self).expect("string fields serialize to JSON");
        format!("{:x}", Sha256::digest(bytes))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Queue {
    pub tenant: String,
    pub name: String,
    pub profile: String,
    #[serde(default = "default_wait")]
    pub queue_timeout_seconds: u32,
    pub image_digest: Option<String>,
    /// Report the longer limit of a worker that sets `command_seconds`.
    pub timeout_seconds: Option<u32>,
}
fn default_wait() -> u32 {
    60
}

#[derive(Serialize)]
pub struct Limits {
    pub timeout_seconds: u32,
    pub memory_mib: u32,
    pub command_bytes: usize,
    pub log_bytes: usize,
}

impl Queue {
    pub fn limits(&self) -> Result<Limits, &'static str> {
        if !(1..=3600).contains(&self.queue_timeout_seconds)
            || self.image_digest.as_deref().is_some_and(|p| !digest(p))
        {
            return Err("invalid queue deadline or image digest");
        }
        if self
            .timeout_seconds
            .is_some_and(|n| !(1..=3600).contains(&n))
        {
            return Err("timeout_seconds must be 1..3600");
        }
        let (timeout_seconds, memory_mib) = match self.profile.as_str() {
            "busybox" => (20, 64),
            name => {
                // Browser profiles expose only the separate trusted capture protocol.
                let profile = [Profile::Node, Profile::Python, Profile::Bun]
                    .into_iter()
                    .find(|p| p.name() == name)
                    .ok_or("unsupported job profile")?;
                (profile.command_seconds(), profile.bind(None)?.memory_mib)
            }
        };
        Ok(Limits {
            timeout_seconds: self.timeout_seconds.unwrap_or(timeout_seconds),
            memory_mib,
            command_bytes: MAX_COMMAND,
            log_bytes: 4096,
        })
    }

    pub fn admit<'a>(&'a self, request: &'a Request) -> Result<Option<&'a str>, Error> {
        use Error::*;
        if !digest(&request.head) || request.image_digest.as_deref().is_some_and(|d| !digest(d)) {
            return Err(Invalid("expected lowercase SHA-256"));
        }
        if request.command.trim().is_empty()
            || request.command.contains('\0')
            || request.command.len() > MAX_COMMAND
        {
            return Err(Invalid("invalid command or command too long"));
        }
        if request.network != "none" || request.writable != "fork" {
            return Err(Unsupported(
                "only offline execution in an isolated fork is supported",
            ));
        }
        if self.profile != request.profile {
            return Err(Unsupported("profile does not match this queue"));
        }
        if matches!((&self.image_digest, &request.image_digest),(Some(p), Some(q)) if p != q) {
            return Err(Unsupported("image conflicts with the operator pin"));
        }
        Ok(self
            .image_digest
            .as_deref()
            .or(request.image_digest.as_deref()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn policy_is_closed_and_defaults_are_canonical() {
        let mut q: Queue =
            serde_json::from_value(json!({"tenant":"t","name":"data","profile":"python"})).unwrap();
        assert!(q.limits().unwrap().memory_mib > 0);
        let mut raw =
            json!({"workspace":"src","head":"a".repeat(64),"profile":"python","command":"true"});
        let request: Request = serde_json::from_value(raw.clone()).unwrap();
        raw["network"] = json!("none");
        raw["writable"] = json!("fork");
        let mut explicit: Request = serde_json::from_value(raw.clone()).unwrap();
        assert_eq!(request.fingerprint(), explicit.fingerprint());
        raw["mount"] = json!("/tmp");
        assert!(serde_json::from_value::<Request>(raw).is_err());
        q.image_digest = Some("b".repeat(64));
        assert_eq!(q.admit(&request).unwrap(), q.image_digest.as_deref());
        explicit.image_digest = Some("c".repeat(64));
        assert!(matches!(q.admit(&explicit), Err(Error::Unsupported(_))));
        q.profile = "chromium".into();
        assert!(q.limits().is_err());
    }
}
