//! Trusted verification policy. Plans describe work for an isolated guest.
//! No client-supplied layer, host path or installer participates in selection.
pub mod browser;
mod bun;

use regional_profiles::Profile;
use serde_json::{json, Value};

use regional_workspace::Tree;
use serde::Deserialize;

#[derive(Debug)]
pub enum Error {
    Invalid(&'static str),
    Unsupported(&'static str),
    Workspace(&'static str),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub tenant: String,
    pub agent: String,
    profile: Option<Profile>,
    bun_cache: Option<bun::Cache>,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Check {
    Build { command: String, install: String },
    Browser { preview: browser::Preview },
}

pub struct Plan<'a> {
    pub command: String,
    pub fork_root: String,
    pub mount: Option<(&'static str, &'a str)>,
}

impl Target {
    pub fn validate(&self) -> Result<(), &'static str> {
        if let Some(cache) = &self.bun_cache {
            if self.profile.is_some_and(|profile| profile != Profile::Bun) {
                return Err("Bun cache requires a Bun execution profile");
            }
            cache.validate()?;
        }
        Ok(())
    }

    pub fn capabilities(&self, tree: &mut Tree) -> Result<Value, Error> {
        let preview = self.profile == Some(Profile::Chromium);
        let mut install = Vec::new();
        let mut reason = None;
        if !preview {
            install.push("none");
            if let Some(cache) = &self.bun_cache {
                match cache.check(tree) {
                    Ok(()) => install.push("bun-frozen"),
                    Err(Error::Unsupported(message)) => reason = Some(message),
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(json!({
            "profile": self.profile.or(self.bun_cache.as_ref().map(|_| Profile::Bun)),
            "install": install, "cache_mismatch": reason,
            "preview": preview, "worker_available": null,
            "limits": {"command_bytes":4096, "log_bytes":4096, "timeout_seconds":self.profile.map_or(20, Profile::command_seconds)}
        }))
    }

    pub fn plan(
        &self,
        check: Check,
        tree: &mut Tree,
        id: &str,
        head: &str,
    ) -> Result<Plan<'_>, Error> {
        use Error::{Invalid, Unsupported};
        let (command, install) = match (self.profile, check) {
            (Some(Profile::Chromium), Check::Browser { preview }) => {
                return preview.plan(tree, id, head);
            }
            (_, Check::Browser { .. }) => return Err(Unsupported("browser preview unavailable")),
            (Some(Profile::Chromium), _) => return Err(Unsupported("preview-only verifier")),
            (_, Check::Build { command, install }) => (command, install),
        };
        if command.trim().is_empty() || command.contains('\0') {
            return Err(Invalid("invalid verification command"));
        }
        let plan = match install.as_str() {
            "none" => Plan {
                command,
                fork_root: head.into(),
                mount: None,
            },
            "bun-frozen" => {
                let cache = self
                    .bun_cache
                    .as_ref()
                    .ok_or(Unsupported("offline Bun cache unavailable"))?;
                cache.check(tree)?;
                Plan {
                    fork_root: head.into(),
                    command: format!("{}{}", bun::INSTALL, command),
                    mount: Some((".bun-cache", &cache.layer)),
                }
            }
            _ => return Err(Unsupported("unsupported install method")),
        };
        if plan.command.len() > 4096 {
            return Err(Invalid("verification command exceeds guest limit"));
        }
        Ok(plan)
    }
}
