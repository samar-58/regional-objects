//! Trusted verification policy. Plans describe work for an isolated guest.
//! No client-supplied layer, host path or installer participates in selection.
mod bun;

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
    bun_cache: Option<bun::Cache>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    command: String,
    install: String,
}

pub struct Plan<'a> {
    pub command: String,
    pub mount: Option<(&'static str, &'a str)>,
}

impl Target {
    pub fn validate(&self) -> Result<(), &'static str> {
        if let Some(cache) = &self.bun_cache {
            cache.validate()?;
        }
        Ok(())
    }

    pub fn plan(&self, check: Check, tree: &mut Tree) -> Result<Plan<'_>, Error> {
        use Error::{Invalid, Unsupported};
        if check.command.trim().is_empty() || check.command.contains('\0') {
            return Err(Invalid("invalid verification command"));
        }
        let plan = match check.install.as_str() {
            "none" => Plan {
                command: check.command,
                mount: None,
            },
            "bun-frozen" => {
                let cache = self
                    .bun_cache
                    .as_ref()
                    .ok_or(Unsupported("offline Bun cache unavailable"))?;
                cache.check(tree)?;
                Plan {
                    command: format!("{}{}", bun::INSTALL, check.command),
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
