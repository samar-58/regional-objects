//! Compatibility entry points for the optional application handlers.
//! All delivery, discovery and publication use the generic runtime.

use crate::Registry;

#[cfg(feature = "agent")]
use super::{Error, Result, Runtime, TickReport, Value};

impl Registry {
    /// Register the handlers selected by Cargo features.
    pub fn builtin() -> Self {
        #[allow(unused_mut)]
        let mut registry = Self::empty();
        #[cfg(feature = "approval")]
        registry
            .register("approval", crate::Approval)
            .expect("valid builtin");
        #[cfg(feature = "agent")]
        registry
            .register("agent", crate::AgentHandler::regional())
            .expect("valid builtin");
        registry
    }
}

#[cfg(feature = "agent")]
impl Runtime {
    /// Read one agent run from the published head. Returns `None` when
    /// either the object or the run is absent from that snapshot.
    pub fn inspect_agent_run(&self, key: &str, run_id: &str) -> Result<Option<Value>> {
        let (k, _) = self.resolve(key)?;
        if k.kind() != "agent" {
            return Err(Error::InvalidKey(
                "run inspection requires an agent key".into(),
            ));
        }
        if !regional_agent::valid_run_id(run_id) {
            return Err(Error::InvalidCommand("invalid run_id".into()));
        }
        let _admit = self.admit()?;
        Ok(self
            .read_published(&k, Some(&super::read_cache::Run(run_id)), |tx, _, _| {
                regional_agent::inspect_run(tx, run_id).map_err(Error::Handler)
            })?
            .flatten())
    }

    /// Ready `agent/` keys (claimable calls), sorted.
    /// Readiness is immediate, so `now` is only validated.
    pub fn ready_agents(&self, now: i64) -> Result<Vec<String>> {
        if now < 0 {
            return Err(Error::InvalidCommand("now must be >= 0".into()));
        }
        self.ready("agent")
    }

    /// Standalone agent workers can recover expired claims without taking
    /// over alarm delivery for other object types on the same authority.
    pub fn tick_agent_alarms(&self, now: i64) -> Result<TickReport> {
        self.tick_type("agent", now)
    }
}
