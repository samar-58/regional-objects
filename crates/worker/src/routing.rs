//! Deployment-owned placement. A route never grants a capability.
use crate::{effects::valid_tenant, guest};
use agent_driver::Result;
use regional_profiles::Profile;
use serde::Deserialize;
use std::{collections::HashMap, env, fs::File};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Route {
    tenant: String,
    #[serde(default, deserialize_with = "agent_name")]
    agent: Option<String>,
    pool: String,
    profile: String,
}

// Only an omitted field selects the whole tenant. Reject explicit null.
fn agent_name<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<Option<String>, D::Error> {
    String::deserialize(input).map(Some)
}

pub struct Routes {
    // Keep negative entries as well: an exact route to a different pool
    // overrides the tenant default.
    selected: HashMap<String, bool>,
}

impl Routes {
    pub fn load(guest: Option<&guest::Config>) -> Result<Option<Self>> {
        let path = env::var_os("REGIONAL_WORKER_ROUTES");
        let pool = env::var_os("REGIONAL_WORKER_POOL");
        match (path, pool) {
            (None, None) => Ok(None),
            (Some(path), Some(pool)) => {
                let file = File::open(path).map_err(|_| "cannot open REGIONAL_WORKER_ROUTES")?;
                let pool = pool.to_str().ok_or("invalid REGIONAL_WORKER_POOL")?;
                Self::parse(file, pool, guest.map_or("host", guest::Config::profile)).map(Some)
            }
            _ => Err("set REGIONAL_WORKER_ROUTES and REGIONAL_WORKER_POOL together".into()),
        }
    }

    fn parse(file: impl std::io::Read, pool: &str, profile: &str) -> Result<Self> {
        let routes: Vec<Route> = serde_json::from_reader(file)
            .map_err(|e| format!("invalid REGIONAL_WORKER_ROUTES at line {}", e.line()))?;
        let mut selected = HashMap::new();
        let mut profiles = HashMap::new();
        for route in &routes {
            if !valid_tenant(&route.tenant) || !valid_tenant(&route.pool) {
                return Err("invalid route tenant or pool".into());
            }
            let known = matches!(route.profile.as_str(), "host" | "inline" | "busybox")
                || Profile::ALL
                    .iter()
                    .any(|profile| profile.name() == route.profile);
            if !known
                || profiles
                    .insert(&route.pool, &route.profile)
                    .is_some_and(|old| old != &route.profile)
            {
                return Err("invalid or conflicting worker pool profile".into());
            }
            let key = if let Some(name) = &route.agent {
                if !valid_tenant(name) {
                    return Err("invalid agent route".into());
                }
                format!("agent/{}/{name}", route.tenant)
            } else {
                route.tenant.clone()
            };
            if selected.insert(key, route.pool == pool).is_some() {
                return Err("duplicate worker route".into());
            }
        }
        if !routes
            .iter()
            .any(|r| r.pool == pool && r.profile == profile)
        {
            return Err("worker pool is absent or incompatible with its configured profile".into());
        }
        Ok(Self { selected })
    }

    pub fn selects(&self, key: &str) -> bool {
        let Some((tenant, _)) = key.strip_prefix("agent/").and_then(|s| s.split_once('/')) else {
            return false;
        };
        self.selected
            .get(key)
            .or_else(|| self.selected.get(tenant))
            .copied()
            .unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RULES: &str = r#"[
        {"tenant":"a","pool":"west","profile":"python"},
        {"tenant":"a","agent":"web","pool":"east","profile":"bun"},
        {"tenant":"b","pool":"east","profile":"bun"}
    ]"#;

    #[test]
    fn exact_agent_routes_override_tenant_and_unknown_tenants_wait() {
        let west = Routes::parse(RULES.as_bytes(), "west", "python").unwrap();
        let east = Routes::parse(RULES.as_bytes(), "east", "bun").unwrap();
        assert!(west.selects("agent/a/demo"));
        assert!(!west.selects("agent/a/web"));
        assert!(!west.selects("agent/b/demo"));
        assert!(east.selects("agent/a/web"));
        assert!(!east.selects("agent/a/demo"));
        assert!(east.selects("agent/b/demo"));
        assert!(!east.selects("agent/missing/demo"));
        assert!(!east.selects("approval/b/demo"));
    }

    #[test]
    fn browser_work_requires_a_matching_profile() {
        let routes = br#"[{"tenant":"a","pool":"browser","profile":"chromium"}]"#;
        assert!(Routes::parse(&routes[..], "browser", "bun").is_err());
        assert!(Routes::parse(&routes[..], "browser", "chromium")
            .unwrap()
            .selects("agent/a/preview"));
    }

    #[test]
    fn bad_routes_and_wrong_profiles_fail_startup() {
        assert!(Routes::parse(RULES.as_bytes(), "west", "bun").is_err());
        assert!(Routes::parse(RULES.as_bytes(), "unknown", "python").is_err());
        for bad in [
            RULES.replace("east", "west"),
            RULES.replace("web", "bad/path"),
            RULES.replace("web", "bad.name"),
            r#"[{"tenant":"a","agent":null,"pool":"west","profile":"python"}]"#.into(),
            RULES.replace("bun", "unknown"),
            RULES.replace("\"agent\":\"web\",", ""),
            RULES.replace("\"agent\"", "\"project\""),
            RULES.replace("\"b\"", "\"bad/tenant\""),
        ] {
            assert!(Routes::parse(bad.as_bytes(), "west", "python").is_err());
        }
    }
}
