//! Deployment-owned placement. A route never grants a capability.
use crate::{effects::valid_tenant, guest, NativeTools};
use agent_driver::Result;
use regional_profiles::Profile;
use serde::Deserialize;
use std::{collections::HashMap, env, fs::File, path::PathBuf};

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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    pool: String,
    guest_config: PathBuf,
}

// The scheduler admits across all local pools, before taking an offline lease.
// Keep one immutable routing table so a retry cannot fall through to a different pool.
pub(super) enum Dispatch {
    Unrouted(Option<Box<guest::Config>>),
    Routed {
        routes: Routes,
        pools: HashMap<String, Option<guest::Config>>,
    },
}

impl Dispatch {
    pub fn load() -> Result<Self> {
        let path = env::var_os("REGIONAL_WORKER_ROUTES");
        let pool = env::var_os("REGIONAL_WORKER_POOL");
        let bindings = env::var_os("REGIONAL_WORKER_POOLS");
        let Some(path) = path else {
            if pool.is_some() || bindings.is_some() {
                return Err("worker pools require REGIONAL_WORKER_ROUTES".into());
            }
            return Ok(Self::Unrouted(guest::Config::load()?.map(Box::new)));
        };
        let routes =
            Routes::parse(File::open(path).map_err(|_| "cannot open REGIONAL_WORKER_ROUTES")?)?;
        match (pool, bindings) {
            (Some(pool), None) => {
                let pool = pool.into_string().map_err(|_| "invalid REGIONAL_WORKER_POOL")?;
                let guest = guest::Config::load()?;
                routes.check(&pool, guest.as_ref().map_or("host", guest::Config::profile))?;
                Ok(Self::Routed { routes, pools: HashMap::from([(pool, guest)]) })
            }
            (None, Some(path)) if env::var_os("REGIONAL_GUEST_CONFIG").is_none() => {
                let file = File::open(path).map_err(|_| "cannot open REGIONAL_WORKER_POOLS")?;
                Self::shared(routes, file)
            }
            _ => Err("use either REGIONAL_WORKER_POOL or REGIONAL_WORKER_POOLS and omit REGIONAL_GUEST_CONFIG for shared pools".into()),
        }
    }

    fn shared(routes: Routes, file: impl std::io::Read) -> Result<Self> {
        let bindings: Vec<Binding> = serde_json::from_reader(file)
            .map_err(|e| format!("invalid REGIONAL_WORKER_POOLS at line {}", e.line()))?;
        if bindings.is_empty() || bindings.len() != routes.profiles.len() {
            return Err("configure exactly one guest per routed pool".into());
        }
        let mut pools = HashMap::new();
        for binding in bindings {
            if !binding.guest_config.is_absolute() || pools.contains_key(&binding.pool) {
                return Err("expected a unique pool and an absolute guest config path".into());
            }
            let config =
                guest::Config::from_file(&binding.guest_config, pools.values().flatten().next())?;
            routes.check(&binding.pool, config.profile())?;
            pools.insert(binding.pool, Some(config));
        }
        Ok(Self::Routed { routes, pools })
    }

    /// Mirror selection, including exact routes to a *different* worker.
    /// Only advertise a tree guest with both workspace storage and a grant.
    pub fn advertised(&self) -> serde_json::Value {
        use serde_json::{json, Value};
        let mut result = serde_json::Map::new();
        let image = |config: &guest::Config| {
            json!({"profile":config.profile(),"image_digest":config.image_digest(),
                "memory_mib":config.memory_mib()})
        };
        match self {
            Self::Unrouted(Some(config)) if config.artifacts().is_ok() => {
                for tenant in &config.tenants {
                    result.insert(tenant.clone(), image(config));
                }
            }
            Self::Unrouted(_) => {}
            Self::Routed { routes, pools } => {
                for (key, pool) in &routes.selected {
                    let tenant = key.split('/').nth(1).unwrap_or(key);
                    let granted = |pool: &str| {
                        pools.get(pool)?.as_ref().filter(|config| {
                            config.tenants.contains(tenant) && config.artifacts().is_ok()
                        })
                    };
                    if let Some(config) = granted(pool) {
                        result.insert(key.clone(), image(config));
                    } else if key != tenant
                        && routes
                            .selected
                            .get(tenant)
                            .and_then(|p| granted(p))
                            .is_some()
                    {
                        result.insert(key.clone(), Value::Null);
                    }
                }
            }
        }
        Value::Object(result)
    }

    pub fn select(&self, key: &str) -> Option<NativeTools<'_>> {
        let guest = match self {
            Self::Unrouted(config) => config.as_deref(),
            Self::Routed { routes, pools } => pools.get(routes.pool(key)?)?.as_ref(),
        };
        Some(NativeTools {
            guest,
            preboot: None,
            assigned: matches!(self, Self::Routed { .. }),
            #[cfg(feature = "github")]
            github: None,
        })
    }
}

pub(super) struct Routes {
    selected: HashMap<String, String>,
    profiles: HashMap<String, String>,
}

impl Routes {
    fn parse(file: impl std::io::Read) -> Result<Self> {
        let routes: Vec<Route> = serde_json::from_reader(file)
            .map_err(|e| format!("invalid REGIONAL_WORKER_ROUTES at line {}", e.line()))?;
        let mut selected = HashMap::new();
        let mut profiles = HashMap::new();
        for route in routes {
            if !valid_tenant(&route.tenant) || !valid_tenant(&route.pool) {
                return Err("invalid route tenant or pool".into());
            }
            let known = matches!(route.profile.as_str(), "host" | "inline" | "busybox")
                || Profile::ALL
                    .iter()
                    .any(|profile| profile.name() == route.profile);
            if !known
                || profiles
                    .insert(route.pool.clone(), route.profile.clone())
                    .is_some_and(|old| old != route.profile)
            {
                return Err("invalid or conflicting worker pool profile".into());
            }
            let key = if let Some(name) = &route.agent {
                if !valid_tenant(name) && !regional_jobs::is_scratch(name) {
                    return Err("invalid agent route".into());
                }
                format!("agent/{}/{name}", route.tenant)
            } else {
                route.tenant.clone()
            };
            if selected.insert(key, route.pool).is_some() {
                return Err("duplicate worker route".into());
            }
        }
        Ok(Self { selected, profiles })
    }

    fn check(&self, pool: &str, profile: &str) -> Result<()> {
        if self.profiles.get(pool).map(String::as_str) != Some(profile) {
            return Err("worker pool is absent or incompatible with its configured profile".into());
        }
        Ok(())
    }

    fn pool(&self, key: &str) -> Option<&str> {
        let (tenant, name) = key.strip_prefix("agent/")?.split_once('/')?;
        if name.is_empty() || name.contains('/') {
            return None;
        }
        self.selected
            .get(key)
            .or_else(|| self.selected.get(tenant))
            .map(String::as_str)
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
        let routes = Routes::parse(RULES.as_bytes()).unwrap();
        assert_eq!(routes.pool("agent/a/demo"), Some("west"));
        assert_eq!(routes.pool("agent/a/web"), Some("east"));
        assert_eq!(routes.pool("agent/b/demo"), Some("east"));
        assert_eq!(routes.pool("agent/missing/demo"), None);
        assert_eq!(routes.pool("approval/b/demo"), None);
        assert_eq!(routes.pool("agent/b/"), None);
        assert_eq!(routes.pool("agent/b/demo/other"), None);
        let local = Dispatch::Routed {
            routes,
            pools: HashMap::from([("west".to_string(), None)]),
        };
        assert!(local.select("agent/a/demo").unwrap().assigned);
        assert!(local.select("agent/a/web").is_none());
        assert!(local.select("agent/b/demo").is_none());
    }

    #[test]
    fn heartbeat_routes_preserve_exclusions_and_enforce_guest_grants() {
        let dir = tempfile::tempdir().unwrap();
        let runner = dir.path().join("runner");
        std::fs::write(&runner, "test").unwrap();
        let config = dir.path().join("config.json");
        let db = dir.path().join("workspace.sqlite");
        let cfg = serde_json::json!({"embedded_v8":runner,"tenants":["a"],"workspace_db":db});
        std::fs::write(&config, cfg.to_string()).unwrap();
        let guest = guest::Config::from_file(&config, None).unwrap();
        let image = serde_json::json!({"profile":"busybox","image_digest":guest.image_digest(),"memory_mib":64});
        let rules = RULES.replace("python", "busybox").replace("bun", "busybox");
        let local = |pool: &str| Dispatch::Routed {
            routes: Routes::parse(rules.as_bytes()).unwrap(),
            pools: HashMap::from([(pool.to_owned(), Some(guest.clone()))]),
        };
        assert_eq!(
            local("west").advertised(),
            serde_json::json!({
                "a":image,"agent/a/web":null
            })
        );
        assert_eq!(
            local("east").advertised(),
            serde_json::json!({
                "agent/a/web":image
            })
        );
        assert_eq!(
            Dispatch::Unrouted(Some(Box::new(guest))).advertised(),
            serde_json::json!({"a":image})
        );
        assert_eq!(Dispatch::Unrouted(None).advertised(), serde_json::json!({}));
    }

    #[test]
    fn browser_work_requires_a_matching_profile() {
        let routes = br#"[{"tenant":"a","pool":"browser","profile":"chromium"}]"#;
        let rules = Routes::parse(&routes[..]).unwrap();
        assert!(rules.check("browser", "bun").is_err());
        assert!(rules.check("browser", "chromium").is_ok());
        assert_eq!(rules.pool("agent/a/preview"), Some("browser"));
    }

    #[test]
    fn shared_pools_require_complete_unique_compatible_bindings_and_one_store() {
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("runner");
        std::fs::write(&binary, "guest").unwrap();
        let guest = |name: &str| {
            let path = dir.path().join(name);
            let config = json!({"embedded_v8":binary,"tenants":["a"],"workspace_db":path.with_extension("sqlite")});
            std::fs::write(&path, config.to_string()).unwrap();
            path
        };
        let shell = guest("shell");
        let other = guest("other");
        let bind = |pool: &str, file: &std::path::Path| json!({"pool":pool,"guest_config":file});
        let check = |bindings: serde_json::Value| {
            let rules = RULES.replace("python", "busybox").replace("bun", "busybox");
            Dispatch::shared(
                Routes::parse(rules.as_bytes()).unwrap(),
                bindings.to_string().as_bytes(),
            )
        };
        let a = bind("west", &shell);
        let b = bind("east", &shell);
        assert!(check(json!([a, b])).is_ok());
        for bad in [
            json!([]),
            json!([a]),
            json!([a, a]),
            json!([a, bind("unknown", &shell)]),
            json!([a, bind("east", &other)]),
            json!([a, bind("east", std::path::Path::new("relative"))]),
        ] {
            assert!(check(bad).is_err());
        }
        assert!(Dispatch::shared(
            Routes::parse(RULES.as_bytes()).unwrap(),
            json!([a, b]).to_string().as_bytes()
        )
        .is_err());
    }

    #[test]
    fn bad_routes_and_wrong_profiles_fail_startup() {
        let routes = Routes::parse(RULES.as_bytes()).unwrap();
        assert!(routes.check("west", "bun").is_err());
        assert!(routes.check("unknown", "python").is_err());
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
            assert!(Routes::parse(bad.as_bytes()).is_err());
        }
    }
}
