use agent_driver::{Model, Reply, Result};
use serde_json::Value;
use std::{
    env,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

pub struct Models {
    inner: Box<dyn Model>,
    pub shutdown: Arc<AtomicBool>,
}
impl Model for Models {
    fn complete(&mut self, t: &Value, stop: &mut dyn FnMut() -> bool) -> Result<Reply> {
        self.inner
            .complete(t, &mut || self.shutdown.load(Ordering::Acquire) || stop())
    }
}

pub enum Mode {
    External,
    #[cfg(any(test, feature = "scripted-model"))]
    Demo,
    #[cfg(feature = "http-model")]
    Http(std::collections::HashMap<String, Provider>),
}

/// One tenant's model capability. The token is resolved from the deployment
/// environment at load time and is never formatted into errors or logs.
#[cfg(feature = "http-model")]
pub struct Provider {
    endpoint: String,
    token: String,
    model: String,
    pub max_requests: usize,
    max_tokens: u32,
    pub max_sandbox_calls: Option<usize>,
}

/// Deployment-owned per-tenant model capability (`REGIONAL_MODEL_CONFIG`).
#[cfg(feature = "http-model")]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderConfig {
    endpoint: String,
    token_env: String,
    model: String,
    max_requests: usize,
    max_tokens: u32,
    #[serde(default)]
    max_sandbox_calls: Option<usize>,
}

#[cfg(any(test, feature = "scripted-model", feature = "http-model"))]
pub const DEFAULT_MAX_REQUESTS: usize = 16;
#[cfg(feature = "http-model")]
pub const MAX_REQUESTS: usize = 64;
#[cfg(feature = "http-model")]
pub const MAX_SANDBOX_CALLS: usize = 16;
#[cfg(feature = "http-model")]
const LEGACY_ENV: [&str; 4] = [
    "REGIONAL_MODEL_ENDPOINT",
    "REGIONAL_MODEL_TOKEN",
    "REGIONAL_MODEL_NAME",
    "REGIONAL_MODEL_TENANT",
];

/// The model capability a turn may use for one tenant.
pub struct Capability {
    pub max_requests: usize,
    pub max_sandbox_calls: Option<usize>,
}

pub fn valid_tenant(tenant: &str) -> bool {
    // Matches the server's credential tenant grammar.
    (1..=64).contains(&tenant.len())
        && tenant
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

impl Mode {
    pub fn load() -> Result<Self> {
        let config = env::var_os("REGIONAL_MODEL_CONFIG");
        match env::var("REGIONAL_MODEL").as_deref() {
            Ok("external") if config.is_none() => Ok(Self::External),
            #[cfg(any(test, feature = "scripted-model"))]
            Ok("scripted") if config.is_none() => Ok(Self::Demo),
            Ok("scripted") if config.is_some() => Err("REGIONAL_MODEL_CONFIG requires REGIONAL_MODEL=http".into()),
            #[cfg(not(any(test, feature = "scripted-model")))]
            Ok("scripted") => Err("REGIONAL_MODEL=scripted requires the scripted-model feature".into()),
            #[cfg(feature = "http-model")]
            Ok("http") => {
                let legacy: Vec<_> = LEGACY_ENV
                    .into_iter()
                    .filter(|k| env::var_os(k).is_some())
                    .collect();
                let providers = match config {
                    Some(_) if !legacy.is_empty() => {
                        return Err(format!(
                            "REGIONAL_MODEL_CONFIG and legacy {} are mutually exclusive",
                            legacy.join(", ")
                        ))
                    }
                    Some(path) => {
                        let file = std::fs::File::open(path)
                            .map_err(|_| "cannot open REGIONAL_MODEL_CONFIG")?;
                        let raw: std::collections::HashMap<String, ProviderConfig> =
                            serde_json::from_reader(file).map_err(|e| {
                                format!("invalid REGIONAL_MODEL_CONFIG at line {}", e.line())
                            })?;
                        raw.into_iter()
                            .map(|(tenant, c)| {
                                let token = env::var(&c.token_env).map_err(|_| {
                                    format!("tenant {tenant}: missing {}", c.token_env)
                                })?;
                                Ok((
                                    tenant,
                                    Provider {
                                        endpoint: c.endpoint,
                                        token,
                                        model: c.model,
                                        max_requests: c.max_requests,
                                        max_tokens: c.max_tokens,
                                        max_sandbox_calls: c.max_sandbox_calls,
                                    },
                                ))
                            })
                            .collect::<Result<_>>()?
                    }
                    None => std::collections::HashMap::from([(
                        setting("REGIONAL_MODEL_TENANT").map_err(|_| {
                            "REGIONAL_MODEL=http requires REGIONAL_MODEL_TENANT or REGIONAL_MODEL_CONFIG"
                        })?,
                        Provider {
                            endpoint: setting("REGIONAL_MODEL_ENDPOINT")?,
                            token: setting("REGIONAL_MODEL_TOKEN")?,
                            model: setting("REGIONAL_MODEL_NAME")?,
                            max_requests: DEFAULT_MAX_REQUESTS,
                            max_tokens: 1024,
                            max_sandbox_calls: None,
                        },
                    )]),
                };
                Self::http(providers)
            }
            _ => Err(
                "set REGIONAL_MODEL=external, http (http-model feature) or scripted (scripted-model feature)"
                    .into(),
            ),
        }
    }

    /// Validate every tenant entry, including endpoint and limits, without
    /// echoing any secret value.
    #[cfg(feature = "http-model")]
    pub fn http(providers: std::collections::HashMap<String, Provider>) -> Result<Self> {
        if providers.is_empty() {
            return Err("model configuration lists no tenant".into());
        }
        for (tenant, p) in &providers {
            if !valid_tenant(tenant) {
                return Err("model configuration has an invalid tenant name".into());
            }
            if !(1..=MAX_REQUESTS).contains(&p.max_requests) {
                return Err(format!(
                    "tenant {tenant}: max_requests must be 1..={MAX_REQUESTS}"
                ));
            }
            if p.max_sandbox_calls
                .is_some_and(|n| !(0..=MAX_SANDBOX_CALLS).contains(&n))
            {
                return Err(format!(
                    "tenant {tenant}: max_sandbox_calls must be 0..={MAX_SANDBOX_CALLS}"
                ));
            }
            p.chat(false).map_err(|e| format!("tenant {tenant}: {e}"))?;
        }
        Ok(Self::Http(providers))
    }

    /// Select by tenant before any claim. A missing local grant never
    /// authorizes a provider request.
    pub fn capability(&self, _tenant: &str) -> Option<Capability> {
        match self {
            Self::External => None,
            #[cfg(any(test, feature = "scripted-model"))]
            Self::Demo => Some(Capability {
                max_requests: DEFAULT_MAX_REQUESTS,
                max_sandbox_calls: None,
            }),
            #[cfg(feature = "http-model")]
            Self::Http(providers) => providers.get(_tenant).map(|p| Capability {
                max_requests: p.max_requests,
                max_sandbox_calls: p.max_sandbox_calls,
            }),
        }
    }

    pub fn model(
        &self,
        _tenant: &str,
        _sandbox_tools: bool,
        _github_tools: bool,
    ) -> Result<Models> {
        Ok(Models {
            shutdown: Default::default(),
            inner: match self {
                Self::External => Box::new(agent_driver::Provider(missing_model)),
                #[cfg(any(test, feature = "scripted-model"))]
                Self::Demo => Box::new(agent_driver::Provider(crate::scripted_model::reply)),
                #[cfg(feature = "http-model")]
                Self::Http(providers) => match providers.get(_tenant) {
                    Some(p) => Box::new(p.chat(_sandbox_tools)?.with_github_tools(_github_tools)),
                    // Never reached through the driver: an unconfigured tenant
                    // gets a zero model budget, so no call is ever claimed.
                    None => Box::new(agent_driver::Provider(missing_model)),
                },
            },
        })
    }
}
#[cfg(feature = "http-model")]
impl Provider {
    #[cfg(test)]
    pub fn fixture(endpoint: &str, max_requests: usize, max_sandbox_calls: Option<usize>) -> Self {
        Self {
            endpoint: endpoint.into(),
            token: "fixture-secret".into(),
            model: "fixture".into(),
            max_requests,
            max_tokens: 1024,
            max_sandbox_calls,
        }
    }
    fn chat(&self, sandbox_tools: bool) -> Result<agent_driver::http::ChatModel> {
        Ok(agent_driver::http::ChatModel::new(
            &self.endpoint,
            self.token.clone(),
            self.model.clone(),
            self.max_tokens,
        )?
        .with_sandbox_tools(sandbox_tools))
    }
}
fn missing_model(_: &Value, _: &mut dyn FnMut() -> bool) -> Result<Reply> {
    Err("tenant has no model capability".into())
}

#[cfg(feature = "http-model")]
fn setting(key: &str) -> Result<String> {
    env::var(key).map_err(|_| format!("missing {key}"))
}
