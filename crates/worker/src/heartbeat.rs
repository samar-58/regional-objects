//! Optional advisory liveness, independent of work leases and durable receipts.
use crate::{event_id, routing::Dispatch};
use agent_driver::Result;
use reqwest::{blocking::Client, redirect::Policy, Url};
use serde_json::{json, Value};
use std::{
    collections::HashSet,
    env,
    sync::mpsc::{sync_channel, SyncSender},
    thread,
    time::{Duration, Instant},
};

pub(crate) struct Endpoint {
    pub client: Client,
    pub url: String,
    pub token: String,
}

impl Endpoint {
    pub fn local() -> Result<Option<Self>> {
        match (
            env::var("REGIONAL_HEARTBEAT_URL"),
            env::var("REGIONAL_HEARTBEAT_TOKEN"),
        ) {
            (Err(env::VarError::NotPresent), Err(env::VarError::NotPresent)) => Ok(None),
            (Ok(addr), Ok(token)) => Self::loopback(&addr, token).map(Some),
            _ => Err("set REGIONAL_HEARTBEAT_URL and REGIONAL_HEARTBEAT_TOKEN together".into()),
        }
    }

    fn loopback(addr: &str, token: String) -> Result<Self> {
        let url = Url::parse(addr).map_err(|_| "invalid REGIONAL_HEARTBEAT_URL")?;
        if url.scheme() != "http"
            || url.host_str() != Some("127.0.0.1")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || url.path() != "/"
        {
            return Err("REGIONAL_HEARTBEAT_URL must be http://127.0.0.1:PORT".into());
        }
        if !(32..=256).contains(&token.len()) || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("invalid REGIONAL_HEARTBEAT_TOKEN".into());
        }
        let client = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            client,
            url: format!("{url}internal/v1/heartbeat"),
            token,
        })
    }

    fn send(&self, snapshot: Value) {
        // Best effort. A network error must never block a claim, replay an
        // effect or leak the endpoint/token into a log.
        let sent = self
            .client
            .post(&self.url)
            .bearer_auth(&self.token)
            .timeout(Duration::from_secs(2))
            .json(&snapshot)
            .send();
        if !sent.is_ok_and(|reply| reply.status().is_success()) {
            eprintln!("worker heartbeat not acknowledged");
        }
    }
}

#[derive(Default)]
pub(crate) struct Reporter {
    tx: Option<SyncSender<Value>>,
    next: Option<Instant>,
    sample: Value,
    tenants: HashSet<String>,
    sequence: u64,
}

impl Reporter {
    pub fn start(endpoint: Option<Endpoint>, dispatch: &Dispatch, slots: usize) -> Result<Self> {
        let Some(endpoint) = endpoint else {
            return Ok(Self::default());
        };
        let routes = dispatch.advertised();
        let count = routes.as_object().unwrap().len();
        if count > 512 {
            eprintln!("worker heartbeat disabled: more than 512 advertised routes");
        }
        if !(1..=512).contains(&count) {
            return Ok(Self::default());
        }
        let tenants = routes
            .as_object()
            .unwrap()
            .keys()
            .map(|key| key.split('/').nth(1).unwrap_or(key).to_owned())
            .collect();
        let id = event_id()?;
        let (tx, rx) = sync_channel(1);
        thread::Builder::new()
            .name("worker-heartbeat".into())
            .spawn(move || {
                while let Ok(snapshot) = rx.recv() {
                    endpoint.send(snapshot);
                }
            })
            .map_err(|e| e.to_string())?;
        Ok(Self {
            tx: Some(tx),
            next: Some(Instant::now()),
            sample: json!({"id":id,"slots":slots,"routes":routes}),
            tenants,
            sequence: 0,
        })
    }

    pub fn due(&self) -> bool {
        self.next.is_some_and(|next| next <= Instant::now())
    }

    fn advertised(&self, key: &str) -> bool {
        let Some((tenant, name)) = key.strip_prefix("agent/").and_then(|k| k.split_once('/'))
        else {
            return false;
        };
        let routes = &self.sample["routes"];
        (crate::effects::valid_tenant(name) || regional_jobs::is_scratch(name))
            && routes.get(key).unwrap_or(&routes[tenant]).is_object()
    }

    pub fn queue(&self, keys: &[String]) -> Option<Vec<String>> {
        // Bound the sample, and never send names from an unrelated queue.
        if !self.due() {
            return None;
        }
        let queue: Vec<_> = keys
            .iter()
            .filter(|key| self.advertised(key))
            .take(513)
            .cloned()
            .collect();
        (queue.len() <= 512).then_some(queue)
    }

    pub fn observe<'a>(
        &mut self,
        paused: bool,
        active: impl Iterator<Item = &'a String>,
        queue: Option<Vec<String>>,
        available_mib: Option<u32>,
    ) {
        if !self.due() {
            return;
        }
        let mut running: Vec<_> = active.collect();
        self.sample["occupied"] = running.len().into();
        // An unadvertised turn can still occupy a tenant's scheduling slot.
        // Do not transmit its object name or any unrelated tenant.
        let mut blocked = Vec::new();
        running.retain(|key| {
            if self.advertised(key) {
                return true;
            }
            if let Some(tenant) = key.split('/').nth(1).filter(|t| self.tenants.contains(*t)) {
                blocked.push(tenant);
            }
            false
        });
        self.sequence += 1;
        self.sample["sequence"] = self.sequence.into();
        self.sample["paused"] = paused.into();
        self.sample["running"] = json!(running);
        self.sample["blocked"] = json!(blocked);
        self.sample["available_mib"] = json!(available_mib);
        self.sample["queued"] = json!(queue);
        if let Some(tx) = &self.tx {
            let _ = tx.try_send(self.sample.clone());
        }
        self.next = Some(Instant::now() + Duration::from_secs(5));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeat_samples_only_granted_routes_and_bounds_the_queue() {
        let (tx, rx) = sync_channel(1);
        let mut reporter = Reporter {
            tx: Some(tx),
            next: Some(Instant::now()),
            sample: json!({"routes":{"a":{},"agent/a/disabled":null}}),
            tenants: HashSet::from(["a".into()]),
            sequence: 0,
        };
        let keys = ["agent/a/build", "agent/a/disabled", "agent/b/private"].map(String::from);
        assert!(reporter.queue(&vec![keys[0].clone(); 513]).is_none());
        let queue = reporter.queue(&keys);
        reporter.observe(false, keys[1..].iter(), queue, Some(32));
        let data = rx.try_recv().unwrap();
        assert_eq!(data["queued"], json!(["agent/a/build"]));
        assert_eq!(data["running"], json!([]));
        assert_eq!(data["blocked"], json!(["a"]));
        assert_eq!(data["occupied"], 2);
        assert_eq!(data["available_mib"], 32);
        assert_eq!(data["sequence"], 1);
        assert!(!reporter.due());
        assert!(reporter.queue(&keys).is_none());
        reporter.observe(false, keys.iter(), None, None);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn heartbeat_local_transport_cannot_redirect_credentials() {
        let url = "http://127.0.0.1:8200";
        assert!(Endpoint::loopback(url, "short".into()).is_err());
        let token = "s".repeat(32);
        for bad in [
            "https://external.invalid",
            "http://localhost:4400",
            "http://user@127.0.0.1",
            "http://127.0.0.1/path",
            "http://127.0.0.1:8200?x",
        ] {
            assert!(Endpoint::loopback(bad, token.clone()).is_err());
        }
        assert_eq!(
            Endpoint::loopback(url, token).unwrap().url,
            format!("{url}/internal/v1/heartbeat")
        );
    }
}
