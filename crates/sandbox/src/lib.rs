//! Single-use Daytona execution. See README.md for the durable driver protocol.
use reqwest::{blocking::Client, redirect::Policy, Method, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::HashMap, io::Read, time::Duration};

/// Deployment-owned configuration. Both URLs include their API path prefix.
pub struct Deployment {
    pub api: String,
    pub toolbox: String,
    pub token: String,
    pub snapshot: String,
    pub target: String,
}

pub struct Daytona {
    client: Client,
    deployments: HashMap<String, Deployment>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Execution {
    pub tenant: String,
    pub name: String,
}

#[derive(Debug, PartialEq)]
pub enum Error {
    Invalid,
    Denied,
    Http(u16),
    Unknown,
    TooLarge,
}

#[derive(Debug, PartialEq)]
pub enum Outcome {
    Unknown,
    Running(String),
    Finished { command_id: String, exit_code: i64 },
}

pub struct Prepared {
    execution: Execution,
    sandbox_id: String,
}

fn segment(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
}

impl Daytona {
    pub fn new(deployments: HashMap<String, Deployment>) -> Result<Self, Error> {
        for (tenant, d) in &deployments {
            if !segment(tenant)
                || d.token.is_empty()
                || d.snapshot.is_empty()
                || d.target.is_empty()
            {
                return Err(Error::Invalid);
            }
            for base in [&d.api, &d.toolbox] {
                let u = Url::parse(base).map_err(|_| Error::Invalid)?;
                let fixture =
                    cfg!(test) && u.scheme() == "http" && u.host_str() == Some("127.0.0.1");
                if (!fixture && u.scheme() != "https")
                    || u.host_str().is_none()
                    || !u.username().is_empty()
                    || u.password().is_some()
                    || u.query().is_some()
                    || u.fragment().is_some()
                {
                    return Err(Error::Invalid);
                }
            }
        }
        let client = Client::builder()
            .redirect(Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| Error::Invalid)?;
        Ok(Self {
            client,
            deployments,
        })
    }

    pub fn authorized(&self, tenant: &str) -> bool {
        self.deployments.contains_key(tenant)
    }

    pub fn plan(&self, tenant: &str) -> Result<Execution, Error> {
        self.deployments.get(tenant).ok_or(Error::Denied)?;
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).map_err(|_| Error::Unknown)?;
        Ok(Execution {
            tenant: tenant.into(),
            name: format!("ro-{:032x}", u128::from_be_bytes(id)),
        })
    }

    fn config(&self, e: &Execution) -> Result<&Deployment, Error> {
        if !e
            .name
            .strip_prefix("ro-")
            .is_some_and(|s| s.len() == 32 && s.bytes().all(|c| c.is_ascii_hexdigit()))
        {
            return Err(Error::Invalid);
        }
        self.deployments.get(&e.tenant).ok_or(Error::Denied)
    }

    fn request(
        &self,
        d: &Deployment,
        method: Method,
        url: String,
        body: Option<Value>,
        cap: usize,
    ) -> Result<Vec<u8>, Error> {
        let mut req = self.client.request(method, url).bearer_auth(&d.token);
        if let Some(v) = body {
            req = req.json(&v);
        }
        let response = req.send().map_err(|_| Error::Unknown)?;
        if !response.status().is_success() {
            return Err(Error::Http(response.status().as_u16()));
        }
        let mut data = Vec::new();
        response
            .take(cap as u64 + 1)
            .read_to_end(&mut data)
            .map_err(|_| Error::Unknown)?;
        if data.len() > cap {
            return Err(Error::TooLarge);
        }
        Ok(data)
    }

    pub fn allocate(&self, e: &Execution) -> Result<(), Error> {
        let d = self.config(e)?;
        self.request(d,Method::POST,format!("{}/sandbox",d.api.trim_end_matches('/')),Some(json!({
            "name":e.name,"labels":{"ro-tenant":e.tenant,"ro-execution":e.name},"snapshot":d.snapshot,"target":d.target,
            "networkBlockAll":true,"public":false,"ttlMinutes":5,"autoStopInterval":2,"autoDeleteInterval":0,
            "cpu":1,"memory":1,"disk":3,"env":{}
        })),65536)?;
        Ok(())
    }

    fn sandbox(&self, e: &Execution) -> Result<Value, Error> {
        let d = self.config(e)?;
        let bytes = self.request(
            d,
            Method::GET,
            format!("{}/sandbox/{}", d.api.trim_end_matches('/'), e.name),
            None,
            65536,
        )?;
        let v: Value = serde_json::from_slice(&bytes).map_err(|_| Error::Unknown)?;
        if v["name"] != e.name
            || v["labels"]["ro-tenant"] != e.tenant
            || v["labels"]["ro-execution"] != e.name
            || !v["id"].as_str().is_some_and(segment)
        {
            return Err(Error::Denied);
        }
        Ok(v)
    }

    fn process_url(&self, e: &Execution, id: &str) -> Result<String, Error> {
        Ok(format!(
            "{}/{}/process/session",
            self.config(e)?.toolbox.trim_end_matches('/'),
            id
        ))
    }

    /// Returns None while Daytona is provisioning. On a lost session-create reply use lookup/cleanup.
    pub fn prepare(&self, e: &Execution) -> Result<Option<Prepared>, Error> {
        let v = self.sandbox(e)?;
        if v["state"] != "started" {
            return Ok(None);
        }
        if v["networkBlockAll"] != true
            || v["public"] != false
            || v["cpu"] != 1
            || v["memory"] != 1
            || v["disk"] != 3
        {
            return Err(Error::Denied);
        }
        let id = v["id"].as_str().ok_or(Error::Unknown)?;
        self.request(
            self.config(e)?,
            Method::POST,
            self.process_url(e, id)?,
            Some(json!({"sessionId":e.name})),
            65536,
        )?;
        Ok(Some(Prepared {
            execution: e.clone(),
            sandbox_id: id.into(),
        }))
    }

    pub fn submit(&self, p: Prepared, command: &str) -> Result<String, Error> {
        if command.is_empty() || command.len() > 16384 {
            return Err(Error::Invalid);
        }
        let e = &p.execution;
        let url = format!("{}/{}/exec", self.process_url(e, &p.sandbox_id)?, e.name);
        let bytes = self.request(
            self.config(e)?,
            Method::POST,
            url,
            Some(json!({"command":command,"runAsync":true})),
            65536,
        )?;
        let v: Value = serde_json::from_slice(&bytes).map_err(|_| Error::Unknown)?;
        v["cmdId"]
            .as_str()
            .filter(|id| segment(id))
            .map(str::to_owned)
            .ok_or(Error::Unknown)
    }

    pub fn lookup(&self, e: &Execution) -> Result<Outcome, Error> {
        let v = self.sandbox(e)?;
        let url = format!(
            "{}/{}",
            self.process_url(e, v["id"].as_str().ok_or(Error::Unknown)?)?,
            e.name
        );
        let bytes = self.request(self.config(e)?, Method::GET, url, None, 65536)?;
        let session: Value = serde_json::from_slice(&bytes).map_err(|_| Error::Unknown)?;
        let Some([cmd]) = session["commands"].as_array().map(Vec::as_slice) else {
            return Ok(Outcome::Unknown);
        };
        if session["sessionId"] != e.name {
            return Ok(Outcome::Unknown);
        }
        let id = cmd["id"]
            .as_str()
            .filter(|s| segment(s))
            .ok_or(Error::Unknown)?
            .into();
        Ok(match &cmd["exitCode"] {
            Value::Null => Outcome::Running(id),
            n => Outcome::Finished {
                command_id: id,
                exit_code: n.as_i64().ok_or(Error::Unknown)?,
            },
        })
    }

    /// Raw provider log representation. Oversize responses are discarded.
    pub fn logs(&self, e: &Execution, command_id: &str) -> Result<Vec<u8>, Error> {
        if !segment(command_id) {
            return Err(Error::Invalid);
        }
        let v = self.sandbox(e)?;
        let url = format!(
            "{}/{}/command/{}/logs",
            self.process_url(e, v["id"].as_str().ok_or(Error::Unknown)?)?,
            e.name,
            command_id
        );
        self.request(self.config(e)?, Method::GET, url, None, 32768)
    }

    /// Cancel or reclaim this execution's dedicated sandbox. Poll absent() to confirm.
    pub fn cleanup(&self, e: &Execution) -> Result<(), Error> {
        let v = self.sandbox(e)?;
        let d = self.config(e)?;
        self.request(
            d,
            Method::DELETE,
            format!(
                "{}/sandbox/{}",
                d.api.trim_end_matches('/'),
                v["id"].as_str().ok_or(Error::Unknown)?
            ),
            None,
            65536,
        )?;
        Ok(())
    }

    pub fn absent(&self, e: &Execution) -> Result<bool, Error> {
        match self.sandbox(e) {
            Ok(_) => Ok(false),
            Err(Error::Http(s)) if s == StatusCode::NOT_FOUND.as_u16() => Ok(true),
            Err(e) => Err(e),
        }
    }
}

impl Prepared {
    pub fn sandbox_id(&self) -> &str {
        &self.sandbox_id
    }
}

#[cfg(test)]
mod tests;

mod workspace;
pub use workspace::*;
