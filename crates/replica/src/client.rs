//! Blocking HTTP client implementing [`Replica`] over keep-alive pooled
//! connections.

use std::time::Duration;

use regional_log::{
    AppendReply, AppendRequest, Base, Epoch, InstallReply, InstallRequest, KeyHint, Replica,
    ReplicaError, SealReply, Seq, Stored,
};
use reqwest::{
    blocking::Client,
    header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_TYPE},
    redirect::Policy,
    StatusCode,
};

use crate::wire;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(4);
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const POOL_MAX_IDLE_PER_HOST: usize = 64;
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// Blocking HTTP client for a remote `regional-replica` server.
#[derive(Clone)]
pub struct HttpReplica {
    client: Client,
    seal_url: String,
    append_url: String,
    install_url: String,
    base_url: String,
    read_url: String,
    due_url: String,
    hints_url: String,
}

impl HttpReplica {
    /// Create a new client targeting `base_url` (e.g. `http://127.0.0.1:8081`)
    /// with a default request timeout of 4 seconds.
    pub fn new(base_url: &str, token: &str) -> Result<Self, String> {
        Self::with_timeout(base_url, token, DEFAULT_TIMEOUT)
    }

    /// Create a new client with a custom per-request timeout.
    pub fn with_timeout(base_url: &str, token: &str, timeout: Duration) -> Result<Self, String> {
        let base = base_url.trim_end_matches('/');
        if !(base.starts_with("http://") || base.starts_with("https://")) {
            return Err(format!("invalid replica URL: {base_url}"));
        }
        if token.is_empty() {
            return Err("replica bearer token must not be empty".into());
        }

        let mut headers = HeaderMap::new();
        let mut auth = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| "invalid characters in bearer token".to_owned())?;
        auth.set_sensitive(true);
        headers.insert(AUTHORIZATION, auth);
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );

        let connect_timeout = timeout.min(DEFAULT_CONNECT_TIMEOUT);
        let client = Client::builder()
            .default_headers(headers)
            .timeout(timeout)
            .connect_timeout(connect_timeout)
            .pool_max_idle_per_host(POOL_MAX_IDLE_PER_HOST)
            .pool_idle_timeout(POOL_IDLE_TIMEOUT)
            .tcp_nodelay(true)
            .redirect(Policy::none())
            .build()
            .map_err(|e| format!("build http client: {e}"))?;

        Ok(Self {
            client,
            seal_url: format!("{base}/v1/seal"),
            append_url: format!("{base}/v1/append"),
            install_url: format!("{base}/v1/install"),
            base_url: format!("{base}/v1/base"),
            read_url: format!("{base}/v1/read"),
            due_url: format!("{base}/v1/due"),
            hints_url: format!("{base}/v1/hints"),
        })
    }

    fn post(&self, url: &str, body: Vec<u8>) -> Result<Vec<u8>, ReplicaError> {
        let resp = self
            .client
            .post(url)
            .body(body)
            .send()
            .map_err(|e| ReplicaError::Unavailable(format!("http transport: {e}")))?;

        let status = resp.status();
        let bytes = resp
            .bytes()
            .map_err(|e| ReplicaError::Unavailable(format!("http read body: {e}")))?;

        match status {
            StatusCode::OK => Ok(bytes.to_vec()),
            StatusCode::BAD_REQUEST | StatusCode::PAYLOAD_TOO_LARGE => {
                let msg = String::from_utf8_lossy(&bytes).into_owned();
                Err(ReplicaError::Invalid(if msg.is_empty() {
                    format!("http {}", status.as_u16())
                } else {
                    msg
                }))
            }
            _ => {
                let msg = String::from_utf8_lossy(&bytes);
                Err(ReplicaError::Unavailable(if msg.is_empty() {
                    format!("http {}", status.as_u16())
                } else {
                    format!("http {}: {msg}", status.as_u16())
                }))
            }
        }
    }
}

impl Replica for HttpReplica {
    fn seal(&self, key: &str, epoch: Epoch) -> Result<SealReply, ReplicaError> {
        let body =
            wire::encode_seal_req(key, epoch).map_err(|e| ReplicaError::Invalid(e.to_string()))?;
        let resp = self.post(&self.seal_url, body)?;
        wire::decode_seal_reply(&resp)
            .map_err(|e| ReplicaError::Unavailable(format!("malformed seal reply: {e}")))
    }

    fn append(&self, key: &str, req: &AppendRequest) -> Result<AppendReply, ReplicaError> {
        let body =
            wire::encode_append_req(key, req).map_err(|e| ReplicaError::Invalid(e.to_string()))?;
        let resp = self.post(&self.append_url, body)?;
        wire::decode_append_reply(&resp)
            .map_err(|e| ReplicaError::Unavailable(format!("malformed append reply: {e}")))
    }

    fn install(&self, key: &str, req: &InstallRequest) -> Result<InstallReply, ReplicaError> {
        let body =
            wire::encode_install_req(key, req).map_err(|e| ReplicaError::Invalid(e.to_string()))?;
        let resp = self.post(&self.install_url, body)?;
        wire::decode_install_reply(&resp)
            .map_err(|e| ReplicaError::Unavailable(format!("malformed install reply: {e}")))
    }

    fn base(&self, key: &str) -> Result<Option<Base>, ReplicaError> {
        let body = wire::encode_base_req(key).map_err(|e| ReplicaError::Invalid(e.to_string()))?;
        let resp = self.post(&self.base_url, body)?;
        let base = wire::decode_base_reply(&resp)
            .map_err(|e| ReplicaError::Unavailable(format!("malformed base reply: {e}")))?;
        if let Some(b) = &base {
            b.verify()
                .map_err(|e| ReplicaError::Unavailable(format!("corrupt base reply: {e}")))?;
        }
        Ok(base)
    }

    fn read(&self, key: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
        let body = wire::encode_read_req(key, from, max)
            .map_err(|e| ReplicaError::Invalid(e.to_string()))?;
        let resp = self.post(&self.read_url, body)?;
        wire::decode_read_reply(&resp)
            .map_err(|e| ReplicaError::Unavailable(format!("malformed read reply: {e}")))
    }

    fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
        let body = wire::encode_due_req(now, limit);
        let resp = self.post(&self.due_url, body)?;
        wire::decode_due_reply(&resp)
            .map_err(|e| ReplicaError::Unavailable(format!("malformed due reply: {e}")))
    }

    fn hints(&self, keys: &[String]) -> Result<Vec<Option<KeyHint>>, ReplicaError> {
        let body =
            wire::encode_hints_req(keys).map_err(|e| ReplicaError::Invalid(e.to_string()))?;
        let resp = self.post(&self.hints_url, body)?;
        let hints = wire::decode_hints_reply(&resp)
            .map_err(|e| ReplicaError::Unavailable(format!("malformed hints reply: {e}")))?;
        if hints.len() != keys.len() {
            return Err(ReplicaError::Unavailable(format!(
                "malformed hints reply: expected {} items, got {}",
                keys.len(),
                hints.len()
            )));
        }
        Ok(hints)
    }
}
