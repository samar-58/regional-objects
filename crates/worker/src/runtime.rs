//! The effect worker needs only these operations on the object owner.
use agent_driver::Result;
use regional_runtime::{ObjectKey, Runtime};
use reqwest::{
    blocking::{Client, RequestBuilder},
    redirect::Policy,
    StatusCode, Url,
};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use std::{env, path::Path, sync::Arc, time::Duration};

pub(crate) trait WorkerRuntime: Send + Sync {
    fn max_command_bytes(&self) -> usize;
    fn inspect(&self, key: &str) -> Result<Option<Value>>;
    fn send_fresh(&self, key: &str, event_id: &str, command: Value) -> Result<(bool, Value)>;
    fn ready_agents(&self, now: i64) -> Result<Vec<String>>;
}

pub(crate) struct Local(pub Runtime);

impl WorkerRuntime for Local {
    fn max_command_bytes(&self) -> usize {
        self.0.limits().max_command_bytes
    }
    fn inspect(&self, key: &str) -> Result<Option<Value>> {
        self.0.inspect(key).map_err(|e| e.to_string())
    }
    fn send_fresh(&self, key: &str, event_id: &str, command: Value) -> Result<(bool, Value)> {
        self.0
            .send_fresh(key, event_id, command)
            .map_err(|e| e.to_string())
    }
    fn ready_agents(&self, now: i64) -> Result<Vec<String>> {
        // Standalone deployments can recover even while the HTTP server is
        // absent. Competing schedulers consume the same durable alarm once.
        match self.0.tick_agent_alarms(now) {
            Err(error) => eprintln!("worker alarm scan: {error}"),
            Ok(report) => {
                for (key, error) in report.failures {
                    eprintln!("worker alarm {key}: {error}");
                }
            }
        }
        self.0.ready_agents(now).map_err(|e| e.to_string())
    }
}

pub(crate) struct Remote {
    client: Client,
    base: String,
    token: String,
    limits: Limits,
}

#[derive(Deserialize)]
struct Limits {
    max_command_bytes: usize,
}

#[derive(Deserialize)]
struct SendReply {
    fresh: bool,
    receipt: Value,
}

#[derive(Deserialize)]
struct ErrorReply {
    error: String,
    retryable: bool,
}

enum Failure {
    Transport(reqwest::Error),
    Http(StatusCode, ErrorReply),
    Invalid(String),
}

impl Failure {
    fn message(self) -> String {
        match self {
            Self::Transport(e) => format!("runtime transport: {e}"),
            Self::Http(status, error) => format!(
                "runtime HTTP {status}: {} (retryable={})",
                error.error, error.retryable
            ),
            Self::Invalid(message) => message,
        }
    }
    fn retry_send(&self) -> bool {
        match self {
            Self::Transport(_) => true,
            Self::Http(_, error) => {
                error.retryable && matches!(error.error.as_str(), "unconfirmed" | "request_timeout")
            }
            Self::Invalid(_) => false,
        }
    }
}

fn response<T: DeserializeOwned>(request: RequestBuilder) -> std::result::Result<T, Failure> {
    let reply = request.send().map_err(Failure::Transport)?;
    let status = reply.status();
    // Reading the response can also fail after a committed turn.
    let bytes = reply.bytes().map_err(Failure::Transport)?;
    if !status.is_success() {
        let error = serde_json::from_slice(&bytes)
            .map_err(|_| Failure::Invalid(format!("runtime HTTP {status}")))?;
        return Err(Failure::Http(status, error));
    }
    serde_json::from_slice(&bytes)
        .map_err(|e| Failure::Invalid(format!("invalid runtime response: {e}")))
}

impl Remote {
    fn connect(base: &str, token: String) -> Result<Self> {
        let url = Url::parse(base).map_err(|_| "invalid REGIONAL_RUNTIME_URL")?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.has_host()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("REGIONAL_RUNTIME_URL requires an HTTP(S) base URL".into());
        }
        if token.len() < 32 || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("invalid REGIONAL_WORKER_TOKEN".into());
        }
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(35))
            .redirect(Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|e| e.to_string())?;
        let base = format!("{}/internal/v1", url.as_str().trim_end_matches('/'));
        let limits = response(client.get(format!("{base}/limits")).bearer_auth(&token))
            .map_err(Failure::message)?;
        Ok(Self {
            client,
            base,
            token,
            limits,
        })
    }

    fn object_url(&self, key: &str) -> Result<String> {
        let key = ObjectKey::parse(key).map_err(|e| e.to_string())?;
        Ok(format!("{}/objects/{}", self.base, key.as_str()))
    }
}

impl WorkerRuntime for Remote {
    fn max_command_bytes(&self) -> usize {
        self.limits.max_command_bytes
    }
    fn inspect(&self, key: &str) -> Result<Option<Value>> {
        match response(
            self.client
                .get(self.object_url(key)?)
                .bearer_auth(&self.token),
        ) {
            Ok(value) => Ok(Some(value)),
            Err(Failure::Http(StatusCode::NOT_FOUND, e)) if e.error == "not_found" => Ok(None),
            Err(e) => Err(e.message()),
        }
    }
    fn send_fresh(&self, key: &str, event_id: &str, command: Value) -> Result<(bool, Value)> {
        let url = format!("{}/send", self.object_url(key)?);
        let body = json!({"event_id":event_id, "command":command});
        let send =
            || response::<SendReply>(self.client.post(&url).bearer_auth(&self.token).json(&body));
        let reply = match send() {
            Err(e) if e.retry_send() => send(),
            outcome => outcome,
        }
        .map_err(Failure::message)?;
        Ok((reply.fresh, reply.receipt))
    }
    fn ready_agents(&self, now: i64) -> Result<Vec<String>> {
        response(
            self.client
                .get(format!("{}/ready-agents", self.base))
                .bearer_auth(&self.token)
                .query(&[("now", now)]),
        )
        .map_err(Failure::message)
    }
}

pub(crate) enum RuntimeConfig {
    Local,
    Remote { url: String, token: String },
}

impl RuntimeConfig {
    pub(crate) fn from_env() -> Result<Self> {
        let optional = |name| match env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(env::VarError::NotPresent) => Ok(None),
            Err(_) => Err(format!("invalid {name}")),
        };
        match (
            optional("REGIONAL_RUNTIME_URL")?,
            optional("REGIONAL_WORKER_TOKEN")?,
        ) {
            (Some(url), Some(token)) => Ok(Self::Remote { url, token }),
            (None, None) => Ok(Self::Local),
            _ => Err("REGIONAL_RUNTIME_URL and REGIONAL_WORKER_TOKEN must be set together".into()),
        }
    }

    pub(crate) fn open(self, db: &Path) -> Result<Arc<dyn WorkerRuntime>> {
        match self {
            Self::Remote { url, token } => Ok(Arc::new(Remote::connect(&url, token)?)),
            Self::Local => {
                let runtime =
                    crate::backend::open(db, Default::default()).map_err(|e| e.to_string())?;
                Ok(Arc::new(Local(runtime)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Object;
    use agent_driver::{Receipt, Runtime as _};
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::{TcpListener, TcpStream},
        thread,
    };

    fn read_request(stream: &TcpStream) -> (String, Vec<u8>) {
        let mut reader = BufReader::new(stream);
        let mut request = String::new();
        reader.read_line(&mut request).unwrap();
        let mut length = 0;
        loop {
            let mut header = String::new();
            reader.read_line(&mut header).unwrap();
            if header == "\r\n" {
                break;
            }
            let (key, value) = header.split_once(':').unwrap();
            if key.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        (request, body)
    }

    fn reply(mut stream: TcpStream, body: &str) {
        write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
    }

    #[test]
    fn lost_claim_reply_retries_the_identical_event_and_reports_replayed() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let fixture = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            assert!(read_request(&stream)
                .0
                .starts_with("GET /internal/v1/limits "));
            reply(stream, r#"{"max_command_bytes":65536}"#);

            let (stream, _) = listener.accept().unwrap();
            let first = read_request(&stream);
            assert!(first
                .0
                .starts_with("POST /internal/v1/objects/agent/a/job/send "));
            assert_eq!(
                serde_json::from_slice::<Value>(&first.1).unwrap(),
                json!({"event_id":"same","command":{"op":"claim","call_id":"r:1"}})
            );
            // Simulate a commit followed by a truncated successful response.
            let mut stream = stream;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
                .unwrap();
            drop(stream);

            let (stream, _) = listener.accept().unwrap();
            assert_eq!(read_request(&stream), first);
            reply(
                stream,
                r#"{"fresh":false,"receipt":{"reply":{"claimed":true}}}"#,
            );
        });
        let mut object = Object {
            key: "agent/a/job".into(),
            runtime: Arc::new(Remote::connect(&url, "w".repeat(32)).unwrap()),
        };
        assert!(matches!(
            object
                .send("same", json!({"op":"claim","call_id":"r:1"}))
                .unwrap(),
            Receipt::Replayed
        ));
        fixture.join().unwrap();
    }
}
