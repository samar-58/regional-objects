//! Loopback provider on 127.0.0.1 that records every submission. It serves a
//! scripted model (replies derived from the durable transcript, like the
//! worker's scripted mode) and a fake sandbox service with one dedicated
//! session per execution, supporting allocate, submit, lookup and delete.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};

#[derive(Default)]
pub struct Ledger {
    /// (kind, key, call_id) -> submissions observed.
    pub submissions: BTreeMap<(String, String, String), u64>,
    /// execution name -> (sandbox_id, command record)
    pub sessions: BTreeMap<String, Session>,
    pub requests: BTreeMap<String, u64>,
}

#[derive(Clone)]
pub struct Session {
    pub sandbox_id: String,
    pub command: Option<(String, String)>, // (command_id, call_id)
    pub deleted: bool,
}

pub struct Provider {
    pub addr: SocketAddr,
    pub ledger: Arc<Mutex<Ledger>>,
}

pub struct Delays {
    pub model: Duration,
    pub sandbox: Duration,
}

impl Provider {
    pub fn start(delays: Delays) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let ledger = Arc::new(Mutex::new(Ledger::default()));
        let l = ledger.clone();
        let delays = Arc::new(delays);
        std::thread::Builder::new()
            .name("provider".into())
            .spawn(move || {
                for stream in listener.incoming().flatten() {
                    let (l, d) = (l.clone(), delays.clone());
                    std::thread::spawn(move || {
                        let _ = serve(stream, &l, &d);
                    });
                }
            })?;
        Ok(Self { addr, ledger })
    }

    pub fn submissions(&self, kind: &str) -> Vec<((String, String), u64)> {
        self.ledger
            .lock()
            .unwrap()
            .submissions
            .iter()
            .filter(|((k, _, _), _)| k == kind)
            .map(|((_, key, call), n)| ((key.clone(), call.clone()), *n))
            .collect()
    }
}

fn serve(stream: TcpStream, ledger: &Mutex<Ledger>, delays: &Delays) -> std::io::Result<()> {
    stream.set_nodelay(true)?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let path = line.split_whitespace().nth(1).unwrap_or("/").to_owned();
    let mut length = 0usize;
    loop {
        let mut h = String::new();
        reader.read_line(&mut h)?;
        if h.trim().is_empty() {
            break;
        }
        if let Some((k, v)) = h.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                length = v.trim().parse().unwrap_or(0);
            }
        }
    }
    let mut body = vec![0; length.min(1 << 20)];
    reader.read_exact(&mut body)?;
    let req: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let (status, reply) = handle(&path, &req, ledger, delays);
    let bytes = reply.to_string();
    let mut out = stream;
    write!(
        out,
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{bytes}",
        bytes.len()
    )?;
    out.flush()
}

fn s(v: &Value, k: &str) -> String {
    v[k].as_str().unwrap_or_default().to_owned()
}

fn handle(
    path: &str,
    req: &Value,
    ledger: &Mutex<Ledger>,
    delays: &Delays,
) -> (&'static str, Value) {
    *ledger
        .lock()
        .unwrap()
        .requests
        .entry(path.to_owned())
        .or_default() += 1;
    match path {
        "/model" => {
            std::thread::sleep(delays.model);
            {
                let mut l = ledger.lock().unwrap();
                *l.submissions
                    .entry(("model".into(), s(req, "key"), s(req, "call_id")))
                    .or_default() += 1;
            }
            ("200 OK", script(&req["transcript"]))
        }
        "/sandbox/allocate" => {
            let name = s(req, "name");
            let mut l = ledger.lock().unwrap();
            let id = format!("sbx-{}", l.sessions.len() + 1);
            let session = l.sessions.entry(name).or_insert(Session {
                sandbox_id: id,
                command: None,
                deleted: false,
            });
            ("200 OK", json!({"sandbox_id": session.sandbox_id}))
        }
        "/sandbox/submit" => {
            std::thread::sleep(delays.sandbox);
            let name = s(req, "name");
            let mut l = ledger.lock().unwrap();
            *l.submissions
                .entry(("sandbox".into(), s(req, "key"), s(req, "call_id")))
                .or_default() += 1;
            let Some(session) = l.sessions.get_mut(&name) else {
                return ("404 Not Found", json!({"error":"no session"}));
            };
            if session.command.is_some() {
                // A dedicated session admits a single command.
                return (
                    "409 Conflict",
                    json!({"error":"session already has a command"}),
                );
            }
            let id = format!("cmd-{}", session.sandbox_id);
            session.command = Some((id.clone(), s(req, "call_id")));
            ("200 OK", json!({"command_id": id}))
        }
        "/sandbox/lookup" => {
            let l = ledger.lock().unwrap();
            match l.sessions.get(&s(req, "name")) {
                Some(Session {
                    command: Some((id, _)),
                    deleted: false,
                    ..
                }) => (
                    "200 OK",
                    json!({"state":"finished","command_id":id,"exit_code":0,"logs":"job finished"}),
                ),
                Some(Session { deleted: false, .. }) => ("200 OK", json!({"state":"idle"})),
                _ => ("404 Not Found", json!({"state":"absent"})),
            }
        }
        "/sandbox/delete" => {
            let mut l = ledger.lock().unwrap();
            if let Some(session) = l.sessions.get_mut(&s(req, "name")) {
                session.deleted = true;
            }
            ("200 OK", json!({"deleted":true}))
        }
        _ => ("404 Not Found", json!({"error":"unknown route"})),
    }
}

/// Deterministic reply from the durable transcript: the first user prompt
/// selects the script and the number of assistant entries selects the step.
pub fn script(transcript: &Value) -> Value {
    let entries = transcript.as_array().cloned().unwrap_or_default();
    let prompt = entries
        .first()
        .and_then(|e| e["text"].as_str())
        .unwrap_or_default()
        .to_owned();
    let step = entries.iter().filter(|e| e["role"] == "assistant").count();
    let filler = "x".repeat(384);
    if let Some(n) = prompt.strip_prefix("history:") {
        return match step {
            0 => json!({"text": format!("Recording note {n}."), "tools":[
                {"op":"write_file","path":format!("notes/{n}.md"),"content":format!("note {n} {filler}")}]}),
            _ => json!({"text": format!("Note {n} recorded."), "tools":[]}),
        };
    }
    match step {
        0 => json!({"text":"Plan drafted; deployment needs approval.","tools":[
            {"op":"write_file","path":"plan.md","content":format!("deploy plan {filler}")},
            {"op":"request_approval","prompt":"Deploy v2 to production?"}]}),
        1 => json!({"text":"Approved; running the deployment job.","tools":[
            {"op":"exec","command":"deploy --version 2"}]}),
        _ => json!({"text":"Deployment finished.","tools":[]}),
    }
}

/// Minimal HTTP/1.1 client for the loopback provider.
pub fn post(addr: SocketAddr, path: &str, body: &Value) -> Result<(u16, Value), String> {
    let mut stream =
        TcpStream::connect_timeout(&addr, Duration::from_secs(5)).map_err(|e| e.to_string())?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(|e| e.to_string())?;
    stream.set_nodelay(true).map_err(|e| e.to_string())?;
    let b = body.to_string();
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nhost: provider\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{b}",
        b.len()
    )
    .map_err(|e| e.to_string())?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).map_err(|e| e.to_string())?;
    let text = String::from_utf8_lossy(&buf);
    let (head, body) = text.split_once("\r\n\r\n").ok_or("malformed response")?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or("malformed status")?;
    Ok((
        status,
        serde_json::from_str(body).map_err(|e| e.to_string())?,
    ))
}
