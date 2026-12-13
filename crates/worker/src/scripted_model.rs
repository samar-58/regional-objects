//! Deterministic model fixture for the worker demos and tests.
use agent_driver::{Reply, Result};
use serde_json::{json, Value};

pub fn reply(t: &Value, stop: &mut dyn FnMut() -> bool) -> Result<Reply> {
    if stop() {
        return Err("stopped".into());
    }
    let tools = if t.as_array().is_some_and(|a| a.len() == 1) {
        match t[0]["text"].as_str() {
            Some("demo:file") => vec![
                json!({"op":"write_file","path":"demo.txt","content":"hello"}),
                json!({"op":"read_file","path":"demo.txt"}),
            ],
            Some("demo:sandbox") => {
                vec![json!({"op":"exec","command":"echo hello"})]
            }
            Some("demo:approval") => {
                vec![json!({"op":"request_approval","prompt":"Approve the demo deploy?"})]
            }
            _ => vec![],
        }
    } else {
        vec![]
    };
    Ok(Reply {
        text: "Scripted reply".into(),
        tools,
    })
}
