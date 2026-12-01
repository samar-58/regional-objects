use super::*;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;

#[test]
fn accepted_command_with_lost_reply_is_recovered_without_replay() {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", socket.local_addr().unwrap());
    let adapter = Daytona::new(HashMap::from([(
        "alpha".into(),
        Deployment {
            api: base.clone(),
            toolbox: format!("{base}/toolbox"),
            snapshot: "trusted".into(),
            target: "local".into(),
            token: "fixture".into(),
        },
    )]))
    .unwrap();
    assert!(matches!(adapter.plan("other"), Err(Error::Denied)));
    let execution = adapter.plan("alpha").unwrap();
    let name = execution.name.clone();
    let server = std::thread::spawn(move || {
        let sandbox=json!({"id":"fixture-id","name":name,"networkBlockAll":true,"cpu":1,"memory":1,"disk":3,"public":false,"state":"started","labels":{"ro-tenant":"alpha","ro-execution":name}}).to_string();
        let by_name = format!("GET /sandbox/{name}");
        let session = format!("/toolbox/fixture-id/process/session/{name}");
        for (expected, reply) in [
            ("POST /sandbox".into(), Some("{}".into())),
            (by_name.clone(), Some(sandbox.clone())),
            (
                "POST /toolbox/fixture-id/process/session".into(),
                Some("{}".into()),
            ),
            (format!("POST {session}/exec"), None),
            (by_name.clone(), Some(sandbox.clone())),
            (
                format!("GET {session}"),
                Some(json!({"sessionId":name,"commands":[{"id":"cmd1","exitCode":0}]}).to_string()),
            ),
            (by_name.clone(), Some(sandbox.clone())),
            (
                format!("GET {session}/command/cmd1/logs"),
                Some("x".repeat(32769)),
            ),
            (by_name.clone(), Some(sandbox)),
            ("DELETE /sandbox/fixture-id".into(), None),
            (by_name, None),
        ] {
            let (mut stream, _) = socket.accept().unwrap();
            let mut r = BufReader::new(&stream);
            let mut line = String::new();
            r.read_line(&mut line).unwrap();
            assert_eq!(line.trim_end(), format!("{expected} HTTP/1.1"));
            let mut length = 0;
            loop {
                line.clear();
                r.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some(n) = line.to_lowercase().strip_prefix("content-length: ") {
                    length = n.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            r.read_exact(&mut body).unwrap();
            if expected == "POST /sandbox" {
                let b: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(b["env"], json!({}));
                assert_eq!(b["ttlMinutes"], 5);
                assert_eq!(b["networkBlockAll"], true);
            }
            if let Some(data) = reply {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{data}",
                    data.len()
                )
                .unwrap();
            } else if expected.starts_with("GET ") {
                write!(
                    stream,
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"
                )
                .unwrap();
            }
        }
    });
    adapter.allocate(&execution).unwrap();
    let prepared = adapter.prepare(&execution).unwrap().unwrap();
    assert_eq!(prepared.sandbox_id(), "fixture-id");
    assert_eq!(adapter.submit(prepared, "printf test"), Err(Error::Unknown));
    assert_eq!(
        adapter.lookup(&execution),
        Ok(Outcome::Finished {
            command_id: "cmd1".into(),
            exit_code: 0
        })
    );
    assert_eq!(adapter.logs(&execution, "cmd1"), Err(Error::TooLarge));
    assert_eq!(adapter.cleanup(&execution), Err(Error::Unknown));
    assert_eq!(adapter.absent(&execution), Ok(true));
    server.join().unwrap();
}
