use super::*;
use std::collections::BTreeMap;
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
            (
                format!("POST /toolbox/fixture-id/files/folder?path=%2Ftmp%2F{name}&mode=0700"),
                Some(String::new()),
            ),
            (
                format!(
                    "POST /toolbox/fixture-id/files/upload-v2?path=%2Ftmp%2F{name}%2Finput.txt"
                ),
                Some(String::new()),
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
            if expected.contains("/upload-v2") {
                let multipart = String::from_utf8(body).unwrap();
                assert!(multipart.contains("name=\"file\"") && multipart.contains("fixture data"));
            }
            if let Some(data) = reply {
                let status = if expected.contains("/folder?") {
                    "201 Created"
                } else {
                    "200 OK"
                };
                write!(
                    stream,
                    "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{data}",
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
    let inputs =
        Workspace::new(Files::from([("input.txt".into(), "fixture data".into())])).unwrap();
    assert_eq!(
        adapter.submit_workspace(prepared, "printf test", &inputs, &Default::default()),
        Err(Error::Unknown)
    );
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

#[test]
fn bounded_workspace_and_merge() {
    for p in ["../a", "/a", ".git/config", "a//b", "a%2fb", "a\\b"] {
        assert_eq!(
            Workspace::new(Files::from([(p.into(), String::new())])),
            Err(Error::Invalid)
        );
    }
    let base = Workspace::new(Files::from([("a".into(), "old".into())])).unwrap();
    let current = Workspace::new(Files::from([
        ("a".into(), "local".into()),
        ("é.txt".into(), "keep".into()),
    ]))
    .unwrap();
    assert_ne!(base.manifest_digest(), current.manifest_digest());
    let mut outputs = BTreeMap::from([
        ("a".into(), Some("old".into())),
        ("b".into(), Some("new".into())),
    ]);
    let merged = apply_delta(&base, &current, &outputs).unwrap();
    assert_eq!(merged.files()["a"], "local");
    assert_eq!(merged.files()["é.txt"], "keep");
    assert_eq!(merged.files()["b"], "new");
    outputs.insert("a".into(), None);
    assert_eq!(
        apply_delta(&base, &current, &outputs),
        Err(MergeError::Conflicts(vec!["a".into()]))
    );
    assert!(!apply_delta(&base, &base, &outputs)
        .unwrap()
        .files()
        .contains_key("a"));
    assert_eq!(
        Workspace::new(Files::from([("a".into(), "x".repeat(MAX_BYTES + 1))])),
        Err(Error::TooLarge)
    );
}

#[test]
fn output_request_fails_before_network_access() {
    let adapter = Daytona::new(HashMap::new()).unwrap();
    let prepared = Prepared {
        execution: Execution {
            name: "unused".into(),
            tenant: "unused".into(),
        },
        sandbox_id: "unused".into(),
    };
    let files = Workspace::new(Files::new()).unwrap();
    assert_eq!(
        adapter.submit_workspace(
            prepared,
            "true",
            &files,
            &std::collections::BTreeSet::from(["report.txt".into()])
        ),
        Err(Error::Denied)
    );
}
