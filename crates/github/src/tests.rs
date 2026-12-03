use super::*;
use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    thread,
};

const SHA: &str = "1234567890abcdef1234567890abcdef12345678";

fn fixture() -> (Github, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let github = Github::with_origin("owner", "repo", "test-token".into(), "main", origin).unwrap();
    (github, listener)
}

fn receive(listener: &TcpListener) -> (TcpStream, String, Value) {
    let (mut stream, _) = listener.accept().unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut reader = BufReader::new(&mut stream);
    let mut request = String::new();
    reader.read_line(&mut request).unwrap();
    let mut length = 0;
    let mut authenticated = false;
    loop {
        let mut line = String::new();
        assert!(reader.read_line(&mut line).unwrap() > 0);
        if line == "\r\n" {
            break;
        }
        let (key, value) = line.split_once(':').unwrap();
        if key.eq_ignore_ascii_case("content-length") {
            length = value.trim().parse::<usize>().unwrap();
        }
        if key.eq_ignore_ascii_case("authorization") {
            authenticated = value.trim() == "Bearer test-token";
        }
    }
    assert!(authenticated);
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes).unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (stream, request, body)
}

fn respond(mut stream: TcpStream, status: u16, body: Value) {
    let body = body.to_string();
    write!(
        stream,
        "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ).unwrap();
}

#[test]
fn finds_exact_pr_after_lost_post_reply_and_on_recovery() {
    let (github, listener) = fixture();
    let branch = github.branch("object", "run").unwrap();
    let expected_branch = branch.clone();
    let server = thread::spawn(move || {
        let mut posts = 0;
        for attempt in 0..4 {
            let (mut stream, request, body) = receive(&listener);
            if attempt == 1 {
                assert_eq!(request.trim(), "POST /repos/owner/repo/pulls HTTP/1.1");
                assert_eq!(
                    body,
                    json!({"head": branch, "base": "main", "title": "Change", "body": ""})
                );
                posts += 1;
                // The provider has recorded the PR, but the reply body is lost.
                write!(
                    stream,
                    "HTTP/1.1 201 Created\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{{"
                )
                .unwrap();
                continue;
            }
            let prefix = "GET /repos/owner/repo/pulls?";
            assert!(request.starts_with(prefix));
            let url = Url::parse(&format!(
                "http://localhost{}",
                request.split_whitespace().nth(1).unwrap()
            ))
            .unwrap();
            let query: std::collections::HashMap<_, _> = url.query_pairs().collect();
            assert_eq!(query["state"], "all");
            assert_eq!(query["base"], "main");
            assert_eq!(query["head"], format!("owner:{branch}"));
            let mut exact = json!({
                "number": 7, "state": "closed",
                "head": {"ref": branch, "repo": {"full_name": "owner/repo"}},
                "base": {"ref": "main", "repo": {"full_name": "owner/repo"}}
            });
            exact["state"] = json!(if attempt == 2 { "open" } else { "closed" });
            let mut fork = exact.clone();
            fork["head"]["repo"]["full_name"] = json!("fork/repo");
            fork["number"] = json!(8);
            let mut other_branch = exact.clone();
            other_branch["head"]["ref"] = json!("another-run");
            let mut other_base = exact.clone();
            other_base["base"]["ref"] = json!("develop");
            let mut list = vec![fork, other_branch, other_base];
            if attempt > 0 {
                list.push(exact);
            }
            respond(stream, 200, json!(list));
        }
        assert_eq!(posts, 1);
    });
    let tool = json!({"op":"github_open_pr", "title":"Change", "body":""});
    let pr = github.execute("object", "run", "call", &tool).unwrap();
    assert_eq!(pr["number"], 7);
    assert_eq!(pr["branch"], expected_branch);
    let recovered = github.lookup_pr("object", "run").unwrap().unwrap();
    assert_eq!(recovered["number"], 7);
    assert_eq!(recovered["state"], "closed");
    server.join().unwrap();
}

#[test]
fn reads_base_and_writes_only_the_run_branch() {
    let (github, listener) = fixture();
    let branch = github.branch("object", "run").unwrap();
    let server = thread::spawn(move || {
        let (stream, request, _) = receive(&listener);
        assert_eq!(
            request.trim(),
            "GET /repos/owner/repo/contents/docs/a%20b.md?ref=main HTTP/1.1"
        );
        respond(
            stream,
            200,
            json!({"type": "file", "encoding": "base64", "content": "aGVs\nbG8=", "sha": SHA}),
        );

        let (stream, request, _) = receive(&listener);
        assert_eq!(
            request.trim(),
            format!("GET /repos/owner/repo/git/ref/heads/{branch} HTTP/1.1")
        );
        respond(stream, 404, Value::Null);
        let (stream, request, _) = receive(&listener);
        assert_eq!(
            request.trim(),
            "GET /repos/owner/repo/git/ref/heads/main HTTP/1.1"
        );
        respond(
            stream,
            200,
            json!({"ref": "refs/heads/main", "object": {"sha": SHA}}),
        );
        let (stream, request, body) = receive(&listener);
        assert_eq!(request.trim(), "POST /repos/owner/repo/git/refs HTTP/1.1");
        let reference = format!("refs/heads/{branch}");
        assert_eq!(body, json!({"ref": reference, "sha": SHA}));
        respond(
            stream,
            201,
            json!({"ref": reference, "object": {"sha": SHA}}),
        );

        let (stream, request, _) = receive(&listener);
        assert_eq!(
            request.trim(),
            format!(
                "GET /repos/owner/repo/contents/docs/a%20b.md?ref={} HTTP/1.1",
                branch.replace('/', "%2F")
            )
        );
        respond(stream, 200, json!({"type": "file", "sha": SHA}));
        let (stream, request, body) = receive(&listener);
        assert_eq!(
            request.trim(),
            "PUT /repos/owner/repo/contents/docs/a%20b.md HTTP/1.1"
        );
        assert_eq!(
            body,
            json!({"branch": branch, "sha": SHA, "content": "d29ybGQ=", "message": "Update"})
        );
        respond(stream, 200, json!({"commit": {"sha": SHA}}));
        let (stream, request, _) = receive(&listener);
        assert_eq!(
            request.trim(),
            format!("GET /repos/owner/repo/commits/{SHA}/check-runs?per_page=10 HTTP/1.1")
        );
        respond(
            stream,
            200,
            json!({"total_count": 1, "check_runs": [{"name": "build", "status": "completed", "conclusion": "success"}]}),
        );
    });
    let execute = |tool| github.execute("object", "run", "call", &tool).unwrap();
    assert_eq!(
        execute(json!({"op":"github_read_file","path":"docs/a b.md","ref":"other"}))["content"],
        "hello"
    );
    assert_eq!(
        execute(json!({"op":"github_create_branch","branch":"main"}))["sha"],
        SHA
    );
    assert_eq!(
        execute(
            json!({"op":"github_write_file","path":"docs/a b.md","content":"world","message":"Update","branch":"main"})
        )["sha"],
        SHA
    );
    assert_eq!(
        execute(json!({"op":"github_checks","sha":SHA}))["check_runs"][0]["conclusion"],
        "success"
    );
    server.join().unwrap();
}

#[test]
fn blocks_workflow_writes_and_path_escapes_before_http() {
    let (github, listener) = fixture();
    for path in [
        ".github/workflows/test.yml",
        ".GitHub/WorkFlows/test.yml",
        "/README",
        "../README",
        "docs//README",
        "docs/%2e%2e/README",
        "docs\\README",
    ] {
        let tool =
            json!({"op":"github_write_file","path":path,"content":"test","message":"Update"});
        assert!(
            github.execute("object", "run", "call", &tool).is_err(),
            "{path}"
        );
    }
    assert_ne!(
        github.branch("ab", "c").unwrap(),
        github.branch("a", "bc").unwrap()
    );
    listener.set_nonblocking(true).unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn rejects_redirects_and_oversized_responses() {
    let (github, listener) = fixture();
    let server = thread::spawn(move || {
        let (mut stream, _, _) = receive(&listener);
        write!(stream, "HTTP/1.1 302 Found\r\nLocation: /redirect\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
        let (stream, request, _) = receive(&listener);
        assert!(request.contains("/contents/large?"));
        respond(stream, 200, json!({"padding": "x".repeat(RESPONSE_LIMIT)}));
    });
    let read = |path| {
        github.execute(
            "object",
            "run",
            "call",
            &json!({"op":"github_read_file","path":path}),
        )
    };
    assert_eq!(read("redirect").unwrap_err(), "GitHub returned HTTP 302");
    assert_eq!(read("large").unwrap_err(), "GitHub response exceeds 1 MiB");
    server.join().unwrap();
}
