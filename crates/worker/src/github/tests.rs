use super::*;
use crate::{turn, CleanupRetries, Mode, NativeTools};
use agent_driver::{Driver, Reply, Scripted};
use axum::{
    body::Bytes,
    extract::State,
    http::{Method, StatusCode, Uri},
    Json, Router,
};
use regional_runtime::{Config, Runtime as Host};
use regional_sandbox::Daytona;
use std::{
    net::TcpListener,
    sync::{atomic::AtomicBool, Mutex},
    thread,
    time::Duration,
};

const SHA: &str = "0123456789012345678901234567890123456789";
const KEY: &str = "agent/acme/reviewer";

#[derive(Default)]
struct Repo {
    branch: String,
    posts: usize,
    visible: bool,
}
async fn github(
    State(repo): State<Arc<Mutex<Repo>>>,
    method: Method,
    uri: Uri,
    body: Bytes,
) -> (StatusCode, Json<Value>) {
    let path = uri.path().strip_prefix("/repos/owner/repo/").unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let mut repo = repo.lock().unwrap();
    let result = match (method, path) {
        (Method::GET, "contents/input.txt") => {
            json!({"type":"file","encoding":"base64","sha":SHA,"content":"aGk="})
        }
        (Method::GET, p) if p.ends_with("/check-runs") => json!({"total_count":0,"check_runs":[]}),
        (Method::GET, "git/ref/heads/main") => {
            json!({"ref":"refs/heads/main","object":{"sha":SHA}})
        }
        (Method::POST, "git/refs") => {
            repo.branch = body["ref"]
                .as_str()
                .unwrap()
                .strip_prefix("refs/heads/")
                .unwrap()
                .into();
            json!({"ref":body["ref"],"object":{"sha":SHA}})
        }
        (Method::PUT, "contents/output.txt") => {
            assert_eq!(body["branch"], repo.branch);
            assert_eq!(body["content"], "b2s=");
            json!({"commit":{"sha":SHA}})
        }
        (Method::POST, "pulls") => {
            assert_eq!(body["head"], repo.branch);
            repo.posts += 1;
            return (StatusCode::BAD_GATEWAY, Json(json!({})));
        }
        (Method::GET, "pulls") if repo.visible => {
            json!([{"number":42,"state":"open","head":{"ref":repo.branch,"repo":{"full_name":"owner/repo"}},"base":{"ref":"main","repo":{"full_name":"owner/repo"}}}])
        }
        (Method::GET, "pulls") => json!([]),
        _ => return (StatusCode::NOT_FOUND, Json(json!({}))),
    };
    (StatusCode::OK, Json(result))
}

#[test]
fn model_workflow_recovers_existing_pr_after_reopen_without_a_sandbox() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let client = Arc::new(Github::loopback(listener.local_addr().unwrap()).unwrap());
    let repo = Arc::new(Mutex::new(Repo::default()));
    let fixture = repo.clone();
    let (stop, done) = tokio::sync::oneshot::channel::<()>();
    let server = thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                let router = Router::new().fallback(github).with_state(fixture);
                axum::serve(tokio::net::TcpListener::from_std(listener).unwrap(), router)
                    .with_graceful_shutdown(async {
                        let _ = done.await;
                    })
                    .await
                    .unwrap();
            })
    });
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("authority.sqlite");
    let open = || Object {
        runtime: Arc::new(crate::runtime::Local(
            Host::open_worker(&path, Config::default()).unwrap(),
        )),
        key: KEY.into(),
    };
    let denied = Arc::new(Daytona::new(HashMap::new()).unwrap());
    let advance = |object: &Object| {
        turn(
            &object.runtime,
            KEY,
            &Mode::Demo,
            denied.clone(),
            &CleanupRetries::default(),
            NativeTools {
                github: Some(&client),
                ..Default::default()
            },
            Arc::new(AtomicBool::new(false)),
        )
        .unwrap()
    };

    let mut object = open();
    {
        let tools = vec![
            json!({"op":"github_read_file","path":"input.txt"}),
            json!({"op":"github_checks","sha":SHA}),
            json!({"op":"github_create_branch"}),
            json!({"op":"github_write_file","path":"output.txt","message":"update","content":"ok"}),
            json!({"op":"github_open_pr","title":"Change","body":""}),
        ];
        let model = Scripted::new(vec![Reply {
            text: "Prepare the change".into(),
            tools,
        }])
        .unwrap();
        let mut driver = Driver::new(object.clone(), model, 3, Duration::from_secs(30))
            .with_github(Bound {
                object: object.clone(),
                client: client.clone(),
            });
        driver.start("review", "Update the repo").unwrap();
        driver.step().unwrap();
    }
    for _ in 0..5 {
        advance(&object);
    }
    assert_eq!(object.inspect().unwrap()["calls"][5]["status"], "unknown");
    drop(object);
    let mut object = open();
    repo.lock().unwrap().visible = true;
    assert_eq!(
        recover_pr(&mut object, "review:6", &client).unwrap()["accepted"],
        true
    );
    advance(&object);
    let state = object.inspect().unwrap();
    assert_eq!(state["runs"][0]["status"], "completed");
    assert_eq!(state["calls"][5]["result"]["number"], 42);
    assert!(state["calls"]
        .as_array()
        .unwrap()
        .iter()
        .all(|c| c["kind"] != "sandbox"));
    assert_eq!(repo.lock().unwrap().posts, 1);
    stop.send(()).unwrap();
    server.join().unwrap();
}
