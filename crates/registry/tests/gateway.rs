//! The gateway against a fake registry that records everything it is asked.
#![cfg(unix)]
use axum::{
    extract::{Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Router,
};
use regional_registry::{Config, Registry};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

#[derive(Default)]
struct Upstream {
    asked: Mutex<Vec<String>>,
    down: AtomicBool,
    base: Mutex<String>,
}

async fn upstream(State(state): State<Arc<Upstream>>, request: Request) -> Response {
    let headers = request.headers();
    state.asked.lock().unwrap().push(format!(
        "{} {} auth={} cookie={}",
        request.method(),
        request.uri(),
        headers.contains_key("authorization"),
        headers.contains_key("cookie")
    ));
    if state.down.load(Ordering::Relaxed) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match request.uri().path() {
        "/pkg" => {
            let base = state.base.lock().unwrap().clone();
            format!(r#"{{"dist":{{"tarball":"{base}pkg/-/pkg-1.0.0.tgz"}}}}"#).into_response()
        }
        "/pkg/-/pkg-1.0.0.tgz" => {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            "archive".into_response()
        }
        "/moved" => (StatusCode::FOUND, [("location", "http://169.254.169.254/")]).into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn start(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    base
}

#[tokio::test]
async fn sandboxes_can_only_download_and_share_what_was_fetched() {
    let state = Arc::new(Upstream::default());
    let base = start(Router::new().fallback(upstream).with_state(state.clone())).await;
    *state.base.lock().unwrap() = base.clone();
    let temp = tempfile::tempdir().unwrap();
    let registry = Registry::new(Config {
        upstream: base,
        cache: temp.path().join("cache"),
        cache_bytes: 1 << 20,
    })
    .unwrap();
    let gateway = start(registry.router()).await;
    let client = reqwest::Client::new();
    let get = |path: &str| {
        let request = client
            .get(format!("{gateway}{path}"))
            .header("authorization", "Bearer secret")
            .header("cookie", "a=b");
        async move {
            let response = request.send().await.unwrap();
            (response.status().as_u16(), response.text().await.unwrap())
        }
    };

    // Links are passed on unchanged, since they end up in lockfiles.
    let (status, body) = get("pkg?leak=secret").await;
    let base = state.base.lock().unwrap().clone();
    assert_eq!(status, 200);
    assert!(
        body.contains(&format!("{base}pkg/-/pkg-1.0.0.tgz")),
        "{body}"
    );
    let mut together = tokio::task::JoinSet::new();
    for _ in 0..20 {
        let download = get("pkg/-/pkg-1.0.0.tgz");
        together.spawn(download);
    }
    assert!(together
        .join_all()
        .await
        .iter()
        .all(|result| *result == (200, "archive".into())));
    let mut together = tokio::task::JoinSet::new();
    for _ in 0..20 {
        let request = client.get(format!("{gateway}moved"));
        together.spawn(async move { request.send().await.unwrap().status().as_u16() });
    }
    assert!(together
        .join_all()
        .await
        .iter()
        .all(|status| *status == 502));

    for method in ["PUT", "POST", "DELETE", "PATCH"] {
        let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
        let sent = client.request(method, format!("{gateway}pkg")).body("x");
        assert_eq!(sent.send().await.unwrap().status(), 403);
    }
    assert_eq!(get("-/npm/v1/security/audits").await.0, 404);
    assert_eq!(get("missing").await.0, 404);

    let asked = state.asked.lock().unwrap().clone();
    let count = |line: &str| asked.iter().filter(|l| *l == line).count();
    assert_eq!(count("GET /pkg auth=false cookie=false"), 1, "{asked:?}");
    assert_eq!(count("GET /pkg/-/pkg-1.0.0.tgz auth=false cookie=false"), 1);
    assert!(asked
        .iter()
        .all(|l| l.starts_with("GET /") && l.ends_with("auth=false cookie=false")));
    assert!(!asked
        .iter()
        .any(|l| l.contains("secret") || l.contains("audits")));

    // What is already cached keeps working while the registry is down.
    state.down.store(true, Ordering::Relaxed);
    assert_eq!(get("pkg/-/pkg-1.0.0.tgz").await.0, 200);
    assert_eq!(get("pkg").await.0, 200);
    assert_eq!(get("other").await.0, 502);
}

// Only the native Linux guest hands over listeners.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_passed_listener_serves_verified_https_until_its_sandbox_ends() {
    use std::{
        io::Read,
        os::{fd::AsRawFd, unix::net::UnixStream},
    };
    let state = Arc::new(Upstream::default());
    let base = start(Router::new().fallback(upstream).with_state(state)).await;
    let temp = tempfile::tempdir().unwrap();
    let registry = Registry::new(Config {
        upstream: base.replace("127.0.0.1", "localhost"),
        cache: temp.path().join("cache"),
        cache_bytes: 1 << 20,
    })
    .unwrap();
    let socket = temp.path().join("socket");
    let path = socket.clone();
    tokio::spawn(async move { regional_registry::serve(registry, &path).await.unwrap() });
    while !socket.exists() {
        tokio::task::yield_now().await;
    }
    let pass = move |descriptor: i32| {
        let mut control = UnixStream::connect(&socket).unwrap();
        let mut data = libc::iovec {
            iov_base: b"L".as_ptr().cast_mut().cast(),
            iov_len: 1,
        };
        let mut space = [0u64; 4];
        // SAFETY: the buffer holds the one header and descriptor written here.
        unsafe {
            let mut message: libc::msghdr = std::mem::zeroed();
            message.msg_iov = &mut data;
            message.msg_iovlen = 1;
            message.msg_control = space.as_mut_ptr().cast();
            message.msg_controllen = libc::CMSG_SPACE(4) as _;
            let header = libc::CMSG_FIRSTHDR(&message);
            (*header).cmsg_level = libc::SOL_SOCKET;
            (*header).cmsg_type = libc::SCM_RIGHTS;
            (*header).cmsg_len = libc::CMSG_LEN(4) as _;
            libc::CMSG_DATA(header)
                .cast::<i32>()
                .write_unaligned(descriptor);
            assert_eq!(libc::sendmsg(control.as_raw_fd(), &message, 0), 1);
        }
        let mut length = [0; 4];
        control.read_exact(&mut length).ok()?;
        let mut reply = vec![0; u32::from_be_bytes(length) as usize];
        control.read_exact(&mut reply).ok()?;
        Some((control, String::from_utf8(reply).unwrap()))
    };

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let send = pass.clone();
    let (control, reply) = tokio::task::spawn_blocking(move || send(listener.as_raw_fd()))
        .await
        .unwrap()
        .unwrap();
    let (names, certificate) = reply.split_once("\n\n").unwrap();
    assert_eq!(names, "localhost");
    let client = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(certificate.as_bytes()).unwrap())
        .build()
        .unwrap();
    let url = format!("https://localhost:{}/pkg", address.port());
    assert_eq!(client.get(&url).send().await.unwrap().status(), 200);
    assert!(reqwest::get(&url).await.is_err(), "trusted by strangers");
    drop(control);
    for _ in 0..200 {
        if std::net::TcpStream::connect(address).is_err() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(std::net::TcpStream::connect(address).is_err());

    // Anything but a listening socket is refused.
    let file = std::fs::File::open("/dev/null").unwrap();
    let refused = tokio::task::spawn_blocking(move || pass(file.as_raw_fd()).is_none());
    assert!(refused.await.unwrap());
}
