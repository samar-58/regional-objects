//! Read-only access to one npm registry for sandboxes that have no network.
//!
//! A sandbox passes this process a listening socket from its own network
//! namespace and resolves the registry's name to it. Package managers therefore
//! work, and write their lockfiles, as they would anywhere else. Requests can
//! only download metadata and archives, so a command that makes them is still
//! safe to run again.
#![cfg(unix)]
mod cache;
mod handoff;
mod path;
mod tls;

use axum::{
    body::Body,
    extract::State,
    http::{header, HeaderMap, HeaderValue, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    Router,
};
use cache::Cache;
pub use handoff::serve;
use path::Kind;
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::Semaphore;

const MAX_METADATA: u64 = 128 << 20;
const MAX_ARCHIVE: u64 = 512 << 20;
/// How long a package's list of versions is reused before asking again.
const METADATA_AGE: Duration = Duration::from_secs(300);
/// Clients ask for this smaller form of a package's metadata when installing.
const ABBREVIATED: &str = "application/vnd.npm.install-v1+json";

pub struct Config {
    /// Ends with a slash.
    pub upstream: String,
    pub cache: PathBuf,
    pub cache_bytes: u64,
}

pub struct Registry {
    upstream: String,
    client: reqwest::Client,
    cache: Cache,
    downloads: Semaphore,
    identity: tls::Identity,
}

impl Registry {
    pub fn new(config: Config) -> Result<Arc<Self>, String> {
        if !config.upstream.starts_with("https://") && !config.upstream.starts_with("http://") {
            return Err("the upstream registry must be an HTTP URL".into());
        }
        let host = config
            .upstream
            .split('/')
            .nth(2)
            .and_then(|host| host.split(':').next())
            .filter(|host| !host.is_empty())
            .ok_or("the upstream registry has no host name")?;
        let mut names = vec![host.to_owned()];
        if host == "registry.npmjs.org" {
            // The same registry under the name in many yarn lockfiles.
            names.push("registry.yarnpkg.com".into());
        }
        let identity = tls::Identity::new(names)?;
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent("regional-registry")
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Arc::new(Self {
            upstream: config.upstream.trim_end_matches('/').to_owned() + "/",
            client,
            cache: Cache::open(config.cache, config.cache_bytes)
                .map_err(|e| format!("package cache: {e}"))?,
            downloads: Semaphore::new(32),
            identity,
        }))
    }

    pub fn router(self: &Arc<Self>) -> Router {
        Router::new().fallback(respond).with_state(self.clone())
    }

    async fn fetch(&self, request: &path::Request, abbreviated: bool) -> Result<PathBuf, Failure> {
        let archive = request.kind == Kind::Archive;
        let key = format!(
            "{}{}",
            request.path,
            if abbreviated { "#abbreviated" } else { "" }
        );
        let age = (!archive).then_some(METADATA_AGE);
        let _turn = self.cache.turn(&key).await;
        if let Some(path) = self.cache.get(&key, age).await {
            return Ok(path);
        }
        let result = self.download(request, abbreviated, &key).await;
        // An old list of versions is better than failing while upstream is down.
        match (result, archive) {
            (Err(Failure::Upstream(error)), false) => match self.cache.get(&key, None).await {
                Some(path) => Ok(path),
                None => Err(Failure::Upstream(error)),
            },
            (result, _) => result,
        }
    }

    async fn download(
        &self,
        request: &path::Request,
        abbreviated: bool,
        key: &str,
    ) -> Result<PathBuf, Failure> {
        let upstream = |e: reqwest::Error| Failure::Upstream(e.without_url().to_string());
        let _slot = self.downloads.acquire().await.expect("open semaphore");
        let mut call = self
            .client
            .get(format!("{}{}", self.upstream, request.path));
        if abbreviated {
            call = call.header(header::ACCEPT, ABBREVIATED);
        }
        let mut response = call.send().await.map_err(upstream)?;
        match response.status().as_u16() {
            200 => {}
            // Say no more than whether the package exists.
            401 | 403 | 404 | 410 | 451 => return Err(Failure::Missing),
            status => return Err(Failure::Upstream(format!("HTTP {status}"))),
        }
        let archive = request.kind == Kind::Archive;
        let limit = if archive { MAX_ARCHIVE } else { MAX_METADATA };
        let expected = response.content_length();
        if expected.is_some_and(|n| n > limit) {
            return Err(Failure::TooLarge);
        }
        if archive {
            let mut file = self.cache.create().await.map_err(Failure::storage)?;
            let mut total = 0;
            while let Some(chunk) = response.chunk().await.map_err(upstream)? {
                total += chunk.len() as u64;
                if total > limit {
                    return Err(Failure::TooLarge);
                }
                file.write(&chunk).await.map_err(Failure::storage)?;
            }
            if expected.is_some_and(|n| n != total) {
                return Err(Failure::Upstream("the archive was cut short".into()));
            }
            return self
                .cache
                .publish(file, key)
                .await
                .map_err(Failure::storage);
        }
        let mut text = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(upstream)? {
            if (text.len() + chunk.len()) as u64 > limit {
                return Err(Failure::TooLarge);
            }
            text.extend_from_slice(&chunk);
        }
        let mut file = self.cache.create().await.map_err(Failure::storage)?;
        file.write(&text).await.map_err(Failure::storage)?;
        self.cache
            .publish(file, key)
            .await
            .map_err(Failure::storage)
    }
}

#[derive(Debug)]
enum Failure {
    Missing,
    TooLarge,
    Upstream(String),
    Storage(String),
}

impl Failure {
    fn storage(error: std::io::Error) -> Self {
        Self::Storage(error.to_string())
    }
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let (status, message) = match self {
            Self::Missing => (StatusCode::NOT_FOUND, "package not found".into()),
            Self::TooLarge => (StatusCode::BAD_GATEWAY, "package is too large".into()),
            Self::Upstream(e) => (StatusCode::BAD_GATEWAY, format!("registry: {e}")),
            Self::Storage(e) => {
                eprintln!("package cache: {e}");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "package cache unavailable".into(),
                )
            }
        };
        (status, message).into_response()
    }
}

async fn respond(
    State(registry): State<Arc<Registry>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    if method != Method::GET && method != Method::HEAD {
        return (StatusCode::FORBIDDEN, "this registry is read-only").into_response();
    }
    // A query would only carry information out, so none is forwarded.
    let Some(request) = path::Request::parse(uri.path()) else {
        return (StatusCode::NOT_FOUND, "not a package path").into_response();
    };
    let abbreviated = request.kind == Kind::Metadata
        && headers
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains(ABBREVIATED));

    // Finish the download even if this client leaves, so the next one hits.
    let task = tokio::spawn(async move {
        let path = registry.fetch(&request, abbreviated).await?;

        let file = tokio::fs::File::open(path)
            .await
            .map_err(Failure::storage)?;
        let length = file.metadata().await.map_err(Failure::storage)?.len();
        let stream = tokio_util::io::ReaderStream::with_capacity(file, 64 * 1024);
        Ok::<_, Failure>((Body::from_stream(stream), length, request.kind))
    });
    let (body, length, kind) = match task.await {
        Ok(Ok(found)) => found,
        Ok(Err(failure)) => return failure.into_response(),
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let body = if method == Method::HEAD {
        Body::empty()
    } else {
        body
    };
    let mut response = Response::new(body);
    let content = match kind {
        Kind::Archive => "application/octet-stream",
        Kind::Metadata if abbreviated => ABBREVIATED,
        Kind::Metadata => "application/json",
    };
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content));
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(length));
    response
}
