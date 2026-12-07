//! Process configuration shared by regional-server and regional-worker.
use regional_runtime::{Config, Runtime};
use std::{env, io, path::Path};
#[cfg(any(feature = "log", feature = "s3"))]
use std::{path::PathBuf, sync::Arc};

fn selection(key: &str) -> io::Result<String> {
    match env::var(key) {
        Ok(value) => Ok(value),
        Err(env::VarError::NotPresent) => Ok("sqlite".into()),
        Err(_) => Err(io::Error::other(format!("invalid {key}"))),
    }
}

#[cfg(any(feature = "log", feature = "s3"))]
fn required(key: &str) -> io::Result<String> {
    env::var(key)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| io::Error::other(format!("missing or empty {key}")))
}

#[cfg(feature = "s3")]
fn s3() -> io::Result<regional_runtime::RegionalStoreBackend> {
    let bucket = required("REGIONAL_S3_BUCKET")?;
    let prefix = required("REGIONAL_S3_PREFIX")?;
    let store = regional_store::RegionalStore::from_s3_env(&bucket, &prefix)
        .map_err(|_| io::Error::other("invalid S3 configuration"))?;
    regional_runtime::RegionalStoreBackend::new(store, 2, 16)
}

#[cfg(feature = "log")]
fn replica_urls(list: &str) -> io::Result<Vec<String>> {
    let mut urls = Vec::new();
    for raw in list.split(',').map(str::trim) {
        let invalid =
            || io::Error::other("REGIONAL_REPLICAS requires comma-separated HTTP(S) base URLs");
        let authority = raw
            .strip_prefix("https://")
            .or_else(|| raw.strip_prefix("http://"))
            .ok_or_else(invalid)?
            .split(['/', '?', '#'])
            .next()
            .unwrap_or_default();
        if authority.is_empty() || authority.contains('@') {
            return Err(invalid());
        }
        let url = url::Url::parse(raw).map_err(|_| invalid())?;
        if url.host().is_none()
            || url.query().is_some()
            || url.fragment().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
            || raw.chars().any(char::is_whitespace)
            || raw.contains('\\')
        {
            return Err(invalid());
        }
        let base = url.as_str().trim_end_matches('/').to_owned();
        if urls.contains(&base) {
            return Err(io::Error::other("duplicate endpoint in REGIONAL_REPLICAS"));
        }
        urls.push(base);
    }
    Ok(urls)
}

#[cfg(feature = "log")]
fn log(db: &Path) -> io::Result<regional_runtime::LogBackend> {
    let token = required("REGIONAL_REPLICA_TOKEN")?;
    let replicas = replica_urls(&required("REGIONAL_REPLICAS")?)?
        .into_iter()
        .map(|url| {
            regional_replica::HttpReplica::new(&url, &token)
                .map(|r| Arc::new(r) as Arc<_>)
                .map_err(io::Error::other)
        })
        .collect::<io::Result<Vec<_>>>()?;
    let epochs: Arc<dyn regional_runtime::Backend> = match selection("REGIONAL_EPOCHS")?.as_str() {
        "sqlite" => {
            if let Some(parent) = db.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent)?;
            }
            Arc::new(regional_runtime::SqliteAuthority::open(db, 1).map_err(io::Error::other)?)
        }
        #[cfg(feature = "s3")]
        "s3" => Arc::new(s3()?),
        #[cfg(not(feature = "s3"))]
        "s3" => {
            return Err(io::Error::other(
                "REGIONAL_EPOCHS=s3 requires the s3 feature",
            ))
        }
        _ => return Err(io::Error::other("REGIONAL_EPOCHS must be sqlite or s3")),
    };
    Ok(regional_runtime::LogBackend::new(epochs, replicas))
}

pub(crate) fn open(db: &Path, config: Config) -> io::Result<Runtime> {
    match selection("REGIONAL_BACKEND")?.as_str() {
        "sqlite" => Runtime::open_with(db, config).map_err(io::Error::other),
        #[cfg(feature = "s3")]
        "s3" => cached(Arc::new(s3()?), config),
        #[cfg(feature = "log")]
        "log" => cached(Arc::new(log(db)?), config),
        #[cfg(not(feature = "s3"))]
        "s3" => Err(io::Error::other(
            "REGIONAL_BACKEND=s3 requires the s3 feature",
        )),
        #[cfg(not(feature = "log"))]
        "log" => Err(io::Error::other(
            "REGIONAL_BACKEND=log requires the log feature",
        )),
        _ => Err(io::Error::other(
            "REGIONAL_BACKEND must be sqlite, s3 or log",
        )),
    }
}

#[cfg(any(feature = "log", feature = "s3"))]
fn cached(backend: Arc<dyn regional_runtime::Backend>, config: Config) -> io::Result<Runtime> {
    let cache =
        PathBuf::from(env::var_os("REGIONAL_CACHE_DIR").unwrap_or_else(|| "regional-cache".into()));
    Runtime::open_with_backend(backend, &cache, config).map_err(io::Error::other)
}

#[cfg(all(test, feature = "log"))]
mod tests {
    use super::*;
    #[test]
    fn validate_replica_members_before_serving() {
        for invalid in [
            "",
            "https://",
            "http:///a",
            "https://a,",
            "ftp://a",
            "https://a?b",
            "https://a/#b",
            "http://user@a",
            "http://a:bad",
            "http://A:80,http://a/",
        ] {
            assert!(replica_urls(invalid).is_err(), "{invalid}");
        }
        assert_eq!(
            replica_urls(" http://A/ , https://b:8000/replica/ ").unwrap(),
            ["http://a", "https://b:8000/replica"]
        );
    }
}
