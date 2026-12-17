//! Synchronous boundary for worker threads and the server's blocking pool.
use super::*;
use futures::TryStreamExt;
use object_store::{path::Path, GetOptions, ObjectStore, PutMode, UpdateVersion};
use std::{
    future::Future,
    ops::Range,
    sync::{mpsc, OnceLock},
};
use tokio::runtime::Runtime;

#[derive(Clone)]
pub(super) struct Transport {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    runtime: &'static Runtime,
}

impl Transport {
    pub(super) fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> Result<Self> {
        static IO: OnceLock<std::io::Result<Runtime>> = OnceLock::new();
        let runtime = IO
            .get_or_init(|| {
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .worker_threads(2)
                    .thread_name("workspace-s3")
                    .build()
            })
            .as_ref()
            .map_err(io)?;
        if prefix.is_empty()
            || prefix.split('/').any(|p| {
                p.is_empty()
                    || p == "."
                    || p == ".."
                    || !p
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
            })
        {
            return Err("invalid workspace prefix");
        }
        let prefix = Path::parse(prefix).map_err(io)?.child("workspace-v1");
        let probe =
            regional_store::RegionalStore::new(store.clone(), prefix.as_ref()).map_err(io)?;
        let remote = Self {
            store,
            prefix,
            runtime,
        };
        remote.run(async move {
            probe
                .qualify_provider()
                .await
                .map_err(|_| "workspace S3 conditional write probe failed")
        })?;
        Ok(remote)
    }

    fn run<T: Send + 'static>(
        &self,
        future: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.runtime.spawn(async move {
            let _ = tx.send(future.await);
        });
        rx.recv().map_err(io)?
    }

    fn path(&self, key: &str) -> Result<Path> {
        Path::parse(format!("{}/{}", self.prefix, key)).map_err(io)
    }

    pub(super) fn read(
        &self,
        key: &str,
        limit: usize,
        range: Option<Range<u64>>,
    ) -> Result<Option<(Vec<u8>, UpdateVersion)>> {
        let path = self.path(key)?;
        let store = self.store.clone();
        self.run(async move {
            let opts = GetOptions {
                range: range.clone().map(Into::into),
                ..Default::default()
            };
            let get = match store.get_opts(&path, opts).await {
                Ok(r) => r,
                Err(object_store::Error::NotFound { .. }) => return Ok(None),
                Err(_) => return Err("EIO"),
            };
            let expected = range.unwrap_or(0..get.meta.size);
            if get.range != expected || expected.end - expected.start > limit as u64 {
                return Err("EIO");
            }
            let version = UpdateVersion {
                e_tag: get.meta.e_tag.clone(),
                version: get.meta.version.clone(),
            };
            let mut body = Vec::new();
            let mut stream = get.into_stream();
            while let Some(chunk) = stream.try_next().await.map_err(io)? {
                if chunk.len() > limit - body.len() {
                    return Err("EIO");
                }
                body.extend_from_slice(&chunk);
            }
            if body.len() as u64 != expected.end - expected.start {
                return Err("EIO");
            }
            Ok(Some((body, version)))
        })
    }

    pub(super) fn put(&self, key: &str, body: Vec<u8>, mode: PutMode) -> Result<bool> {
        if matches!(&mode,PutMode::Update(v) if v.e_tag.as_deref().is_none_or(str::is_empty)) {
            return Err("EIO");
        }
        let path = self.path(key)?;
        let store = self.store.clone();
        self.run(async move {
            match store.put_opts(&path, body.into(), mode.into()).await {
                Ok(_) => Ok(true),
                Err(
                    object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. },
                ) => Ok(false),
                Err(_) => Err("EIO"),
            }
        })
    }

    pub(super) fn immutable(&self, key: &str, body: Vec<u8>) -> Result<()> {
        let len = body.len();
        let expected = store::sha256_bytes(&body);
        if !self.put(key, body, PutMode::Create)? {
            let (existing, _) = self.read(key, len, None)?.ok_or("EIO")?;
            if store::sha256_bytes(&existing) != expected {
                return Err("EIO");
            }
        }
        Ok(())
    }
}
