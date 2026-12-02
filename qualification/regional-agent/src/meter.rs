//! Instrumented object store. Every provider request issued by RegionalStore
//! passes through here, so request counts by verb and object class, bytes
//! moved, conditional-write conflicts and per-request latency are measured at
//! the provider boundary rather than inferred.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

/// Object classes in the RegionalStore layout.
pub fn class(path: &Path) -> &'static str {
    let s = path.as_ref();
    if s.contains("/heads-v2-") {
        "shard"
    } else if s.contains("/snapshots-v1/") {
        "snapshot"
    } else if s.ends_with("/authority-format") {
        "format"
    } else if s.contains("/cas-probes-v1/") {
        "probe"
    } else if s.contains("/heads-v1") {
        "legacy"
    } else {
        "other"
    }
}

#[derive(Default, Clone)]
pub struct Counter {
    pub requests: u64,
    pub bytes: u64,
    /// Conditional failures (`Precondition` / `AlreadyExists`).
    pub conflicts: u64,
    pub not_found: u64,
    pub errors: u64,
    /// Objects returned by LIST.
    pub listed: u64,
    pub micros: Vec<u32>,
}

#[derive(Default)]
pub struct Tally {
    /// (verb, class) -> counter.
    pub by: BTreeMap<(&'static str, &'static str), Counter>,
    /// Distinct shard objects written, to verify shard placement.
    pub shards_written: BTreeSet<String>,
}

#[derive(Debug)]
pub struct Metered {
    inner: Arc<dyn ObjectStore>,
    tally: Arc<Mutex<Tally>>,
    delay: Duration,
    per_mib: Duration,
}

impl fmt::Display for Metered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Metered({})", self.inner)
    }
}

impl fmt::Debug for Tally {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Tally")
    }
}

impl Metered {
    /// `delay` is added to every request and `per_mib` per MiB of body moved,
    /// as an optional synthetic model of a remote store. Both default to zero.
    pub fn new(
        inner: Arc<dyn ObjectStore>,
        delay: Duration,
        per_mib: Duration,
    ) -> (Self, Arc<Mutex<Tally>>) {
        let tally = Arc::new(Mutex::new(Tally::default()));
        (
            Self {
                inner,
                tally: tally.clone(),
                delay,
                per_mib,
            },
            tally,
        )
    }

    async fn pause(&self) {
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
    }

    async fn transfer(&self, bytes: u64) {
        if !self.per_mib.is_zero() && bytes > 0 {
            tokio::time::sleep(self.per_mib.mul_f64(bytes as f64 / (1u64 << 20) as f64)).await;
        }
    }

    fn record<T>(
        &self,
        verb: &'static str,
        path: Option<&Path>,
        start: Instant,
        bytes: u64,
        result: &object_store::Result<T>,
    ) {
        let class = path.map_or("other", class);
        let mut t = self.tally.lock().unwrap();
        if verb == "PUT" && class == "shard" && result.is_ok() {
            if let Some(p) = path {
                t.shards_written.insert(p.to_string());
            }
        }
        let c = t.by.entry((verb, class)).or_default();
        c.requests += 1;
        c.micros
            .push(start.elapsed().as_micros().min(u32::MAX as u128) as u32);
        match result {
            Ok(_) => c.bytes += bytes,
            Err(object_store::Error::Precondition { .. })
            | Err(object_store::Error::AlreadyExists { .. }) => c.conflicts += 1,
            Err(object_store::Error::NotFound { .. }) => c.not_found += 1,
            Err(_) => c.errors += 1,
        }
    }
}

#[async_trait]
impl ObjectStore for Metered {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let start = Instant::now();
        self.pause().await;
        let bytes = payload.content_length() as u64;
        self.transfer(bytes).await;
        let r = self.inner.put_opts(location, payload, opts).await;
        self.record("PUT", Some(location), start, bytes, &r);
        r
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let start = Instant::now();
        let r = self.inner.put_multipart_opts(location, opts).await;
        self.record("MULTIPART", Some(location), start, 0, &r);
        r
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let start = Instant::now();
        self.pause().await;
        let head = options.head;
        let r = self.inner.get_opts(location, options).await;
        // Buffer the body so latency includes the transfer and bytes are exact.
        let r = match r {
            Ok(get) if !head => {
                let (meta, range, attributes) =
                    (get.meta.clone(), get.range.clone(), get.attributes.clone());
                match get.bytes().await {
                    Ok(body) => Ok((
                        body.len() as u64,
                        GetResult {
                            payload: GetResultPayload::Stream(
                                futures::stream::once(async move { Ok(body) }).boxed(),
                            ),
                            meta,
                            range,
                            attributes,
                        },
                    )),
                    Err(e) => Err(e),
                }
            }
            Ok(get) => Ok((0, get)),
            Err(e) => Err(e),
        };
        let bytes = r.as_ref().map_or(0, |(b, _)| *b);
        self.transfer(bytes).await;
        let r = r.map(|(_, g)| g);
        self.record(
            if head { "HEAD" } else { "GET" },
            Some(location),
            start,
            bytes,
            &r,
        );
        r
    }

    async fn get_range(&self, location: &Path, range: Range<u64>) -> object_store::Result<Bytes> {
        let start = Instant::now();
        self.pause().await;
        let r = self.inner.get_range(location, range).await;
        let bytes = r.as_ref().map_or(0, |b| b.len() as u64);
        self.record("GET", Some(location), start, bytes, &r);
        r
    }

    async fn head(&self, location: &Path) -> object_store::Result<ObjectMeta> {
        let start = Instant::now();
        self.pause().await;
        let r = self.inner.head(location).await;
        self.record("HEAD", Some(location), start, 0, &r);
        r
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        let start = Instant::now();
        self.pause().await;
        let r = self.inner.delete(location).await;
        self.record("DELETE", Some(location), start, 0, &r);
        r
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        // One LIST request per call; the in-memory provider returns a single
        // page. Objects listed are counted so S3 pagination (1,000 per page)
        // can be derived.
        let start = Instant::now();
        let tally = self.tally.clone();
        let delay = self.delay;
        let class_name = prefix.map_or("other", class);
        let inner = self.inner.list(prefix);
        let stream = futures::stream::once(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let items: Vec<_> = inner.collect().await;
            {
                let mut t = tally.lock().unwrap();
                let c = t.by.entry(("LIST", class_name)).or_default();
                c.requests += 1;
                c.listed += items.iter().filter(|i| i.is_ok()).count() as u64;
                c.errors += items.iter().filter(|i| i.is_err()).count() as u64;
                c.micros
                    .push(start.elapsed().as_micros().min(u32::MAX as u128) as u32);
            }
            futures::stream::iter(items)
        })
        .flatten();
        stream.boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let start = Instant::now();
        self.pause().await;
        let r = self.inner.list_with_delimiter(prefix).await;
        self.record("LIST", prefix, start, 0, &r);
        r
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let start = Instant::now();
        let r = self.inner.copy(from, to).await;
        self.record("COPY", Some(to), start, 0, &r);
        r
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let start = Instant::now();
        let r = self.inner.copy_if_not_exists(from, to).await;
        self.record("COPY", Some(to), start, 0, &r);
        r
    }
}

/// Counter snapshot without latency samples, for phase deltas.
#[derive(Clone, Default)]
pub struct Totals(pub BTreeMap<(&'static str, &'static str), (u64, u64, u64, u64)>);

impl Tally {
    pub fn totals(&self) -> Totals {
        Totals(
            self.by
                .iter()
                .map(|(k, c)| (*k, (c.requests, c.bytes, c.conflicts, c.listed)))
                .collect(),
        )
    }
    pub fn samples_len(&self) -> BTreeMap<(&'static str, &'static str), usize> {
        self.by.iter().map(|(k, c)| (*k, c.micros.len())).collect()
    }
}
