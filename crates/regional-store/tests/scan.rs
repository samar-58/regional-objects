use futures::{stream::BoxStream, TryStreamExt};
use object_store::{memory::InMemory, path::Path, *};
use regional_store::RegionalStore;
use std::{
    fmt,
    sync::{
        atomic::{AtomicUsize, Ordering::Relaxed},
        Arc,
    },
};

#[derive(Debug, Default)]
struct Meter {
    inner: InMemory,
    gets: AtomicUsize,
    lists: AtomicUsize,
    lose_head_reply: std::sync::atomic::AtomicBool,
    ignore_condition: AtomicUsize,
    hide_blob_once: std::sync::atomic::AtomicBool,
    hide_validator: std::sync::atomic::AtomicBool,
    marker_race: std::sync::atomic::AtomicBool,
    hide_marker_once: std::sync::atomic::AtomicBool,
    // Simulate LIST returning stale or absent validators.
    listing: AtomicUsize,
}

impl fmt::Display for Meter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("meter")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Meter {
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        self.gets.fetch_add(1, Relaxed);
        if (path.as_ref().contains("/snapshots-v1/") && self.hide_blob_once.swap(false, Relaxed))
            || (path.filename() == Some("authority-format")
                && self.hide_marker_once.swap(false, Relaxed))
        {
            return Err(Error::NotFound {
                path: path.to_string(),
                source: "temporarily invisible".into(),
            });
        }
        let mut result = self.inner.get_opts(path, opts).await?;
        if self.hide_validator.load(Relaxed) {
            result.meta.e_tag = None;
            result.meta.version = None;
        }
        Ok(result)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.lists.fetch_add(1, Relaxed);
        let listing = self.listing.load(Relaxed);
        Box::pin(self.inner.list(prefix).map_ok(move |mut m| {
            if listing != 0 {
                m.e_tag = (listing == 1).then(|| "stale".into());
                m.version = None;
            }
            m
        }))
    }
    async fn put_opts(&self, p: &Path, b: PutPayload, o: PutOptions) -> Result<PutResult> {
        if p.filename() == Some("authority-format") && self.marker_race.swap(false, Relaxed) {
            self.inner.put(p, b.clone()).await?;
            self.hide_marker_once.store(true, Relaxed);
        }
        let fault = self.ignore_condition.load(Relaxed);
        let bypass = match &o.mode {
            PutMode::Update(_) => fault == 1,
            PutMode::Create => fault == 2,
            _ => false,
        };
        let corrupt_rejection = matches!(
            (&o.mode, fault),
            (PutMode::Update(_), 3) | (PutMode::Create, 4)
        );
        if corrupt_rejection {
            match self.inner.put_opts(p, b.clone(), o.clone()).await {
                Ok(result) => return Ok(result),
                Err(e @ (Error::AlreadyExists { .. } | Error::Precondition { .. })) => {
                    self.inner.put(p, b).await?;
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
        let result = if bypass {
            self.inner.put(p, b).await?
        } else {
            self.inner.put_opts(p, b, o).await?
        };
        if p.as_ref().contains("/heads-v2-") && self.lose_head_reply.swap(false, Relaxed) {
            return Err(Error::Generic {
                store: "fault",
                source: "lost response after commit".into(),
            });
        }
        Ok(result)
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn scan_counts_and_recovery() {
    let meter = Arc::new(Meter::default());
    let open = || RegionalStore::new(meter.clone(), "test").unwrap();
    let writer = open();
    let prefix = Path::from("test/heads-v2-sha256-high12-json128");
    let epoch = writer.acquire("key").await.unwrap();
    let changed = meter
        .inner
        .list(Some(&prefix))
        .try_next()
        .await
        .unwrap()
        .unwrap()
        .location;
    for id in 0..4096 {
        let path = prefix.clone().join(format!("{id:03x}"));
        if path != changed {
            meter.inner.put(&path, "{}".into()).await.unwrap();
        }
    }
    let scan = open();
    scan.load("missing").await.unwrap(); // Validate format before measuring scans.
    meter.gets.store(0, Relaxed);
    meter.lists.store(0, Relaxed);
    assert!(scan.due_keys(10).await.unwrap().is_empty());
    assert_eq!(meter.gets.swap(0, Relaxed), 4096);
    assert!(scan.due_keys(10).await.unwrap().is_empty());
    assert_eq!(meter.gets.load(Relaxed), 0);
    assert_eq!(meter.lists.load(Relaxed), 2);
    assert!(writer
        .publish("key", epoch, 0, b"x", Some(10), "set")
        .await
        .unwrap());
    meter.gets.store(0, Relaxed);
    assert_eq!(scan.due_keys(10).await.unwrap(), ["key"]);
    assert_eq!(meter.gets.load(Relaxed), 1);
    assert_eq!(open().due_keys(10).await.unwrap(), ["key"]);
    meter.inner.delete(&changed).await.unwrap();
    assert!(scan.due_keys(10).await.unwrap().is_empty());
}

#[tokio::test]
async fn unmatched_or_missing_list_validators_require_reads() {
    for listing in [1, 2] {
        let meter = Arc::new(Meter::default());
        let store = RegionalStore::new(meter.clone(), "test").unwrap();
        let epoch = store.acquire("key").await.unwrap();
        meter.listing.store(listing, Relaxed);
        assert!(store.due_keys(0).await.unwrap().is_empty());
        assert!(store
            .publish("key", epoch, 0, b"x", Some(0), "set")
            .await
            .unwrap());
        meter.gets.store(0, Relaxed);
        assert_eq!(store.due_keys(0).await.unwrap(), ["key"]);
        assert_eq!(meter.gets.load(Relaxed), 1);
    }
}

#[tokio::test]
async fn probe_rejects_ignored_conditions_and_removes_its_object() {
    for fault in 0..=4 {
        let meter = Arc::new(Meter::default());
        let sibling = Path::from("test/cas-probes-v1/another-startup");
        meter.inner.put(&sibling, "peer".into()).await.unwrap();
        meter.ignore_condition.store(fault, Relaxed);
        let store = RegionalStore::new(meter.clone(), "test").unwrap();
        assert_eq!(store.qualify_provider().await.is_ok(), fault == 0);
        let remaining: Vec<_> = meter.inner.list(None).try_collect().await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].location, sibling);
    }
}

#[tokio::test]
async fn lost_commit_reply_then_takeover_and_superseding_revision() {
    let meter = Arc::new(Meter::default());
    let open = || RegionalStore::new(meter.clone(), "test").unwrap();
    let original = open();
    let epoch = original.acquire("k").await.unwrap();
    meter.lose_head_reply.store(true, Relaxed);
    let retry = || original.publish("k", epoch, 0, b"receipt:A", None, "A");
    assert!(matches!(
        retry().await,
        Err(regional_store::Error::Store(_))
    ));
    let successor = open();
    let next = successor.acquire("k").await.unwrap();
    assert!(retry().await.unwrap());
    assert_eq!(successor.load("k").await.unwrap().unwrap().0, 1);
    assert!(successor
        .publish("k", next, 1, b"receipts:A,B", Some(42), "B")
        .await
        .unwrap());
    assert!(!retry().await.unwrap());
    assert_eq!(
        open().load("k").await.unwrap(),
        Some((2, b"receipts:A,B".to_vec(), Some(42)))
    );
}

#[tokio::test]
async fn invisible_conflict_targets_can_be_retried() {
    use regional_store::Error::Busy;
    let meter = Arc::new(Meter::default());
    let store = RegionalStore::new(meter.clone(), "test").unwrap();
    meter.marker_race.store(true, Relaxed);
    assert!(matches!(store.acquire("k").await, Err(Busy)));
    let epoch = store.acquire("k").await.unwrap();
    assert!(store
        .publish("k", epoch, 0, b"same", None, "first")
        .await
        .unwrap());
    meter.hide_blob_once.store(true, Relaxed);
    let retry = || store.publish("k", epoch, 1, b"same", None, "second");
    assert!(matches!(retry().await, Err(Busy)));
    assert_eq!(store.load("k").await.unwrap().unwrap().0, 1);
    assert!(retry().await.unwrap());
}

#[tokio::test]
async fn missing_validators_and_invalid_counters_fail_closed() {
    use regional_store::Error::Invalid;
    let meter = Arc::new(Meter::default());
    let store = RegionalStore::new(meter.clone(), "test").unwrap();
    for (epoch, previous) in [(0, 0), (-1, 0), (1, -1), (1, i64::MAX)] {
        assert!(matches!(
            store.publish("k", epoch, previous, b"x", None, "op").await,
            Err(Invalid(_))
        ));
    }
    assert!(meter.inner.list(None).try_next().await.unwrap().is_none());
    assert_eq!(store.acquire("k").await.unwrap(), 1);
    meter.hide_validator.store(true, Relaxed);
    assert!(matches!(store.acquire("k").await, Err(Invalid(_))));
    assert!(matches!(store.qualify_provider().await, Err(Invalid(_))));
    meter.hide_validator.store(false, Relaxed);
    assert_eq!(store.acquire("k").await.unwrap(), 2);
}

#[tokio::test]
async fn load_changed_reads_only_the_shard_for_a_cached_revision() {
    let meter = Arc::new(Meter::default());
    let store = RegionalStore::new(meter.clone(), "test").unwrap();
    let epoch = store.acquire("key").await.unwrap();
    store.load("key").await.unwrap(); // Validate format before measuring.
    meter.gets.store(0, Relaxed);
    assert_eq!(store.load_changed("key", 0).await.unwrap(), None);
    assert_eq!(store.load_changed("missing", 0).await.unwrap(), None);
    assert_eq!(store.load_changed("missing", 3).await.unwrap(), Some(None));
    assert_eq!(meter.gets.swap(0, Relaxed), 3, "shard GETs only");
    assert!(store
        .publish("key", epoch, 0, b"one", Some(5), "a")
        .await
        .unwrap());
    let reads = store.snapshot_reads();
    meter.gets.store(0, Relaxed);
    assert_eq!(store.load_changed("key", 1).await.unwrap(), None);
    assert_eq!(
        (meter.gets.load(Relaxed), store.snapshot_reads()),
        (1, reads)
    );
    assert_eq!(
        store.load_changed("key", 0).await.unwrap(),
        Some(Some((1, b"one".to_vec(), Some(5))))
    );
    assert_eq!(
        (meter.gets.load(Relaxed), store.snapshot_reads()),
        (3, reads + 1)
    );
    // A newer head is returned from the same shard read, never the stale one.
    assert!(store
        .publish("key", epoch, 1, b"two", None, "b")
        .await
        .unwrap());
    assert_eq!(
        store.load_changed("key", 1).await.unwrap(),
        Some(Some((2, b"two".to_vec(), None)))
    );
    // A changed head whose blob is unreadable fails rather than going stale.
    meter.hide_blob_once.store(true, Relaxed);
    assert!(store.load_changed("key", 1).await.is_err());
}
