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
        self.inner.get_opts(path, opts).await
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
        self.inner.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn delete(&self, p: &Path) -> Result<()> {
        self.inner.delete(p).await
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy(&self, a: &Path, b: &Path) -> Result<()> {
        self.inner.copy(a, b).await
    }
    async fn copy_if_not_exists(&self, a: &Path, b: &Path) -> Result<()> {
        self.inner.copy_if_not_exists(a, b).await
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
        let path = prefix.child(format!("{id:03x}"));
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
