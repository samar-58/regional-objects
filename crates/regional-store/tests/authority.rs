use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt};
use regional_store::{RegionalStore, SNAPSHOT_LIMIT};
use std::sync::Arc;

async fn contract(store: RegionalStore) {
    store.qualify_provider().await.unwrap();
    assert_eq!(store.load("k").await.unwrap(), None);
    let e = store.acquire("k").await.unwrap();
    let (a, b) = tokio::join!(
        store.publish("k", e, 0, b"one", Some(42), "a"),
        store.publish("k", e, 0, b"two", Some(42), "b")
    );
    let a = a.unwrap();
    assert_ne!(a, b.unwrap());
    let (data, op) = if a { (b"one", "a") } else { (b"two", "b") };
    let next = store.acquire("k").await.unwrap();
    assert!(next > e);
    assert!(store.publish("k", e, 0, data, Some(42), op).await.unwrap());
    assert!(store
        .publish("k", e, 0, b"changed", Some(42), op)
        .await
        .is_err());
    assert!(!store.publish("k", e, 1, data, None, "old").await.unwrap());
    assert_eq!(
        store.load("k").await.unwrap(),
        Some((1, data.to_vec(), Some(42)))
    );
    assert!(store.due_keys(41).await.unwrap().is_empty());
    assert_eq!(store.due_keys(42).await.unwrap(), ["k"]);
    assert!(store
        .publish("k", next, 1, data, None, "clear")
        .await
        .unwrap());
    assert!(store.due_keys(100).await.unwrap().is_empty());
}

#[tokio::test]
async fn memory_contract() {
    contract(RegionalStore::new(Arc::new(InMemory::new()), "test").unwrap()).await
}

#[tokio::test]
async fn damaged_blobs_fail_restore_and_reuse() {
    use futures::TryStreamExt;
    let memory = Arc::new(InMemory::new());
    let store = RegionalStore::new(memory.clone(), "a").unwrap();
    let other = RegionalStore::new(memory.clone(), "b").unwrap();
    let epoch = store.acquire("k").await.unwrap();
    assert!(store
        .publish("k", epoch, 0, &vec![0; SNAPSHOT_LIMIT + 1], None, "x")
        .await
        .is_err());
    assert!(store
        .publish("k", epoch, 0, b"data", None, "x")
        .await
        .unwrap());
    assert!(other.load("k").await.unwrap().is_none());
    let blob = memory
        .list(Some(&Path::from("a/snapshots-v1")))
        .try_next()
        .await
        .unwrap()
        .unwrap()
        .location;
    memory.put(&blob, "bad".into()).await.unwrap();
    assert!(store.load("k").await.is_err());
    assert!(store
        .publish("k", epoch, 1, b"data", None, "y")
        .await
        .is_err());
}

#[cfg(feature = "s3")]
#[tokio::test]
#[ignore = "requires explicitly configured disposable bucket"]
async fn configured_s3() {
    let bucket = std::env::var("REGIONAL_TEST_BUCKET").unwrap();
    let root = std::env::var("REGIONAL_TEST_PREFIX").unwrap();
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    contract(
        RegionalStore::from_s3_env(&bucket, &format!("{root}/{nonce}-{}", std::process::id()))
            .unwrap(),
    )
    .await
}

#[tokio::test]
async fn legacy_and_unknown_formats_fail_closed() {
    for path in ["a/heads-v1/00", "a/authority-format"] {
        let memory = Arc::new(InMemory::new());
        memory
            .put(&Path::from(path), "unknown".into())
            .await
            .unwrap();
        let store = RegionalStore::new(memory, "a").unwrap();
        assert!(store.due_keys(0).await.is_err());
        assert!(store.acquire("k").await.is_err());
        assert!(store.load("k").await.is_err());
    }
}

#[tokio::test]
async fn sorted_hints_require_recheck_after_takeover() {
    let store = RegionalStore::new(Arc::new(InMemory::new()), "test").unwrap();
    for (key, time) in [("z", 1), ("b", 2), ("a", 2), ("future", 4)] {
        let epoch = store.acquire(key).await.unwrap();
        assert!(store
            .publish(key, epoch, 0, b"value", Some(time), "set")
            .await
            .unwrap());
    }
    let hints = store.due_keys(2).await.unwrap();
    assert_eq!(hints, ["z", "a", "b"]);
    let key = &hints[0];
    assert!(store
        .publish(key, 1, 1, b"value", None, "clear")
        .await
        .unwrap());
    let epoch = store.acquire(key).await.unwrap();
    assert_eq!(store.load(key).await.unwrap().unwrap().2, None);
    assert!(!store
        .publish(key, epoch, 1, b"stale", None, "fire")
        .await
        .unwrap());
}

#[tokio::test]
async fn inspection_leaves_empty_prefix_untouched() {
    use futures::TryStreamExt;
    let memory = Arc::new(InMemory::new());
    let store = RegionalStore::new(memory.clone(), "test").unwrap();
    assert!(store.load("missing").await.unwrap().is_none());
    assert!(store.due_keys(0).await.unwrap().is_empty());
    assert!(memory.list(None).try_next().await.unwrap().is_none());
    store.acquire("missing").await.unwrap();
    memory
        .head(&Path::from("test/authority-format"))
        .await
        .unwrap();
}
