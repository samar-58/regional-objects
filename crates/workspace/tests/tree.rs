use regional_workspace::{Store, Tree};
use serde_json::json;
use tempfile::tempdir;

#[test]
fn cold_reads_dedup_and_private_branches() {
    let temp = tempdir().unwrap();
    let db = temp.path().join("artifacts");
    let store = || Store::open(&db, "agent/acme/a").unwrap();
    let mut tree = Tree::empty(store());
    tree.write_file("src/a", b"hello").unwrap();
    tree.write_file("vendor/b", &vec![255; 1 << 20]).unwrap();
    let (root, stats) = tree.finish().unwrap();
    assert_eq!(stats.new_objects, 5);
    assert!(Tree::open(Store::open(&db, "agent/other/a").unwrap(), &root).is_err());
    assert!(Tree::open(Store::open(&db, "agent/acme/b").unwrap(), &root).is_err());
    let mut tree = Tree::open(store(), &root).unwrap();
    assert_eq!(tree.stats().manifests_read, 1);
    assert_eq!(tree.read_file("src/a").unwrap(), b"hello");
    assert_eq!(tree.read_file("src/a").unwrap(), b"hello");
    tree.write_file("src/a", b"changed").unwrap();
    let (next, stats) = tree.finish().unwrap();
    assert_eq!(
        (stats.manifests_read, stats.blobs_read, stats.bytes_read),
        (2, 1, 5)
    );
    assert_eq!(stats.new_objects, 3);
    let mut original = Tree::open(store(), &root).unwrap();
    assert_eq!(original.read_file("src/a").unwrap(), b"hello");
    let mut tree = Tree::open(store(), &next).unwrap();
    tree.write_file("src/a", b"hello").unwrap();
    let (again, stats) = tree.finish().unwrap();
    assert_eq!(stats.blobs_read, 0);
    assert_eq!(stats.bytes_stored, 0);
    assert_eq!(root, again);
}

#[test]
fn import_preserves_binary_and_rejects_corruption_and_partial_staging() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("src");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("bin"), [0, 255, 0]).unwrap();
    let db = temp.path().join("db");
    let store = || Store::open(&db, "a").unwrap();
    let (root, _) = store().import(&dir).unwrap();
    let mut tree = Tree::open(store(), &root).unwrap();
    assert_eq!(tree.read_file("bin").unwrap(), [0, 255, 0]);
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute("UPDATE workspace_usage SET objects=249999", [])
        .unwrap();
    tree.write_file("new", b"no").unwrap();
    assert_eq!(tree.finish().unwrap_err(), "ENOSPC");
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM workspace_artifacts", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 2);
    conn.execute(
        "UPDATE workspace_artifacts SET body=x'010203' WHERE length(body)=3",
        [],
    )
    .unwrap();
    let mut tree = Tree::open(store(), &root).unwrap();
    assert_eq!(tree.read_file("bin").unwrap_err(), "EIO");
    assert_eq!(store().import(&dir).unwrap_err(), "EIO");
    conn.execute("DELETE FROM workspace_artifacts WHERE digest=?1", [&root])
        .unwrap();
    assert!(Tree::open(store(), &root).is_err());
}

#[test]
fn handles_survive_rename_and_unlink_and_never_escape_the_tree() {
    let mut tree = Tree::empty(Store::open(std::path::Path::new(":memory:"), "a").unwrap());
    tree.write_file("src/a", b"hello").unwrap();
    let mut rpc = |v: serde_json::Value| tree.request(v.to_string().as_bytes());
    let ino = rpc(json!({"op":"open","path":"/src/a","truncate":false})).unwrap();
    rpc(json!({"op":"rename","from":"/src/a","to":"/b"})).unwrap();
    rpc(json!({"op":"write","ino":ino,"offset":0,"data":"YQ=="})).unwrap();
    rpc(json!({"op":"remove","path":"/b","dir":false})).unwrap();
    assert_eq!(
        rpc(json!({"op":"read","ino":ino,"offset":0,"length":10})).unwrap(),
        "YWVsbG8="
    );
    for target in ["/etc/passwd", "../outside", "a/../../b", "a//b"] {
        assert!(rpc(json!({"op":"link","path":"/l","target":target})).is_err());
    }
    assert!(rpc(json!({"op":"stat","path":"/../secret"})).is_err());
    assert!(rpc(json!({"op":"write","ino":999,"offset":0,"data":"YQ=="})).is_err());
    assert!(rpc(json!({"op":"fsetattr","ino":ino,"attr":{"size":1000000000}})).is_err());
    assert!(tree.list_files(16).unwrap().is_empty());
}

#[test]
fn shared_layers_are_tenant_scoped_and_edits_survive_cache_eviction() {
    let temp = tempdir().unwrap();
    let db = temp.path().join("artifacts");
    let library = temp.path().join("library");
    let project = temp.path().join("project");
    std::fs::create_dir(&library).unwrap();
    std::fs::create_dir(&project).unwrap();
    std::fs::write(library.join("version"), b"shared").unwrap();
    let (layer, _) = Store::open_layers(&db, "acme")
        .unwrap()
        .import(&library)
        .unwrap();
    let mounts = [("vendor", layer.as_str())];
    let cache = regional_workspace::ArtifactCache::new(db.clone());
    let issuer = cache.open("agent/acme/a").unwrap();
    let other = cache.open("agent/other/a").unwrap();
    let (root, stats) = issuer.import_with_layers(&project, &mounts).unwrap();
    assert_eq!(stats.new_objects, 1);
    let mut first = Tree::open(issuer, &root).unwrap();
    assert_eq!(first.read_file("vendor/version").unwrap(), b"shared");
    // Overwrite a live, cached inode in place. The peer below must still
    // read the original bytes from that same cache entry.
    let ino = first
        .request(br#"{"op":"open","path":"/vendor/version","truncate":false}"#)
        .unwrap();
    let write = json!({"op":"write","ino":ino,"offset":0,"data":"cHJpdmF0ZQ=="});
    first.request(write.to_string().as_bytes()).unwrap();
    let (next, stats) = first.finish().unwrap();
    assert_eq!(stats.new_objects, 3);

    let peer = cache.open("agent/acme/b").unwrap();
    assert!(Tree::open(cache.open("agent/acme/b").unwrap(), &next).is_err());
    let (peer_root, _) = peer.import_with_layers(&project, &mounts).unwrap();
    assert_eq!(root, peer_root);
    let mut second = Tree::open(peer, &peer_root).unwrap();
    assert_eq!(second.read_file("vendor/version").unwrap(), b"shared");
    assert_eq!(second.stats().cache_hits, 2);
    assert!(other.import_with_layers(&project, &mounts).is_err());
    assert!(Tree::open(other, &layer).is_err());
    std::fs::create_dir(project.join("vendor")).unwrap();
    assert_eq!(
        cache
            .open("agent/acme/c")
            .unwrap()
            .import_with_layers(&project, &mounts)
            .unwrap_err(),
        "EEXIST"
    );
    drop(cache);
    let mut cold = Tree::open(Store::open(&db, "agent/acme/a").unwrap(), &next).unwrap();
    assert_eq!(cold.read_file("vendor/version").unwrap(), b"private");
}
