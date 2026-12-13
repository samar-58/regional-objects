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
    assert_eq!(stats.new_objects, 6); // repeated chunks share a single artifact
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

#[test]
fn diff_reports_changes_against_an_imported_base_and_clear_replaces_contents() {
    let temp = tempdir().unwrap();
    let db = temp.path().join("artifacts");
    let store = || Store::open(&db, "agent/acme/a").unwrap();
    let mut tree = Tree::empty(store());
    tree.write_file("README.md", b"hello").unwrap();
    tree.write_file("src/keep.ts", b"same").unwrap();
    tree.write_file("src/old/gone.ts", b"x").unwrap();
    tree.write_file("bin/run", b"#!/bin/sh").unwrap();
    tree.set_executable("bin/run", true).unwrap();
    tree.symlink("docs/latest", "README.md").unwrap();
    let (base, _) = tree.finish().unwrap();

    let mut next = Tree::open(store(), &base).unwrap();
    assert_eq!(next.file_info("bin/run").unwrap(), (9, true));
    next.write_file("README.md", b"hello, world").unwrap();
    next.delete_file("src/old/gone.ts").unwrap();
    next.write_file("src/new.ts", &vec![7; 70_000]).unwrap();
    next.set_executable("bin/run", false).unwrap();
    let (head, _) = next.finish().unwrap();

    let mut head_tree = Tree::open(store(), &head).unwrap();
    let mut base_tree = Tree::open(store(), &base).unwrap();
    let changes = head_tree.diff(&mut base_tree, 100).unwrap();
    let summary: Vec<_> = changes
        .iter()
        .map(|c| (c.path.as_str(), c.status))
        .collect();
    assert_eq!(
        summary,
        [
            ("README.md", "modified"),
            ("bin/run", "modified"),
            ("src/new.ts", "added"),
            ("src/old/gone.ts", "deleted"),
        ]
    );
    assert_eq!(changes[2].size, 70_000);
    assert!(!changes[1].executable);
    assert!(Tree::open(store(), &head)
        .unwrap()
        .diff(&mut base_tree, 2)
        .is_err());
    let mut same = Tree::open(store(), &base).unwrap();
    assert!(same
        .diff(&mut Tree::open(store(), &base).unwrap(), 10)
        .unwrap()
        .is_empty());

    let mut replaced = Tree::open(store(), &head).unwrap();
    replaced.clear();
    replaced.write_file("only.txt", b"fresh").unwrap();
    let (root, _) = replaced.finish().unwrap();
    let mut fresh = Tree::open(store(), &root).unwrap();
    assert_eq!(fresh.list_files(10).unwrap(), ["only.txt"]);
    assert!(fresh.symlink("bad", "../escape").is_err());
}

#[test]
fn ranges_verify_only_intersecting_chunks_and_reuse_unmodified_parts() {
    use regional_workspace::CHUNK;
    let temp = tempdir().unwrap();
    let db = temp.path().join("store");
    let store = || Store::open(&db, "agent/t/w").unwrap();
    let mut tree = Tree::empty(store());
    let bytes = [vec![1; CHUNK], vec![2; CHUNK], vec![3; CHUNK]].concat();
    tree.write_file("large", &bytes).unwrap();
    let (root, _) = tree.finish().unwrap();
    let mut tree = Tree::open(store(), &root).unwrap();
    assert_eq!(
        tree.read_range("large", CHUNK - 1, CHUNK + 1).unwrap(),
        [1, 2]
    );
    tree.write_at("large", 0, b"hello", false).unwrap();
    let (head, stats) = tree.finish().unwrap();
    assert_eq!(stats.new_objects, 3);
    assert!(stats.bytes_stored < CHUNK + 1000);
    let mut tree = Tree::open(store(), &head).unwrap();
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute(
        "UPDATE workspace_artifacts SET body=x'00' WHERE body=?1",
        [vec![3u8; CHUNK]],
    )
    .unwrap();
    assert_eq!(tree.read_range("large", 0, 5).unwrap(), b"hello");
    assert_eq!(
        tree.read_range("large", CHUNK * 2, usize::MAX).unwrap_err(),
        "EIO"
    );
    assert_eq!(tree.read_file("large").unwrap_err(), "EIO");
}

#[test]
fn fork_mount_keeps_source_clean_and_requires_the_tenants_layer() {
    let temp = tempdir().unwrap();
    let db = temp.path().join("artifacts");
    let cache = regional_workspace::ArtifactCache::new(db.clone());
    let project = cache.open("agent/acme/project").unwrap();
    let dest = "agent/acme/check";
    let check = cache.open(dest).unwrap();
    let mut source = Tree::empty(cache.open("agent/acme/project").unwrap());
    source.write_file("package.json", b"{}").unwrap();
    let head = source.finish().unwrap().0;
    project.fork_into(&head, dest).unwrap();
    let folder = temp.path().join("cache");
    std::fs::create_dir(&folder).unwrap();
    std::fs::write(folder.join("package"), b"pinned").unwrap();
    let layer = Store::open_layers(&db, "other")
        .unwrap()
        .import(&folder)
        .unwrap()
        .0;
    assert_eq!(
        check.mount_layer(&head, "cache", &layer).unwrap_err(),
        "EIO"
    );
    assert_eq!(check.mount_layer(&head, "cache", &head).unwrap_err(), "EIO");
    assert_eq!(
        Store::open_layers(&db, "acme")
            .unwrap()
            .import(&folder)
            .unwrap()
            .0,
        layer
    );
    assert_eq!(
        check
            .mount_layer(&head, "package.json", &layer)
            .unwrap_err(),
        "EEXIST"
    );
    let root = check.mount_layer(&head, "cache", &layer).unwrap();
    let mut fork = Tree::open(check, &root).unwrap();
    assert_eq!(fork.read_file("cache/package").unwrap(), b"pinned");
    assert_eq!(fork.read_file("package.json").unwrap(), b"{}");
    assert_eq!(
        Tree::open(project, &head)
            .unwrap()
            .read_file("cache/package")
            .unwrap_err(),
        "ENOENT"
    );
}
