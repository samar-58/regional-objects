use base64::{engine::general_purpose::STANDARD, Engine};
use regional_workspace::{ArtifactCache, Store, Tree, CHUNK, MAX_FILE};
use serde_json::{json, Value};
use tempfile::tempdir;

const SCOPE: &str = "agent/demo/a";

fn publish(store: Store, bytes: &[u8]) -> String {
    let mut tree = Tree::empty(store);
    tree.write_file("file", bytes).unwrap();
    tree.finish().unwrap().0
}

fn rpc(tree: &mut Tree, request: Value) -> regional_workspace::Result<Value> {
    tree.request(request.to_string().as_bytes())
}

fn open(tree: &mut Tree) -> Value {
    rpc(tree, json!({"op":"open","path":"/file","truncate":false})).unwrap()
}

fn read(tree: &mut Tree, ino: &Value, offset: usize, length: usize) -> Vec<u8> {
    let response = rpc(
        tree,
        json!({"op":"read","ino":ino,"offset":offset,"length":length}),
    )
    .unwrap();
    STANDARD.decode(response.as_str().unwrap()).unwrap()
}

fn resize(tree: &mut Tree, ino: &Value, size: usize) {
    rpc(
        tree,
        json!({"op":"fsetattr","ino":ino,"attr":{"size":size}}),
    )
    .unwrap();
}

#[test]
fn mounted_edits_reuse_untouched_parts_on_cold_and_warm_attempts() {
    let temp = tempdir().unwrap();
    let db = temp.path().join("store");
    let cache = ArtifactCache::new(db.clone());
    let store = || cache.open(SCOPE).unwrap();
    let original = [vec![1; CHUNK], vec![2; CHUNK], vec![3; CHUNK], vec![4; 31]].concat();
    let root = publish(store(), &original);
    let offset = CHUNK + 7;
    for (value, warm) in [(8, false), (9, true)] {
        let mut tree = Tree::open(store(), &root).unwrap();
        let ino = open(&mut tree);
        assert!(read(&mut tree, &ino, usize::MAX, CHUNK).is_empty());
        assert!(read(&mut tree, &ino, offset, 0).is_empty());
        assert_eq!(tree.stats().bytes_read, 0);
        assert_eq!(read(&mut tree, &ino, offset, 1), [2]);
        rpc(
            &mut tree,
            json!({"op":"write","ino":ino,"offset":offset,"data":STANDARD.encode([value])}),
        )
        .unwrap();
        assert_eq!(read(&mut tree, &ino, offset - 1, 3), [2, value, 2]);
        let (changed, stats) = tree.finish().unwrap();
        assert_eq!(stats.blobs_read, 1);
        assert_eq!(stats.bytes_read, CHUNK);
        assert_eq!(stats.new_objects, 3);
        assert_eq!(stats.bytes_rechecked, 0);
        assert_eq!(stats.bytes_staged, stats.bytes_stored);
        assert!(stats.bytes_staged < CHUNK + 1024);
        assert_eq!(
            stats.bytes_fetched,
            if warm { 0 } else { stats.bytes_staged }
        );
        assert_eq!(stats.cache_hits, if warm { 3 } else { 0 });
        let mut expected = original.clone();
        expected[offset] = value;
        let mut cold = Tree::open(Store::open(&db, SCOPE).unwrap(), &changed).unwrap();
        assert_eq!(cold.read_file("file").unwrap(), expected);
    }
}

#[test]
fn boundary_writes_and_whole_reads_preserve_private_parts_and_handle_identity() {
    let temp = tempdir().unwrap();
    let db = temp.path().join("store");
    let store = || Store::open(&db, SCOPE).unwrap();
    let mut expected = vec![1; 3 * CHUNK + 7];
    let root = publish(store(), &expected);
    let mut tree = Tree::open(store(), &root).unwrap();
    let ino = open(&mut tree);
    rpc(
        &mut tree,
        json!({"op":"rename","from":"/file","to":"/renamed"}),
    )
    .unwrap();
    rpc(
        &mut tree,
        json!({"op":"write","ino":ino,"offset":CHUNK-1,"data":"QUI="}),
    )
    .unwrap();
    expected[CHUNK - 1..=CHUNK].copy_from_slice(b"AB");
    assert_eq!(read(&mut tree, &ino, CHUNK - 2, 4), b"\x01AB\x01");
    assert_eq!(tree.stats().bytes_read, 2 * CHUNK);
    assert_eq!(read(&mut tree, &ino, 3 * CHUNK, usize::MAX), [1; 7]);
    assert_eq!(tree.read_file("renamed").unwrap(), expected);
    tree.write_at("renamed", CHUNK, b"Z", false).unwrap();
    expected[CHUNK] = b'Z';
    let (head, stats) = tree.finish().unwrap();
    assert_eq!(stats.bytes_read, expected.len());
    assert_eq!(stats.bytes_rechecked, 0);
    assert!(stats.bytes_staged < 2 * CHUNK + 1024);
    assert_eq!(
        Tree::open(store(), &head)
            .unwrap()
            .read_file("renamed")
            .unwrap(),
        expected
    );
}

#[test]
fn truncation_sparse_growth_and_rewrites_match_fresh_content_digests() {
    let temp = tempdir().unwrap();
    let db = temp.path().join("store");
    let store = || Store::open(&db, SCOPE).unwrap();
    let original = vec![33; 3 * CHUNK + 17];
    let root = publish(store(), &original);
    for size in [0, 5, CHUNK, CHUNK + 3, 2 * CHUNK, 4 * CHUNK + 1] {
        let mut tree = Tree::open(store(), &root).unwrap();
        let ino = open(&mut tree);
        resize(&mut tree, &ino, size);
        let mut expected = original.clone();
        expected.resize(size, 0);
        let (head, stats) = tree.finish().unwrap();
        if size.is_multiple_of(CHUNK) {
            assert_eq!(stats.bytes_read, 0);
        }
        assert_eq!(head, publish(store(), &expected));
    }

    let mut tree = Tree::open(store(), &root).unwrap();
    let ino = open(&mut tree);
    let mut expected = original;
    resize(&mut tree, &ino, CHUNK + 3);
    expected.truncate(CHUNK + 3);
    tree.write_at("file", 3 * CHUNK + 5, b"tail", false)
        .unwrap();
    expected.resize(3 * CHUNK + 5, 0);
    expected.extend(b"tail");
    assert_eq!(read(&mut tree, &ino, CHUNK, 7), [33, 33, 33, 0, 0, 0, 0]);
    assert_eq!(tree.read_file("file").unwrap(), expected);
    resize(&mut tree, &ino, 7);
    resize(&mut tree, &ino, CHUNK + 2);
    expected.truncate(7);
    expected.resize(CHUNK + 2, 0);
    assert_eq!(tree.write_at("file", MAX_FILE, b"x", false), Err("EFBIG"));
    assert_eq!(tree.write_at("file", usize::MAX, b"x", false), Err("EFBIG"));
    assert_eq!(tree.finish().unwrap().0, publish(store(), &expected));
}

#[test]
fn corrupt_part_aborts_a_crossing_write_before_modifying_either_side() {
    let temp = tempdir().unwrap();
    let db = temp.path().join("store");
    let store = || Store::open(&db, SCOPE).unwrap();
    let root = publish(store(), &[vec![1; CHUNK], vec![2; CHUNK]].concat());
    let conn = rusqlite::Connection::open(&db).unwrap();
    assert_eq!(
        conn.execute(
            "UPDATE workspace_artifacts SET body=?1 WHERE body=?2",
            [vec![7u8; CHUNK], vec![2u8; CHUNK]]
        )
        .unwrap(),
        1
    );
    let mut tree = Tree::open(store(), &root).unwrap();
    let ino = open(&mut tree);
    assert_eq!(read(&mut tree, &ino, CHUNK - 1, 1), [1]);
    assert_eq!(
        rpc(
            &mut tree,
            json!({"op":"write","ino":ino,"offset":CHUNK-1,"data":"QUI="})
        ),
        Err("EIO")
    );
    assert_eq!(read(&mut tree, &ino, CHUNK - 1, 1), [1]);
    assert_eq!(tree.read_range("file", CHUNK, CHUNK + 1), Err("EIO"));
    let (head, stats) = tree.finish().unwrap();
    assert_eq!(head, root);
    assert_eq!(stats.bytes_staged, 0);
}

#[test]
fn layer_edits_and_forks_reuse_shared_parts_without_copying_them_to_the_agent() {
    let temp = tempdir().unwrap();
    let db = temp.path().join("store");
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let original = [vec![1; CHUNK], vec![2; CHUNK], vec![3; 10]].concat();
    let layer = publish(Store::open_layers(&db, "demo").unwrap(), &original);
    let cache = ArtifactCache::new(db.clone());
    let mounted = |scope| {
        let store = cache.open(scope).unwrap();
        let (root, _) = store
            .import_with_layers(&project, &[("deps", &layer)])
            .unwrap();
        Tree::open(store, &root).unwrap()
    };
    let mut tree = mounted(SCOPE);
    tree.write_at("deps/file", CHUNK + 3, b"edit", false)
        .unwrap();
    let (head, stats) = tree.finish().unwrap();
    assert_eq!(stats.new_objects, 4);
    assert_eq!(stats.bytes_read, CHUNK);
    assert_eq!(
        mounted("agent/demo/peer").read_file("deps/file").unwrap(),
        original
    );
    let fork = "agent/demo/fork";
    cache.open(SCOPE).unwrap().fork_into(&head, fork).unwrap();
    let mut expected = original;
    expected[CHUNK + 3..CHUNK + 7].copy_from_slice(b"edit");
    for scope in [SCOPE, fork] {
        let mut cold = Tree::open(Store::open(&db, scope).unwrap(), &head).unwrap();
        assert_eq!(cold.read_file("deps/file").unwrap(), expected);
    }
}
