use super::*;
use object_store::memory::InMemory;
const A: &str = "agent/demo/a";
const B: &str = "agent/demo/b";

fn backend() -> Remote {
    Remote(Transport::new(Arc::new(InMemory::new()), "test").unwrap())
}
fn cold(remote: &Remote, scope: &str) -> Store {
    ArtifactCache::with_remote(remote.clone())
        .open(scope)
        .unwrap()
}

#[test]
fn independent_writers_merge_without_losing_an_earlier_root() {
    let remote = backend();
    let start = Arc::new(std::sync::Barrier::new(4));
    let workers: Vec<_> = (0..4u8)
        .map(|n| {
            let remote = remote.clone();
            let start = start.clone();
            std::thread::spawn(move || {
                let mut tree = Tree::empty(cold(&remote, A));
                tree.write_file("file", &[n; 16]).unwrap();
                start.wait();
                (n, tree.finish().unwrap().0)
            })
        })
        .collect();
    for worker in workers {
        let (n, root) = worker.join().unwrap();
        assert_eq!(
            Tree::open(cold(&remote, A), &root)
                .unwrap()
                .read_file("file")
                .unwrap(),
            [n; 16]
        );
        assert!(Tree::open(cold(&remote, B), &root).is_err());
    }
    assert_eq!(remote.catalog(A).unwrap().0.rows.len(), 8);
}

#[test]
fn fork_links_only_reachable_hashes_and_preserves_cold_reads() {
    let remote = backend();
    let mut tree = Tree::empty(cold(&remote, A));
    tree.write_file("private", b"private").unwrap();
    let (old, _) = tree.finish().unwrap();
    let mut tree = Tree::empty(cold(&remote, A));
    let data = [vec![1; CHUNK], vec![2; CHUNK], vec![3; CHUNK]].concat();
    tree.write_file("dir/large", &data).unwrap();
    tree.write_file("empty", &[]).unwrap();
    let (root, _) = tree.finish().unwrap();
    assert!(cold(&remote, A).fork_into(&root, "agent/other/b").is_err());
    cold(&remote, A).fork_into(&root, B).unwrap();
    assert!(Tree::open(cold(&remote, B), &old).is_err());
    let mut fork = Tree::open(cold(&remote, B), &root).unwrap();
    assert_eq!(
        fork.read_range("dir/large", CHUNK - 1, CHUNK + 1).unwrap(),
        [1, 2]
    );
    assert_eq!(fork.read_file("empty").unwrap().len(), 0);
    fork.write_at("dir/large", 0, b"edit", false).unwrap();
    let (changed, stats) = fork.finish().unwrap();
    assert_eq!(stats.new_objects, 4);
    assert_eq!(stats.bytes_read, 2 * CHUNK);
    assert_eq!(stats.bytes_staged, stats.bytes_stored);
    assert_eq!(stats.bytes_rechecked, 0);
    assert!(Tree::open(cold(&remote, A), &changed).is_err());
    assert_eq!(
        Tree::open(cold(&remote, A), &root)
            .unwrap()
            .read_file("dir/large")
            .unwrap(),
        data
    );
    let mut expected = data;
    expected[..4].copy_from_slice(b"edit");
    assert_eq!(
        Tree::open(cold(&remote, B), &changed)
            .unwrap()
            .read_file("dir/large")
            .unwrap(),
        expected
    );
}

#[test]
fn corrupt_pack_and_index_fail_closed_including_dedup() {
    let remote = backend();
    let write = || {
        let mut tree = Tree::empty(cold(&remote, A));
        tree.write_file("x", b"real").unwrap();
        tree.finish()
    };
    let (root, _) = write().unwrap();
    let (index, _) = remote.catalog(A).unwrap();
    let loc = index.rows[&hash(&root).unwrap()];
    let key = format!("packs/demo/{}", hex(&loc.pack));
    let (mut body, _) = remote.0.read(&key, MAX_FILE, None).unwrap().unwrap();
    body[0] ^= 1;
    remote.0.put(&key, body, PutMode::Overwrite).unwrap();
    let mut cold_tree = Tree::open(cold(&remote, A), &root).unwrap();
    assert_eq!(cold_tree.read_file("x").unwrap_err(), "EIO");
    assert_eq!(write().unwrap_err(), "EIO");
    let mut bytes = index.encode(A);
    assert!(Catalog::decode(B, &bytes).is_err());
    bytes[10] ^= 1;
    remote
        .0
        .put(&format!("indexes/{A}"), bytes, PutMode::Overwrite)
        .unwrap();
    assert!(Tree::open(cold(&remote, A), &root).is_err());
    assert!(write().is_err());
}

#[test]
fn upload_is_scoped_and_resumable_with_conflict_detection() {
    let remote = backend();
    let data = vec![9; CHUNK + 2];
    let spec = Upload {
        path: "x".into(),
        size: data.len(),
        sha256: format!("{:x}", Sha256::digest(&data)),
        digest: "a".repeat(64),
        generation: 0,
    };
    let open = || cold(&remote, A);
    open().begin("up", &spec).unwrap();
    open().part("up", CHUNK, &data[CHUNK..]).unwrap();
    assert_eq!(cold(&remote, B).parts("up").unwrap_err(), "ENOENT");
    assert_eq!(open().parts("up").unwrap(), [CHUNK as i64]);
    assert!(open().assemble("up").is_err());
    assert_eq!(open().part("up", CHUNK, b"xx"), Err("ECONFLICT"));
    open().part("up", 0, &data[..CHUNK]).unwrap();
    open().part("up", 0, &data[..CHUNK]).unwrap();
    assert_eq!(open().assemble("up").unwrap(), (spec, data));
    open().discard("up").unwrap();
    assert!(open().parts("up").is_err());
}

#[test]
fn failed_stage_never_installs_a_partial_index() {
    let remote = backend();
    let store = cold(&remote, A);
    let result: Result<()> = store.stage(|| {
        store.put(Kind::File, &vec![1; MAX_FILE], &mut Stats::default())?;
        store.put(Kind::File, b"second pack", &mut Stats::default())?;
        Err("abort")
    });
    assert_eq!(result, Err("abort"));
    assert!(remote.catalog(A).unwrap().0.rows.is_empty());
    let mut tree = Tree::empty(store);
    tree.write_file("x", b"ok").unwrap();
    tree.finish().unwrap();
    assert_eq!(remote.catalog(A).unwrap().0.rows.len(), 2);
}

#[test]
fn migration_preserves_exact_roots_fork_links_and_layers_and_can_resume() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("data");
    let remote = backend();
    let src = tmp.path().join("files");
    let empty = tmp.path().join("empty");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&empty).unwrap();
    std::fs::write(src.join("cold"), vec![9; CHUNK + 2]).unwrap();
    let (layer, _) = Store::open_layers(&path, "demo")
        .unwrap()
        .import(&src)
        .unwrap();
    let store = Store::open(&path, A).unwrap();
    let (root, _) = store
        .import_with_layers(&empty, &[("deps", &layer)])
        .unwrap();
    store.fork_into(&root, B).unwrap();
    let (other, _) = Store::open(&path, "agent/other/a")
        .unwrap()
        .import(&src)
        .unwrap();
    let stats = remote.migrate(&path, "demo").unwrap();
    assert!(stats.new_objects > 0);
    assert_eq!(remote.migrate(&path, "demo").unwrap().new_objects, 0);
    for scope in [A, B] {
        let mut tree = Tree::open(cold(&remote, scope), &root).unwrap();
        assert_eq!(tree.read_file("deps/cold").unwrap(), vec![9; CHUNK + 2]);
    }
    assert!(Tree::open(cold(&remote, "agent/other/a"), &other).is_err());
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute(
        "UPDATE workspace_artifacts SET body=x'00' WHERE scope=?1",
        [A],
    )
    .unwrap();
    assert_eq!(
        remote.migrate(&path, "demo").unwrap_err(),
        "corrupt workspace artifact"
    );
}

#[test]
fn migration_handles_legacy_whole_blobs_without_upgrading_the_source() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("legacy");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE workspace_artifacts(scope TEXT,digest TEXT,body BLOB)")
        .unwrap();
    let bytes = vec![42; CHUNK + 100];
    let file = store::digest(Kind::File, &bytes);
    let dir = serde_json::to_vec(
        &serde_json::json!({"legacy":{"kind":"file","id":file,"mode":420,"size":bytes.len()}}),
    )
    .unwrap();
    let root = store::digest(Kind::Dir, &dir);
    for (id, data) in [(&file, &bytes), (&root, &dir)] {
        db.execute(
            "INSERT INTO workspace_artifacts VALUES (?1,?2,?3)",
            rusqlite::params![A, id, data],
        )
        .unwrap();
    }
    let remote = backend();
    remote.migrate(&path, "demo").unwrap();
    let mut tree = Tree::open(cold(&remote, A), &root).unwrap();
    assert_eq!(tree.read_file("legacy").unwrap(), bytes);
    let tables: i64 = db
        .query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get(0))
        .unwrap();
    assert_eq!(tables, 1);
}
