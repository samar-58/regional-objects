use std::fs;

use regional_objects::{authority::Authority, ObjectDb};
use tempfile::tempdir;

#[test]
fn unpublished_schedule_is_invisible_after_restart() {
    let directory = tempdir().unwrap();
    let authority_path = directory.path().join("authority.sqlite");
    let mut authority = Authority::open(&authority_path).unwrap();
    authority.acquire("object").unwrap();

    let mut worker_a = ObjectDb::open(&directory.path().join("worker-a.sqlite")).unwrap();
    worker_a.schedule("schedule-1", 100).unwrap();
    assert_eq!(worker_a.due().unwrap(), Some(100));

    // A exits after the private commit, before publishing a snapshot or alarm hint.
    drop(worker_a);
    drop(authority);

    let authority = Authority::open(&authority_path).unwrap();
    assert!(authority.load("object").unwrap().is_none());
    assert!(authority.due_keys(100).unwrap().is_empty());
}

#[test]
fn replacement_worker_recovers_alarm_and_original_receipt() {
    const KEY: &str = "object";
    const EVENT_ID: &str = "schedule-1";
    const DUE: i64 = 100;

    let directory = tempdir().unwrap();
    let authority_path = directory.path().join("authority.sqlite");
    let worker_a_path = directory.path().join("worker-a.sqlite");
    let worker_b_path = directory.path().join("worker-b.sqlite");

    let mut authority = Authority::open(&authority_path).unwrap();
    let epoch_a = authority.acquire(KEY).unwrap();
    let mut worker_a = ObjectDb::open(&worker_a_path).unwrap();
    let initial_revision = worker_a.revision().unwrap();
    let receipt = worker_a.schedule(EVENT_ID, DUE).unwrap();
    assert_eq!(receipt, initial_revision + 1);
    drop(worker_a);
    let scheduled_snapshot = fs::read(&worker_a_path).unwrap();

    assert!(authority
        .publish(
            KEY,
            epoch_a,
            initial_revision,
            &scheduled_snapshot,
            Some(DUE)
        )
        .unwrap());

    // The receipt and alarm notification are lost after publication.
    drop(authority);
    let mut authority = Authority::open(&authority_path).unwrap();
    assert!(authority.due_keys(DUE - 1).unwrap().is_empty());
    let due_keys = authority.due_keys(DUE).unwrap();
    assert_eq!(due_keys, vec![KEY.to_owned()]);
    let recovered_key = &due_keys[0];

    let epoch_b = authority.acquire(recovered_key).unwrap();
    assert!(epoch_b > epoch_a);
    let (scheduled_revision, snapshot, due) = authority.load(recovered_key).unwrap().unwrap();
    assert_eq!(scheduled_revision, receipt);
    assert_eq!(due, Some(DUE));

    fs::write(&worker_b_path, snapshot).unwrap();
    let mut worker_b = ObjectDb::open(&worker_b_path).unwrap();
    assert_eq!(worker_b.revision().unwrap(), scheduled_revision);
    assert_eq!(worker_b.due().unwrap(), Some(DUE));
    assert!(worker_b.fire(DUE).unwrap());
    assert_eq!(worker_b.revision().unwrap(), scheduled_revision + 1);
    assert_eq!(worker_b.due().unwrap(), None);
    drop(worker_b);
    let fired_snapshot = fs::read(&worker_b_path).unwrap();

    assert!(authority
        .publish(
            recovered_key,
            epoch_b,
            scheduled_revision,
            &fired_snapshot,
            None
        )
        .unwrap());
    assert!(!authority
        .publish(
            recovered_key,
            epoch_b,
            scheduled_revision,
            &fired_snapshot,
            None
        )
        .unwrap());

    let fired_revision = scheduled_revision + 1;
    // Supply the current head revision to isolate rejection by the stale epoch.
    assert!(!authority
        .publish(KEY, epoch_a, fired_revision, &scheduled_snapshot, Some(DUE))
        .unwrap());
    drop(authority);

    let authority = Authority::open(&authority_path).unwrap();
    let committed_head = authority.load(KEY).unwrap().unwrap();
    assert_eq!(committed_head, (fired_revision, fired_snapshot, None));
    assert!(authority.due_keys(DUE).unwrap().is_empty());

    fs::write(&worker_b_path, committed_head.1).unwrap();
    let mut worker_b = ObjectDb::open(&worker_b_path).unwrap();
    assert!(!worker_b.fire(DUE).unwrap());
    assert_eq!(worker_b.schedule(EVENT_ID, DUE).unwrap(), receipt);
    assert!(worker_b.schedule(EVENT_ID, DUE + 1).is_err());
    assert_eq!(worker_b.revision().unwrap(), fired_revision);
    assert_eq!(worker_b.due().unwrap(), None);
}
