use std::{
    env, fs,
    io::{self, Read},
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

use regional_objects::{authority::Authority, ObjectDb};
use tempfile::tempdir;

const WORKER_DIR: &str = "REGIONAL_OBJECTS_PROCESS_RECOVERY_DIR";
const PUBLISH: &str = "REGIONAL_OBJECTS_PROCESS_RECOVERY_PUBLISH";
const KEY: &str = "object";
const EVENT: &str = "schedule-1";
const DUE: i64 = 100;
const TIMEOUT: Duration = Duration::from_secs(10);

#[test]
fn process_recovery_worker() {
    let Some(directory) = env::var_os(WORKER_DIR) else {
        return;
    };
    let directory = Path::new(&directory);
    let mut authority = Authority::open(&directory.join("authority.sqlite")).unwrap();
    let epoch = authority.acquire(KEY).unwrap();
    let private_path = directory.join("private.sqlite");
    let mut worker = ObjectDb::open(&private_path).unwrap();
    let previous = worker.revision().unwrap();
    assert_eq!(worker.schedule(EVENT, DUE).unwrap(), 1);

    if env::var_os(PUBLISH).is_some() {
        let snapshot = fs::read(private_path).unwrap();
        assert!(authority
            .publish(KEY, epoch, previous, &snapshot, Some(DUE))
            .unwrap());
    }

    // Publish the checkpoint atomically, then block with both DB handles open.
    // The marker carries the epoch for the stale-owner attempt, but no receipt.
    fs::write(directory.join("checkpoint.tmp"), epoch.to_string()).unwrap();
    fs::rename(
        directory.join("checkpoint.tmp"),
        directory.join("checkpoint"),
    )
    .unwrap();
    panic!(
        "worker unexpectedly unblocked: {:?}",
        io::stdin().read(&mut [0])
    );
}

struct WorkerProcess(Child);

impl Drop for WorkerProcess {
    fn drop(&mut self) {
        // Also clean up a parked worker if a parent assertion panics.
        if self.0.kill().is_ok() {
            let _ = wait_for_exit(&mut self.0);
        }
    }
}

fn wait_for_exit(worker: &mut Child) -> io::Result<ExitStatus> {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(status) = worker.try_wait()? {
            return Ok(status);
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "worker did not exit",
            ));
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn kill_at_checkpoint(directory: &Path, publish: bool) -> i64 {
    let mut command = Command::new(env::current_exe().unwrap());
    command
        .args(["--exact", "process_recovery_worker", "--nocapture"])
        .env(WORKER_DIR, directory)
        .env_remove(PUBLISH)
        .stdin(Stdio::piped());
    if publish {
        command.env(PUBLISH, "1");
    }
    let mut worker = WorkerProcess(command.spawn().unwrap());
    let deadline = Instant::now() + TIMEOUT;
    let epoch = loop {
        assert!(
            worker.0.try_wait().unwrap().is_none(),
            "worker exited before it could be killed"
        );
        match fs::read_to_string(directory.join("checkpoint")) {
            Ok(epoch) => break epoch.parse().unwrap(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => panic!("reading worker checkpoint: {error}"),
        }
        assert!(Instant::now() < deadline, "worker checkpoint timed out");
        thread::sleep(Duration::from_millis(10));
    };

    assert!(worker.0.try_wait().unwrap().is_none());
    worker.0.kill().unwrap();
    let status = wait_for_exit(&mut worker.0).unwrap();
    assert!(!status.success());
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert!(
            status.signal().is_some(),
            "worker exited normally: {status}"
        );
    }
    epoch
}

#[test]
fn process_death_before_publication_leaves_private_commit_invisible() {
    let directory = tempdir().unwrap();
    kill_at_checkpoint(directory.path(), false);

    let worker = ObjectDb::open(&directory.path().join("private.sqlite")).unwrap();
    assert_eq!(worker.revision().unwrap(), 1);
    assert_eq!(worker.due().unwrap(), Some(DUE));

    let authority = Authority::open(&directory.path().join("authority.sqlite")).unwrap();
    assert_eq!(authority.load(KEY).unwrap(), None);
    assert!(authority.due_keys(DUE).unwrap().is_empty());
}

#[test]
fn process_death_after_publication_recovers_alarm_and_receipt() {
    let directory = tempdir().unwrap();
    let stale_epoch = kill_at_checkpoint(directory.path(), true);
    let authority_path = directory.path().join("authority.sqlite");
    let mut authority = Authority::open(&authority_path).unwrap();
    assert!(authority.due_keys(DUE - 1).unwrap().is_empty());
    assert_eq!(authority.due_keys(DUE).unwrap(), [KEY]);

    let epoch = authority.acquire(KEY).unwrap();
    assert!(epoch > stale_epoch);
    let (revision, snapshot, due) = authority.load(KEY).unwrap().unwrap();
    assert_eq!(revision, 1);
    assert_eq!(due, Some(DUE));

    let recovered_path = directory.path().join("recovered.sqlite");
    fs::write(&recovered_path, snapshot).unwrap();
    let mut recovered = ObjectDb::open(&recovered_path).unwrap();
    assert_eq!(recovered.revision().unwrap(), revision);
    assert_eq!(recovered.due().unwrap(), Some(DUE));
    assert!(recovered.fire(DUE).unwrap());
    let fired_revision = recovered.revision().unwrap();
    assert_eq!(fired_revision, revision + 1);
    assert!(!recovered.fire(DUE).unwrap());
    assert_eq!(recovered.schedule(EVENT, DUE).unwrap(), revision);
    assert_eq!(recovered.revision().unwrap(), fired_revision);
    assert_eq!(recovered.due().unwrap(), None);
    let fired_snapshot = fs::read(&recovered_path).unwrap();
    assert!(authority
        .publish(KEY, epoch, revision, &fired_snapshot, None)
        .unwrap());

    // Use the current revision and a valid successor snapshot to isolate the epoch fence.
    assert_eq!(
        recovered.schedule("stale-schedule", DUE).unwrap(),
        fired_revision + 1
    );
    let stale_snapshot = fs::read(recovered_path).unwrap();
    assert!(!authority
        .publish(KEY, stale_epoch, fired_revision, &stale_snapshot, Some(DUE))
        .unwrap());

    drop(authority);
    let authority = Authority::open(&authority_path).unwrap();
    assert_eq!(
        authority.load(KEY).unwrap(),
        Some((fired_revision, fired_snapshot, None))
    );
    assert!(authority.due_keys(DUE).unwrap().is_empty());
}
