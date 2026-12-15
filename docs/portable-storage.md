# Portable workspaces and replaceable workers

A worker can disappear without taking a project's files with it. The owner decides which workspace revision is current. The artifact store supplies the bytes for that revision. Each worker needs access to both, plus the approved execution image for its pool. An HTTP link to an owner does not carry workspace data.

## Back up a local SQLite installation

[The archive command](../ops/portable/backup.py) captures a local SQLite owner and its matching SQLite workspace store together. Use Python 3.11+ with SQLite deserialization support. Use an operator-managed, private encrypted filesystem on a separate failure domain. The repository must already exist, have mode `0700`, and support POSIX hard links, atomic create and directory fsync. A separate device ID protects against some accidental local writes. Independently confirm that the intended mount is present and survives loss of the host. For temporary local drills only, `--allow-same-device` permits a repository on the source device.

1. Drain new work, finish or cancel active runs, and stop all owners, workers, imports and external dispatchers. Keep them stopped during capture. The required `--fenced` flag confirms an existing operational fence. It cannot establish one. Both source databases are locked against writers during the copy. Active agent runs, unknown formats, missing references and damaged reachable data fail the capture.
2. Run the command from the checkout in the maintenance job after shutdown succeeds. Set `TMPDIR` to a private, encrypted local scratch area with room for two full database pairs plus journals. Each capture reads the whole pair and rehearses a full restore. Only previously unseen blocks are written to the archive.
3. On exit zero, record the returned `pin`, time, installation and release in an independently protected backup catalog. A scheduler should alert on failure or a missed recovery point. Never derive the trusted pin from the backup volume during recovery. Resume dispatch only after checking the state of the original installation.

```sh
python3 -B ops/portable/backup.py capture \
  /srv/objects/authority.sqlite /srv/objects/artifacts.sqlite \
  /mnt/protected/region-one --fenced
```

The command uses [paired capture](../ops/workspace_snapshot.py) with compaction disabled to preserve page positions. It includes committed WAL pages, retained trees, layers, unreferenced rows, free pages and expired uploads. Treat the entire archive and all temporary copies as sensitive. Data deleted by a user may remain recoverable. For a compacted backup use the [offline compactor](../ops/README.md#back-up-a-workspace-pair) separately.

Each set has a complete ordered list of SHA-256-addressed 1 MiB blocks and embeds the original pair manifest. The last block of each database can be shorter. Capture reads the blocks back, reconstructs both databases in a fresh directory, and runs the [standard restore](../ops/workspace_restore.py) before creating `<pin>.json`. The independent pin authenticates that exact index. The index is capped at 8 MiB. JSON output reports pair bytes, new and reused block bytes, and the full database hashes. A repeated identical capture returns the same pin. Transfer the complete repository, preserving permissions. No prior index is needed to restore a set.

Publication is create-only. The tool never replaces an existing index or block and never prunes the repository. Read-only file modes do not prevent the storage administrator from replacing files. Enforce retention, versioning and deletion controls on the storage system. A failed capture can leave unreferenced blocks. Never expire blocks by age, since several backups can share them. If a shared block is damaged, recover it from a separately retained copy or create a new repository from a healthy source.

## Verify and restore

Run `verify` from a recovery host on a schedule, independently of capture. It reconstructs and verifies a pair under a fresh temporary directory without opening the archive itself as SQLite. Run `restore` with an unused destination below a private existing directory. It publishes the two verified databases together. Failures before publication leave the requested destination absent.

```sh
python3 -B ops/portable/backup.py verify /mnt/protected/region-one --pin "$PIN"
python3 -B ops/portable/backup.py restore /mnt/protected/region-one \
  /srv/recovery/candidate --pin "$PIN"
```

Keep original writers fenced. Start an isolated owner against the recovered authority and artifacts. Compare expected roots, checkpoint files and operation receipts before routing traffic. Reconcile any external actions after the backup time before enabling dispatch. Preserve the originals until recovery is confirmed. Service secrets, guest binaries, external application databases and remote stores require separate recovery procedures.

## Separate compute from the storage host

Use the existing [shared workspace backend](workspace-s3.md) when workers run on other machines. This avoids mounting a live SQLite file across hosts. The owner may retain a local SQLite authority as long as that host remains available. To make the owner replaceable as well, qualify a [shared authority or replicated log](../crates/server/README.md) with its own recovery plan.

1. Build both binaries with workspace storage support. Keep the owner, worker and guest versions compatible.

   ```sh
   cargo build --locked --release -p regional-server -p regional-worker --features s3
   ```

2. Configure the same private storage location on each participating host. Unset `REGIONAL_WORKSPACE_DB` and omit `workspace_db` from guest configs. Supply host credentials through the deployment secret manager. Verify consistent reads, range GETs and conditional writes before migration. For existing data follow the [fenced artifact migration](workspace-s3.md#existing-sqlite-installations) after taking a local backup.

   ```sh
   export REGIONAL_WORKSPACE_BACKEND=s3
   export REGIONAL_WORKSPACE_S3_BUCKET=private-workspace-bucket
   export REGIONAL_WORKSPACE_S3_PREFIX=region-one/artifacts
   ```

3. Set a distinct `REGIONAL_WORKER_TOKEN` on the owner and its trusted workers. On the owner, keep tenant credentials and authority settings separate. Bind the internal API behind a private authenticated TLS endpoint. Give every worker on the shared queue the same [route policy](../crates/worker/README.md#shared-queue-routing) and select its pool. A worker configured for an existing shell pool could run as follows.

   ```sh
   REGIONAL_RUNTIME_URL=https://owner.internal.example \
   REGIONAL_WORKER_ROUTES=/etc/regional/routes.json REGIONAL_WORKER_POOL=shell \
   REGIONAL_GUEST_CONFIG=/etc/regional/shell.json REGIONAL_WORKERS=1 \
   REGIONAL_MODEL=external regional-worker
   ```

4. Canaries should run a known command, read a pinned artifact from a fresh worker, restart that worker with empty caches and check the original receipt. A worker token grants broad internal access. Route selection controls placement. Keep workers trusted, protect host storage credentials and use independent deployment prefixes for separate trust domains.

Shared storage adds range-read latency, conditional index writes and storage charges. It requires independent protection of the workspace prefix together with matching authority state. The SQLite archive above covers local pairs only. The [regional authority backup](../ops/regional-backup/README.md) omits the separate workspace prefix. Never roll back one side of a remote pair in isolation.

## Reproduce the local evidence

```sh
python3 -B -m unittest discover -s ops/portable
python3 -B ops/test_workspace_snapshot.py
python3 -B ops/portable/drill.py
```

The [drill](../ops/portable/drill.py) uses existing release binaries under `target/release` and the [embedded guest](../guests/embedded/README.md). It creates synthetic data in a private temporary directory, edits one byte of a shared 8 MiB file in a guest, transfers the archive, removes the original fixture, and starts fresh loopback owners and workers from both pins. It compares heads, checkpoint bytes, a saved receipt and cold guest reads. This exercises process replacement on one host. Validate actual off-host durability, throughput and recovery time in your deployment. For the S3 path use the separate [shared storage drill](workspace-s3.md#local-recovery-drill).
