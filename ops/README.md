# Recovering a local authority

## Tree workspaces

An agent with a tree needs both its owner and its artifact database. For local SQLite installations use Python 3.11+ with SQLite deserialization support. For a read-only observation of a matching local pair, run

```sh
python3 -B ops/workspace_inventory.py /data/regional/authority.sqlite /data/regional/artifacts.sqlite
```

The command checks the artifact database and hashes reachable data. It can be expensive. Long read transactions can delay writers or WAL cleanup. Retry if the authority changed during capture. Counts cover physical artifact bodies and fork links. Upload sessions and part bytes are separate. Body bytes exclude SQLite overhead. **Never delete from the reported counts.** Even with zero active agents, a [partially staged import](../qualification/unkernel/workspace-gc.md) can need every unreferenced artifact. The tool always reports `liveDeletionAllowed: false`.

### Back up a workspace pair

Drain all agents and stop dispatchers, workers and servers. Write a new private backup directory and allow space for both the copy and a temporary SQLite vacuum.

```sh
python3 ops/workspace_snapshot.py /data/regional/authority.sqlite /data/regional/artifacts.sqlite /backups/pair-001
shasum -a 256 /backups/pair-001/manifest.json
```

The tool captures both databases under writer locks and compacts only the copy. It checks published snapshot identities and walks current roots, prior roots, imported baselines, named checkpoints, their original baselines and physical fork links. It verifies reachable hashes, preserves tenant layers and version 9 history, drops expired uploads, recalculates quota usage and checks the copied graph again. Active runs, unsupported versions and missing or damaged reachable artifacts stop publication. Only retained roots are covered. Historical receipts and externally saved digests do not pin files.

The manifest reports `authorityBytes` plus artifact database file sizes before and after compaction in `capturedArtifactBytes` and `compactedArtifactBytes`. Both measurements use closed copies including committed WAL pages. Reserve additional space for journals and future writes. The original volume's usage falls only after switching to the compacted pair and retiring the old copy. See [Railway volume pressure](railway/README.md#volume-pressure-and-offline-recovery) for the single-volume procedure.

Keep the whole directory on separate private storage. Record the 64-character manifest digest **before transfer** in a trusted location separate from the backup. On the recovery host, set `MANIFEST_SHA256` from that record. Computing it from the received copy would allow a replaced manifest and databases to pass together.

### Restore a workspace pair

Use an existing private parent directory with space for both files. The destination must be unused. Keep old writers and external dispatchers stopped.

```sh
python3 ops/workspace_restore.py /backups/pair-001 /restore/pair-001 \
  --manifest-sha256 "$MANIFEST_SHA256"
```

The [restore command](workspace_restore.py) checks the manifest digest, rejects SQLite sidecars and verifies the SHA-256 of each private copy. It checks SQLite integrity, foreign keys, the tree agent count and reachable artifact hashes before publishing the directory in one rename. It leaves the backup untouched. Omitting the optional digest checks the files against the supplied manifest alone. Use only trusted backups.

Start an isolated owner with `REGIONAL_DB=/restore/pair-001/authority.sqlite` and `REGIONAL_WORKSPACE_DB=/restore/pair-001/artifacts.sqlite`. Point the worker's `workspace_db` at that same artifact file. Verify expected heads, files and receipts with fresh caches. Preserve the original pair until verification succeeds. Restore matching Agent Cloud project metadata separately and reconcile pending effects before enabling dispatch. S3 and replicated-log deployments need separate, coordinated backups of their authority and artifacts.

Run [focused tests](test_workspace_snapshot.py) with `python3 -B ops/test_workspace_snapshot.py`. The [recovery drill](../qualification/unkernel/workspace-recovery.md) exercises a transfer to a fresh Linux VM.

## Authority alone

A local authority stores the committed object snapshots and scheduler hints in a SQLite database. A live database may also have committed pages in its WAL. Use the online backup command below to take a consistent copy, and store the resulting file on a separate failure domain.

```sh
python3 ops/local_snapshot.py /path/to/authority.db /backups/authority-001.db
```

Restore into a fresh, private directory. Stop old writers and external dispatchers before serving the restored installation. An old backup may contain pending intent for a provider call that already ran after the backup was taken. Reconcile that interval with provider records before enabling dispatch.

```sh
python3 ops/local_snapshot.py /backups/authority-001.db /restore/authority.db
```

Both commands require an unused destination. The copy includes committed local heads, object snapshots and alarm hints. Provision host credentials separately and preserve any external artifacts referenced by the restored revision. This command covers the local SQLite authority. Regional bucket deployments require independent snapshot retention and recovery of shard heads.

See the [offline regional restore drill](regional-backup/README.md) for S3-compatible deployments and the [tenant data guide](tenant-data/README.md) for exporting one tenant or rebuilding a backup after offboarding.
