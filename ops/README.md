# Recovering a local authority

## Tree workspaces

An agent with a tree needs both its owner and its artifact database. For local SQLite installations use Python 3.11+ with SQLite deserialization support. Drain all agents and stop dispatchers, workers and servers. Write a new private backup directory and allow space for both the copy and a temporary SQLite vacuum.

```sh
python3 ops/workspace_snapshot.py /data/regional/authority.sqlite /data/regional/artifacts.sqlite /backups/pair-001
python3 ops/test_workspace_snapshot.py
```

The tool captures both databases under writer locks and compacts only the copy. It checks published snapshot identities and walks current roots, prior roots, imported baselines, named checkpoints, their original baselines and physical fork links. It verifies reachable hashes, preserves tenant layers and version 9 history, drops expired uploads, recalculates quota usage and checks the copied graph again. Active runs, unsupported versions and missing or damaged reachable artifacts stop publication. Only retained roots are covered. Historical receipts and externally saved digests do not pin files.

Keep the new directory and its SHA-256 manifest together on separate private storage. Check the hashes before restoring both databases together into a fresh location. Keep old writers stopped, reconcile pending effects and restore the matching Agent Cloud project metadata separately. Preserve the original pair until verification succeeds. This tool targets the SQLite authority. S3 and replicated-log deployments need separate, coordinated backups of their authority and artifacts.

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
