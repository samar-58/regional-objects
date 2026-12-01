# Recovering a local authority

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
