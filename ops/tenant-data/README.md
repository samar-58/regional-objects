# Offline beta tenant data drill

Use Python 3.11+ with SQLite 3.37+ and SQLite serialize/deserialize support. Run the drill against synthetic fixtures on private storage. The tool reads local files and publishes one new mode-0600 file on a filesystem supporting hard links and directory fsync. It makes no network requests and starts no external programs or runtime workers.

Use a standalone SQLite backup from [local_snapshot.py](../local_snapshot.py), or a complete, immutable directory in the [regional v2 backup format](../regional-backup/README.md). SQLite inputs must have no journal, WAL, or SHM files. Keep the source immutable throughout the drill. For regional inputs use a destination outside the source directory. The tool rejects unknown authority schemas and malformed or misbound object keys anywhere in the backup. This drill covers beta `agent/<tenant>/<name>` and `approval/<tenant>/<name>` objects with format-1 runtime SQLite snapshots. It matches tenant segments exactly and case-sensitively.

## Export

Obtain approval from an authorized tenant representative for this tenant, export purpose, data scope, and recipient. Record it in the operator's access-controlled records, verify that the backup falls within the approved scope, then repeat the exact operation and tenant in `--consent`. This flag records an operator assertion. Keep the export restricted to the approved recipient and retention period.

```sh
python3 ops/tenant-data/tenant_data.py export sqlite acme /backups/beta.db /private/acme.zip --consent export acme
python3 ops/tenant-data/tenant_data.py export regional acme /backups/beta-v2 /private/acme-regional.zip --consent export acme
```

The ZIP contains a manifest with each selected committed key, revision, member path, and SHA-256. The object-local SQLite files contain state and retained receipts in `rt_receipts`. They are exact snapshot bytes and can include sensitive handler state. The boundary is the owning object key and the embedded snapshot key and revision. Review the scope before delivery if handlers store shared data or cross-tenant references. Authority ownership rows, unpublished objects, credentials from deployment config, historical snapshots, and externally stored artifacts are outside this export format.

## Offboard

Obtain authorization for removing this tenant from the replacement authority. For a local rehearsal, verify these conditions against the isolated fixtures. For any actual cutover, record and satisfy them in the deployment environment before attesting. If any check fails, keep admission and dispatch fenced.

1. Remove the tenant's API credentials and grants from every deployment and revoke their access to background workers, provider accounts, and artifacts as applicable. Verify old credentials fail and retained tenants retain their intended access.
2. Stop admitting work to the previous authority. Quiesce and fence every previous reader, writer, worker and dispatcher across all hosts. Drain or account for in-flight work. Revoke the old deployment's access to the replacement and prevent stale workers and caches from reconnecting. Ensure the immutable backup captures the intended cutover state, including final retained-tenant writes.
3. Reconcile uncertain or pending work against provider records through the cutover boundary. Resolve outstanding operations, including any detached work or pending cleanup for the removed tenant, before switching. Authority epochs fence publication, and provider operations require their own controls.
4. Supply tenant-scoped consent and `--cutover-ready TENANT` to attest to the checks above. The tool enforces the presence and exact tenant match of the attestation. It has no access to deployment credentials, workers, or provider records to verify those external facts.

```sh
python3 ops/tenant-data/tenant_data.py offboard sqlite acme /backups/beta.db /private/replacement.db --consent offboard acme --cutover-ready acme
python3 ops/tenant-data/tenant_data.py offboard regional acme /backups/beta-v2 /private/replacement.zip --consent offboard acme --cutover-ready acme
```

SQLite is rebuilt from retained rows, with the retained snapshot bytes, epochs, revisions and due hints preserved. The regional ZIP contains a native regional v2 archive with rebuilt shard heads and only their referenced snapshots. To verify recovery, unpack your generated ZIP into a fresh private directory and use the archive verifier with a local in-memory store as shown in the tests. The drill makes no switch. Before any real switch, verify the replacement from an isolated restore with fresh caches, verify the removed tenant's credentials and objects are absent at their respective boundaries, and keep the old deployment fenced. Use the deployment's separate cutover process.

Old backups, regional object versions, caches, logs, exports, and provider-side data can still contain tenant material. Handle them through operator-managed retention, expiry, legal hold and access policies. Record who owns each copy and its disposition. Filtered output only changes the material available from the replacement authority. Use a tenant-aware recovery procedure to avoid reintroducing offboarded data from a historical backup.

The drill checks SQLite integrity and exact retained rows, verifies regional archive digests and snapshot ownership, and reopens each ZIP to verify its complete member list and bytes before publication. Checksums detect corruption. Protect the inputs with separate access controls and provenance checks. Publication uses a hard link to a new name. Any preexisting destination, including a dangling symlink, is preserved. If directory fsync fails after publication, inspect the destination before retrying with a fresh name.

## Run the fixture tests

```sh
python3 -B -m unittest discover -s ops/tenant-data -v
```
