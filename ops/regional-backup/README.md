# Offline regional v2 recovery drill

Run the private drill from this directory with Python 3.8+.

```sh
python3 -m unittest -v test_regional_backup
```

For S3 operations install a current boto3 with conditional PutObject support. Use a versioning-enabled bucket with strongly consistent listings and reads. Supply credentials through the normal SDK chain. Source access needs bucket versioning status, list versions, get object and get object version. Recovery needs bucket versioning status, list versions and put object, plus applicable KMS permissions.

1. Fence the **entire source prefix** across every host. Stop and drain writers, dispatchers, migrations and in-flight requests. Exclude replication, expiration, lifecycle and administrative mutations throughout the copy. Keep external effects paused for a cutover. The flag records operator confirmation in the invocation. Listing twice detects observed changes to current shard/marker versions, but cannot establish an atomic multi-object snapshot or detect every transient change.
2. Back up to a new directory on private storage. The tool copies the marker and sparse shard heads by version and verifies each distinct referenced snapshot against its SHA-256 name. Objects are streamed in 64 KiB blocks. Memory also holds one decoded shard and an index of referenced digests. Add `--inventory` to print current, well-formed snapshot keys absent from these heads while fenced. Historical revisions or other consumers may still depend on them.

   ```sh
   python3 regional_backup.py backup SOURCE_BUCKET SOURCE_PREFIX /backups/regional-001 --fenced
   ```

3. A successful command publishes `manifest.json` last. After a failed backup use a fresh directory. Keep the complete directory immutable on a separate failure domain. Preserve credentials and externally referenced artifacts separately. Checksums detect corruption. Protect the manifest and archive against unauthorized changes.
4. Allocate a **fresh destination prefix with no version history**. Use infrastructure access controls to keep all runtime readers, writers, workers and other mutation sources out before restore begins and until verification finishes. The store can read heads or initialize its own marker, so marker ordering alone cannot isolate it. Reserve unused prefixes administratively since permanently erased history cannot be detected. Keep the archive private and immutable throughout restore.

   ```sh
   python3 regional_backup.py restore DEST_BUCKET UNUSED_PREFIX /backups/regional-001 --fenced
   ```

5. Restore preflights all referenced files, rejects visible destination history (including delete markers), then conditionally creates snapshots, shard heads and the format marker in that order. A failure or ambiguous final upload leaves the destination quarantined. Retry with another unused prefix. The tool never resumes into partial data or deletes objects.
6. With the destination still fenced, repeat the backup command against it into a fresh verification directory and run `diff -qr /backups/regional-001 /backups/regional-verified`. Require successful exits. Reconcile pending intents against provider records for the interval since capture. Fence the old installation before switching clients, then enable dispatch only after reconciliation. For a drill, keep the destination isolated throughout.

The archive contains current regional authority state, including epochs, revisions and due hints. Bucket policies, metadata, historical versions and unreferenced snapshots require separate retention. The fixture drill exercises application logic locally. Validate SDK permissions and storage semantics in your designated recovery environment before relying on a deployment.
