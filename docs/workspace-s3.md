# Shared workspace storage on S3

With this backend a fresh worker needs the agent key, a compatible embedded guest, access to the object owner and the same S3 workspace configuration. It can mount the published tree with an empty cache. The owner can resume an unfinished upload after replacement. This works independently of the authority that stores agent state. To replace the owner without moving its SQLite database, use the existing shared S3 authority or replicated log as well.

## Configuration

Build the worker and server with S3 support. The personal Railway launcher still uses local SQLite for both databases.

```sh
cargo build --release --locked -p regional-server -p regional-worker --features s3
export REGIONAL_WORKSPACE_BACKEND=s3
export REGIONAL_WORKSPACE_S3_BUCKET=example-private-bucket
export REGIONAL_WORKSPACE_S3_PREFIX=region-one/artifacts
```

Apply these three settings on every serving owner, worker and import process. Leave `REGIONAL_WORKSPACE_DB` unset and omit `workspace_db` in the embedded worker configuration. For example, the worker's `REGIONAL_GUEST_CONFIG` can point to a private JSON file containing

```json
{"embedded_v8":"/opt/regional/bin/regional-embedded-guest","tenants":["demo"]}
```

Use an independent, nonempty prefix per deployment. Components accept ASCII letters, digits, periods, underscores and hyphens. Avoid dot and parent components. The AWS client configuration is shared with the authority client, including region, credentials and any custom endpoint. Use HTTPS outside local drills. Use scoped credentials on the host. The guest receives neither the host environment nor object storage identifiers. The application needs only its bearer credential for the [workspace API](workspace-api.md).

Require consistent reads, byte-range GETs and conditional PUT with create-only and ETag match. Startup probes the conditional semantics and fails on unsupported providers. Grant GetObject and PutObject under `<prefix>/workspace-v1/` and DeleteObject only under `cas-probes-v1/` there. Allow the provider to report absent objects as 404, which on AWS can require prefix-scoped ListBucket. Keep the bucket private and protect it from out-of-band writes and deletion. S3-compatible services require their own qualification.

## Storage and failure handling

- `packs/<tenant>/<sha256>` holds immutable groups of up to 8 MiB. A file, chunk or manifest has a domain-separated digest independent of its physical location. Small reads use one range per requested artifact and verify its digest. Unchanged directories keep their existing IDs. The process cache holds up to 16 MiB or 4,096 verified entries.
- `indexes/agent/<tenant>/<name>` and `indexes/layer/<tenant>` map authorized hashes to a pack, offset and length. Every index carries a scope-bound checksum. Writers create packs first, then merge new entries by conditional write. On a conflict they reload and retry up to eight times. The owner checks the run or expected generation before publishing a root. A process crash before publication leaves the previous root visible. Staging and indexing alone grant no public root access.
- A fork walks the selected root's manifests and adds only reachable locations to the destination index. Its later writes are private. An index has at most 250,000 entries and 2 GiB of logical contents, including history and linked data. Each cold session loads the complete index for a scope on first access. Its wire size is 72 bytes per entry plus 32 bytes. New hashes require rewriting the index. Measure latency and memory with representative repository sizes and concurrent writers.
- `sessions/agent/<tenant>/<name>` stores a conditional list of up to eight pending uploads. `temporary/` holds their immutable parts by session nonce and hash. Clocks should be synchronized. Uploads expire after one hour. Configure a lifecycle rule for **only** `<prefix>/workspace-v1/temporary/` to expire objects after at least one day, including noncurrent versions where applicable. Discarding a session removes its metadata. Its bytes remain until lifecycle cleanup.
- Failed stages, overwritten index versions and unreferenced packs can incur storage charges outside logical quotas. No online pack collector runs. Never expire packs by age. A fork, earlier version, dependency layer or checkpoint may still reference them. Keep versioned backups of the workspace prefix and the matching owner state. The SQLite compactor and authority-only S3 backup tool do not back up this prefix.

## Existing SQLite installations

1. Drain clients, workers and owners. Finish or discard pending uploads. Keep an untouched backup of both SQLite files. Use a quiescent source with verified roots. For a local SQLite authority, the [paired snapshot tool](../ops/README.md#tree-workspaces) verifies reachability and can compact a copy first.
2. Configure the new S3 destination and embedded guest grants as above. Repeat this command for each authorized tenant.

   ```sh
   target/release/regional-worker migrate-workspace-artifacts demo /backup/artifacts.sqlite
   ```

   The command opens the artifact source read-only, validates each physical digest, copies immutable contents, resolves fork links and reads back the remote packs for verification. It preserves legacy whole-file digests and current chunk manifests. A failed copy can be repeated against the same source and destination. It never changes the authority. It verifies the supplied rows, so a missing source row that only an authority root would reveal requires the paired reachability check.
3. Start the owner and workers with the shared settings, retaining the original authority. Verify roots, checkpoint contents and representative files from a fresh process before accepting writes. Switching authority backends is a separate migration. Once new roots are published on S3, the old local copy cannot serve them.

## Local recovery drill

Build the [embedded guest](../qualification/unkernel/embedded/README.md) and the release binaries above. The drill runs Moto on loopback with fixture credentials, uses separate authority and workspace prefixes, and starts every process in a new directory.

```sh
python3 -m venv /tmp/ro-workspace-s3
/tmp/ro-workspace-s3/bin/pip install 'moto[server]==5.1.17'
/tmp/ro-workspace-s3/bin/python ops/demo/workspace_s3.py
```

The drill checks migration replay, an interrupted upload resumed on a new owner, byte ranges crossing a chunk boundary, a Git archive, embedded Unkernel edits, dependency layers, a private fork and a deliberately corrupted file. On corruption the command returns exit 125 and the old root digest survives. The failed command still advances the generation. Moto tests process replacement on one machine. It cannot establish multi-region durability or production service performance.
