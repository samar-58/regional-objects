# Durable workspace API

A tree-backed agent has a current root, identified by its SHA-256 digest and a generation number. The generation changes on every published tree result, including a restore to an earlier digest. File transfer bypasses the tool transcript. The owner records a compact publication command and receipt after the artifacts are durable.

## Enable and upgrade

1. Drain old tool calls and stop old workers. Back up the authority and artifacts together. Upgrade all owners, readers, workers and the client before accepting writes. Older stores can contain whole-file blobs. New files larger than 256 KiB use manifests of immutable chunks, even when a worker writes them before the first API publication.
2. Prepare a [tree workspace](../crates/worker/README.md#durable-workspaces). For shared storage, configure the [S3 workspace backend](workspace-s3.md) on the owner and workers. For local storage, set the server's `REGIONAL_WORKSPACE_DB` to the same absolute, existing SQLite artifact file as the worker's `workspace_db`. Keep it separate from `REGIONAL_DB`. The routes are disabled by default. An S3 or log authority does not replicate this file.
3. Use a tenant bearer credential with `external_tools: true` and access to the exact agent. A fork also requires access to its source in the same tenant. Protect the service with TLS. Exclude request bodies, authorization headers and query strings from proxy logs.
4. New `run_tools` requests containing `import_archive`, `changes`, `read_blob` or `write_blob` are refused. Existing records remain decodable. Prior signed URLs may still exist in historical data. The first API publication moves the object to version 10. Older binaries cannot read this format. Legacy imports lack a verified repository origin. Preserve local edits before importing a pinned baseline into a new workspace.

## Requests

Use `/v1/agent/{name}/workspace` as the prefix. Encode all parameters in the query string. Send no body unless specified. The [verification guide](project-verification.md) covers isolated checks and deployment settings. Mutations require a fresh `id` of 1–64 ASCII letters, digits, underscores or hyphens. Reuse a session ID for its upload parts and commit. Store the ID before sending a mutation. Read the current root before an edit and use its `base` digest and `generation` on publication. An active run or stale base causes HTTP 409. Re-read and reconcile before retrying.

| Method and suffix | Parameters and body | Result |
| --- | --- | --- |
| GET prefix | None | `workspace: {digest, generation}`, `empty` indicating no root directory entries, and `versions` with recent roots, named checkpoints and repository origin when present |
| GET `/files` | `path`, optional `head`. Accepts one `Range: bytes=start-end` or `bytes=start-` | Raw bytes with `x-file-size` and `x-workspace-root`. A satisfiable range returns 206. A range starting at EOF returns 416 with `Content-Range: bytes */size` |
| PUT `/files` | `id, base, generation, path` and up to 8 MiB of raw bytes | Atomic replacement with a new root |
| POST `/uploads` | `id, base, generation, path, size, sha256` with lowercase whole-file SHA-256 | Session ID and part size of 262144 bytes |
| PATCH `/uploads` | `id, offset` and one aligned raw part, short only for the last part | Identical retries succeed. Conflicting bytes return 409 |
| GET or DELETE `/uploads` | `id` | Get stored offsets or discard an upload |
| POST `/uploads/commit` | `id` | Check completeness, size, SHA-256 and original base before replacing the file |
| POST `/imports` | `id, base, generation, repository, branch, commit` and raw gzip tar stream | Replace the entire tree, pin origin and return file, byte and skip counts with up to 50 skipped paths |
| GET `/diff` | `base, head, offset, limit`. Use offset 0 initially and at most 512 per page | Sorted changes with `base, head, total, next`. Stop when `next` is null |
| POST `/checkpoints` | `id, base, generation, name` | Save the current root and its origin under an unused name |
| POST `/restore` | `id, base, generation, name` | Restore a checkpoint at a new generation, including its origin |
| POST `/fork` on destination | `id, base, generation, source, head`. Use the destination base and source head | Replace the destination with a private writable tree. Its manifests reference the original immutable data. GitHub publication settings are cleared |
| POST `/verify` on a registered destination | `id, base, generation, source, head` and JSON containing `install` and `command` | Atomically replace the destination with the pinned fork and queue an offline check |
| GET `/verify` on the destination | `id` | Current check result, original source digest, freshness and available artifact root |
| GET `/receipts` | `id` | Look up the owner's publication decision in `reply`. A missing receipt can mean an in-flight request or expired history |

Every page and file in one export should use the same head. Check the returned roots, counts and lengths. If a pin expires, discard the incomplete export. The owner retains the current root, the import origin, 64 previous distinct roots and up to 64 immutable named checkpoints. A checkpoint does not advance the generation. Its name accepts 1–64 ASCII letters, digits, periods, hyphens or underscores. A fork links reachable hashes in one transaction. Each destination can hold at most 250,000 links.

An upload expires after one hour. Each object can have eight sessions with at most 8 MiB per file. Expired sessions are reclaimed on the next begin or during offline SQLite compaction. S3 parts use the dedicated temporary prefix and need a lifecycle rule. A completed session is discarded. If the commit response is lost, query the receipt before starting anything new. A timeout can follow successful publication. A receipt confirms the decision at that generation, even if the head has since moved.

## GitHub import and recovery

Archive import supplies files and an origin record. It does not initialize a local repository or fetch history. The [offline Git experiment](../qualification/unkernel/durable-git.md) creates its own local commit after import. Git metadata under `.git` then counts toward workspace storage and appears in diffs. A local commit leaves the recorded archive origin unchanged.

The trusted client resolves a branch to a 40-character lowercase commit SHA. It obtains the short-lived archive redirect from GitHub, downloads only from the HTTPS codeload origin with no credentials or further redirects, and streams the body to the runtime. Never pass the signed URL to the runtime. The decoder checks the global PAX comment against the requested commit, wrapper paths, tar headers, end blocks and gzip checksum. The comment is a consistency check. Authenticity depends on the trusted client and HTTPS source.

The decoder accepts up to 256 MiB compressed and 2 GiB expanded including tar overhead. Each tree permits 65,536 nodes, 4,096 entries per directory and paths up to 512 bytes. Files over 8 MiB, unsupported entries and unsafe symlinks are skipped. Review skipped files before publishing changes. The runtime allows 180 seconds for imports. Check proxy timeouts and upload limits independently.

The worker and server stage immutable data before the owner compares the base and publishes. An interrupted import can leave unreachable data charged against the 2 GiB and 250,000 artifact quota per object. A surviving session can resume file uploads, including on a replacement owner with shared storage. Archive retries start from the beginning and reuse existing chunks. See [paired backup and compaction](../ops/README.md#tree-workspaces) before changing machines or recovering space.

Run the local crash and restore drill with Python 3.11+ and the [embedded guest](../qualification/unkernel/embedded/README.md) built in release mode. Allow several GiB of temporary space.

```sh
cargo build --release --locked --no-default-features -p regional-server -p regional-worker
python3 ops/demo/repo_import.py
```

The drill streams 128 synthetic 8 MiB files with distinct chunks, kills the owner after staging begins, checks the old root and retries. It compacts a backup and runs the [restore command](../ops/README.md#restore-a-workspace-pair) with the recorded manifest hash. The owner opens the restored copy and serves a byte range from the last chunk. The generated data compresses well. This exercises storage size and recovery, with no external network or production latency measurement.
