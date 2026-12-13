# SQLite workspace garbage collection

**13 December 2026 · Use read-only inventory and compact offline copies only.** A running import can need every byte that appears unreferenced, even when the owner reports zero active agents. The [drill](../../ops/demo/workspace_gc.py) at `dacabc4` on `feat/workspace-inventory` demonstrates two publication races. The [report](workspace-gc.json) records the host, binary hashes, execution digest and each inventory.

## Observations

1. The [recovery fixture](workspace-recovery.md) left three projects with 69 distinct per-project root pins, one shared dependency layer, a fork, a checkpoint and a pending 256 KiB upload part. The [inventory](../../ops/workspace_inventory.py) counted 176 retained artifacts and 36 links. The [backup](../../ops/workspace_snapshot.py) removed the predicted five artifacts (937 body bytes). After restore, the retained counts, bytes, links and upload matched.
2. A fourth project started an HTTP archive import. The client withheld the eight-byte gzip footer until the server committed a staging batch. No agent was active. The old head was still visible. Sixteen chunks and their manifest (4,195,377 bytes) appeared unreferenced. After the footer arrived, all 17 plus the directory were reachable. The complete 4 MiB file matched.
3. A relay held a worker result after a one-byte edit to the shared 8 MiB file. The active agent still showed generation 69. The inventory counted four unreferenced artifacts (264,774 bytes). Killing the worker and owner left exactly the same counts. Offline backup rejected the active run. A fresh owner and worker waited for lease expiry. Attempt two published the proposed digest at generation 70. Replaying attempt one was rejected and left the ledger unchanged. The project, peer and fork still served their distinct full files. The pending upload still had offset zero.
4. The retry made all four artifacts reachable. It also displaced the oldest of 64 recent roots. A second offline compaction removed exactly that directory and its unique counter (352 bytes). The drill compares physical keys on the two copies because counts alone could hide a lost chunk.

This is one correctness run on macOS arm64 with local SQLite, a disposable BusyBox guest and baseline Wasm compilation. No performance, memory, remote storage or independent hardware claims follow from it. Run the [focused tests](../../ops/test_workspace_snapshot.py) for changes during WAL capture, staged fork links, legacy scopes, current and checkpoint origins, shared bodies, expired parts, active runs and corrupt inputs.

## What the inventory counts

The reader starts a transaction on the authority, reads the committed heads and pins the artifact database before releasing the authority. A change in the authority connection's data version during capture rejects the sample. The graph walk and counts use that same artifact transaction. It uses temporary tables for marking. A later commit can change the answer immediately.

- Within each version 10 agent, deduplicate the current digest, recent roots, import origin, checkpoints and their origins. A repeated digest in another agent is another pin. Receipts and detached digests confer no retention. Retain every version 9 artifact and link, and all operator layers.
- Walk directories, single blobs, chunk manifests and parts. Resolve local storage, a same-tenant fork link and then the tenant layer. Mark physical bodies by owner scope and digest, and used links by destination scope and digest. A source can lose its last pin while the fork still depends on its bytes. Symlinks supply no content edges.
- Track upload sessions and part bytes separately, including zero-part sessions. Expiry uses the artifact database clock at capture. A commit requires the original head and generation to remain current. A stale upload cannot resurrect an evicted base. Preserve all unexpired sessions in backups.
- Count active runs across all inspected agents, including inline agents. Reject unknown formats, unmatched project scopes and missing or corrupt reachable content. A first import may temporarily create a scope without a published agent. Retry after it settles and investigate persistent mismatches.

## Proposed fence before any live reclamation

Limit the first prototype to a single local SQLite pair on one host. Use one stable lock file for the pair and a durable collection epoch in the authority. Enforce participation at startup, including operator tools. Drain old binaries before enabling the protocol. A missing lock file, incompatible writer, unknown epoch or storage error must prevent collection.

1. Acquire a shared lock **before** selecting inputs. Hold it through the last read or durable publication decision. Cover reads and diffs, imports, uploads, file writes, forks (both projects), restores, layer operations, native tools, worker claims, staging and retries. Cache hits and deduplication can reuse old physical rows. Age alone cannot protect them.
2. Bind every staged proposal to the epoch observed before staging. On the owner, take the shared lock independently and compare the epoch in the publication transaction alongside the normal base, generation, attempt and authorization checks. This covers a message still in transit after the sender dies. Allow receipt lookup for an already committed operation. Reject stale, untagged or ambiguous proposals and require fresh staging for any new publication.
3. The collector must acquire the exclusive lock, drain readers and writers and reject active or unresolved work. Commit a fresh, never-reused epoch **before** removing anything. Invalidate caches across epoch changes. Re-read both stores under the fence, verify all retained data, then sweep links, bodies, expired parts and rebuild usage in one artifact transaction. Verify the graph again before commit. Never feed an earlier JSON report into a sweep.
4. A crash before artifact commit leaves the previous graph intact. An advanced epoch remains advanced. A restore must mint a fresh epoch before accepting traffic. Reopen and verify both databases before resuming after an interrupted collection. Retain a verified offline backup for rollback.

First test the fence with a dry run. Pause a streamed import, a fork between linking and publication, a reader of a root leaving history, an upload commit and a delayed worker result. Kill each lock holder and the collector on both sides of the epoch change and artifact commit. Require blocking or stale rejection, intact files, exact usage and no double publication. A shared network filesystem, replicated log or S3 deployment needs a separate distributed design.

## Reproduce

Build the macOS release executables as in the [recovery procedure](workspace-recovery.md#reproduce). Run from the repository root with Python 3.11+ and SQLite deserialization. Allow about one minute for the real expiry alarm and cold launches. All databases and credentials are temporary.

```sh
python3 -B ops/test_workspace_snapshot.py
python3 -B ops/demo/workspace_gc.py
```

The [operator instructions](../../ops/README.md#tree-workspaces) cover live observations and offline backups. No schema, guest or worker change is required for inventory. Stop the scan to roll back. It never issues a deletion against a source database.
