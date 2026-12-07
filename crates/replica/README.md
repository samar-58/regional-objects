# `regional-replica`

Durable SQLite-backed replica, HTTP server binary, and blocking HTTP client for `regional-log`.

## Running the server

```bash
REPLICA_DB=/path/to/replica.sqlite \
REPLICA_BIND=127.0.0.1:8081 \
REPLICA_TOKEN=your-secret-token \
cargo run -p regional-replica --bin regional-replica --offline
```

### Environment variables

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `REPLICA_DB` | No | `replica.sqlite` | Path to the SQLite database file. |
| `REPLICA_BIND` | No | `127.0.0.1:8081` | `SocketAddr` to listen on. |
| `REPLICA_TOKEN` | **Yes** | — | Required non-empty bearer token. Compared in constant time (SHA-256 digest via `subtle::ConstantTimeEq`). |

The server shuts down gracefully on `SIGTERM` or `SIGINT`, rejecting new requests with `503 Service Unavailable` while draining in-flight RPCs.

## HTTP API & binary wire format

All endpoints accept `POST` with `Authorization: Bearer <REPLICA_TOKEN>` and `Content-Type: application/octet-stream`:

- `POST /v1/seal`
- `POST /v1/append`
- `POST /v1/install`
- `POST /v1/base`
- `POST /v1/read`
- `POST /v1/due`
- `POST /v1/hints`

Every request and `200 OK` response body begins with the 4-byte magic `RLW2`. Payloads carrying the previous `RLW1` magic are rejected cleanly (`400 Bad Request`). All integers are big-endian. Strings and encoded `Entry` payloads are prefixed with a `u32` byte length. Entries use `regional_log::Entry::encode`/`decode` directly (no JSON).

| Endpoint | Request (after `RLW2`) | `200 OK` Response (after `RLW2`) |
| --- | --- | --- |
| `/v1/seal` | `key: str`, `epoch: u64` | `tag=0`: `promised: u64`, `last: opt_pos`, `base: opt_pos` (`Sealed`)<br>`tag=1`: `promised: u64` (`Fenced`) |
| `/v1/append` | `key: str`, `leader_epoch: u64`, `prev_seq: u64`, `prev_hash: [u8; 32]`, `commit: u64`, `count: u32`, `entries: [len: u32, Entry::encode]` | `tag=0`: `matched: u64` (`Ok`)<br>`tag=1`: `promised: u64` (`Fenced`)<br>`tag=2`: `last: opt_pos` (`Mismatch`) |
| `/v1/install` | `key: str`, `leader_epoch: u64`, `base: base_record` | `tag=0`: `matched: u64` (`Ok`)<br>`tag=1`: `promised: u64` (`Fenced`) |
| `/v1/base` | `key: str` | `0u8` (`None`) or `1u8, base: base_record` (`Some(Base)`) |
| `/v1/read` | `key: str`, `from: u64`, `max: u64` | `count: u32`, `items: [hash: [u8; 32], len: u32, Entry::encode]` |
| `/v1/due` | `now: i64`, `limit: u64` | `count: u32`, `items: [key: str, due: i64]` |
| `/v1/hints` | `count: u32`, `keys: [key: str]` | `count: u32`, `items: [opt_hint]` |

Where:
- `opt_pos` is `0u8` (`None`) or `1u8, seq: u64, epoch: u64, hash: [u8; 32]` (`Some(LogPos)`).
- `opt_i64` is `0u8` (`None`) or `1u8, val: i64` (`Some(i64)`).
- `opt_hint` is `0u8` (`None`) or `1u8, seq: u64, epoch: u64, hash: [u8; 32], due: opt_i64` (`Some(KeyHint)`).
- `base_record` is `seq: u64, epoch: u64, hash: [u8; 32], turns: u64, due: opt_i64, digest: [u8; 32], image_len: u32, image: [u8; image_len]` (`image_len <= 16 MiB`).

### Error mapping

- `400 Bad Request` / `413 Payload Too Large` → `ReplicaError::Invalid`
- `401 Unauthorized`, `503 Service Unavailable`, other non-200 statuses, transport errors, timeouts, or malformed/corrupt responses → `ReplicaError::Unavailable`

## Durability, compaction, and safety contract

- SQLite runs in `WAL` journal mode with `PRAGMA synchronous = FULL`, on-disk `PRAGMA user_version = 4`. Version 3 files are upgraded in place on open; v1/v2 files (and unknown versions) are rejected cleanly. Version 3 binaries refuse version 4 files.
- Every `seal`, `append`, and `install` decision is computed by `regional_log::{plan_seal, plan_append, plan_install}`.
- Durable bases are stored in `bases(key PRIMARY KEY, seq, epoch, hash, turns, due, digest, image BLOB)`.
- Promises (including on `Mismatch`), truncations, appends, `due_index` updates (falling back to `bases.due` when the tail contains no turn) and `install` updates are applied atomically in a SQLite `IMMEDIATE` transaction.
- Compaction folds only `<= plan.compactable` (`min(req.commit, matched)`), ensuring only committed entries matching the leader's hash chain ever enter `bases`. Once an append's batch commits with the prefix past a threshold, the fold runs on a background `replica-compactor` thread (its own read connection), never inside a group commit. The fold streams the prefix row by row inside one read transaction, so its memory is one image plus one entry. If a fold cannot land (the key changed under it), the key's remembered committed prefix is re-evaluated at once; `wait_for_compactions` waits for every fold already dispatched plus, per key with a fold in flight, at most one more (the follow-up its result made due, or its replacement); concurrent appends never extend the wait. Committed entries below the thresholds stay in the tail, so the base can trail the commit index afterwards. The writer applies the result in a later group commit only if the key's base is still the one the fold started from and the stored entry at the new base seq has the same position (its chain hash commits to the whole prefix); otherwise, or if the write fails (rolled back to a savepoint), the result is discarded and the next threshold crossing retries. A base therefore appears shortly after the append that made it possible; `SqliteReplica::wait_for_compactions` waits for it.
- Entries at or below a key's base seq may stay on disk after compaction or `install` (which deletes only entries above an installed base synchronously and queues only the stored rows below it, so a base installed far ahead of a short tail costs nothing extra) and are invisible to every query (`read`, `hints`, `due`, seal/append state, compaction input). They are deleted a chunk at a time while the writer is idle (2 ms without requests), or, past a backlog of 512 entries, inside request batches at least as fast as they are appended. Idle-time deletions commit without fsync: losing one is harmless (the rows stay invisible and are rediscovered on open), and every later `FULL` commit or checkpoint fsyncs the whole WAL first. The writer restores and verifies `synchronous = FULL` before any request transaction.
- WAL checkpoints never run inside `COMMIT`. A WAL hook records the frame count after each commit (and disables SQLite's inline autocheckpoint). Once the WAL holds 1000 frames (`SqliteConfig::checkpoint_frames`):
  - Without the WAL-reset fix (or with `SqliteConfig::background_checkpoints = false`) the writer connection is the only one that ever writes or checkpoints. It runs a PASSIVE checkpoint as soon as it has been idle for 2 ms, or after a batch's replies are sent once the WAL holds 2x the threshold.
  - On a SQLite with the WAL-reset fix (3.51.3+, 3.50.7, 3.44.6; see <https://sqlite.org/wal.html#the_wal_reset_bug>), including the bundled SQLite (3.54.1, via rusqlite 0.43), a background `replica-checkpoint` thread (own connection, `synchronous = FULL`, so it fsyncs the database before the WAL can be reused) copies the bulk; the writer backfills the small remainder itself after replying so its next transaction restarts the WAL instead of growing it. At 16x the threshold the writer waits for a running background checkpoint and then checkpoints itself. Affected SQLite versions can lose part of a commit when a checkpoint on one connection races a WAL reset on another, so this mode stays off there (`SqliteReplica::background_checkpoints`).
  - The WAL bound is best effort: a long-lived reader can keep PASSIVE checkpoints from reclaiming frames. `journal_size_limit` (16 MiB) truncates the WAL file at its next restart after a burst, so its disk high-water mark does not persist.
- Base digests (`SHA-256("regional-log/base/v1" ‖ image)`) are verified on every `install`, every disk read (`base()` and compaction input), and every `HttpReplica::base()` response.
- No reply is sent until `COMMIT` completes durably.
- Reads (`read`, `base`, `due`, `hints`) use a separate pool of `query_only = ON` connections and never block the writer. Both `read` (checking `from <= base.seq` -> `Invalid("compacted")` alongside `entries`) and `hints` (tail last falling back to `bases`, paired with `due_index`) execute inside a single deferred read transaction so callers always observe one consistent committed WAL snapshot.

## Group commit

A dedicated writer thread (`replica-writer`) drains write requests (`seal`, `append`, `install`) and commits batches of up to 256 requests (default: draining immediately queued work, then waiting up to 250 µs idle gap / 1 ms max window from the first item) in a single SQLite transaction with one fsync.

- Within a batch, requests for the same key execute sequentially and observe each other's mutations (including compaction and installs) through an in-memory `KeyMeta` cache (populated from SQLite on cache miss).
- If a batch fails at any SQLite step or on `COMMIT`, the transaction rolls back, every cached `KeyMeta` mutated in that batch is evicted so the cache can never diverge from disk, and every request in the batch receives `ReplicaError::Unavailable`.
- Individual `Invalid` requests do not abort other valid requests in the same batch.

## Limits & defaults

- Compaction defaults: **256 entries** (`SqliteConfig::compact_entries`) or **4 MiB** of compactable tail delta bytes (`SqliteConfig::compact_bytes`).
- Maximum base image size: **16 MiB** (`wire::MAX_BASE_IMAGE_BYTES`).
- Maximum HTTP request body size: **32 MiB** (`server::MAX_BODY_BYTES`); `/v1/hints` is further capped at **4 MiB** (`server::MAX_HINTS_BODY_BYTES`) and **8192 keys** (`wire::MAX_HINTS_KEYS`).
- Writer channel capacity: **4096** queued requests (returns `Unavailable` when saturated on async paths).
- Read connection pool retains up to **16** idle connections by default.
- `SqliteReplica::stats` returns cumulative writer timings (batch, commit, compaction apply and fold, writer and background checkpoints) and the compacted-entry backlog. `examples/bench.rs` prints them per replica.
- The `regional-replica` binary accepts optional `REPLICA_COMPACT_ENTRIES`, `REPLICA_COMPACT_BYTES` and `REPLICA_CHECKPOINT_FRAMES` overrides.
- `HttpReplica` defaults to a **4 s** request timeout (2 s connect timeout) with keep-alive pooling (`pool_max_idle_per_host = 64`, `tcp_nodelay = true`).
