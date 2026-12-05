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
- `POST /v1/read`
- `POST /v1/due`
- `POST /v1/hints`

Every request and `200 OK` response body begins with the 4-byte magic `RLW1`. All integers are big-endian. Strings and encoded `Entry` payloads are prefixed with a `u32` byte length. Entries use `regional_log::Entry::encode`/`decode` directly (no JSON).

| Endpoint | Request (after `RLW1`) | `200 OK` Response (after `RLW1`) |
| --- | --- | --- |
| `/v1/seal` | `key: str`, `epoch: u64` | `tag=0`: `promised: u64`, `last: opt_pos` (`Sealed`)<br>`tag=1`: `promised: u64` (`Fenced`) |
| `/v1/append` | `key: str`, `leader_epoch: u64`, `prev_seq: u64`, `prev_hash: [u8; 32]`, `count: u32`, `entries: [len: u32, Entry::encode]` | `tag=0`: `matched: u64` (`Ok`)<br>`tag=1`: `promised: u64` (`Fenced`)<br>`tag=2`: `last: opt_pos` (`Mismatch`) |
| `/v1/read` | `key: str`, `from: u64`, `max: u64` | `count: u32`, `items: [hash: [u8; 32], len: u32, Entry::encode]` |
| `/v1/due` | `now: i64`, `limit: u64` | `count: u32`, `items: [key: str, due: i64]` |
| `/v1/hints` | `count: u32`, `keys: [key: str]` | `count: u32`, `items: [opt_hint]` |

Where:
- `opt_pos` is `0u8` (`None`) or `1u8, seq: u64, epoch: u64, hash: [u8; 32]` (`Some(LogPos)`).
- `opt_i64` is `0u8` (`None`) or `1u8, val: i64` (`Some(i64)`).
- `opt_hint` is `0u8` (`None`) or `1u8, seq: u64, epoch: u64, hash: [u8; 32], due: opt_i64` (`Some(KeyHint)`).

### Error mapping

- `400 Bad Request` / `413 Payload Too Large` → `ReplicaError::Invalid`
- `401 Unauthorized`, `503 Service Unavailable`, other non-200 statuses, transport errors, timeouts, or malformed responses → `ReplicaError::Unavailable`

## Durability contract

- SQLite runs in `WAL` journal mode with `PRAGMA synchronous = FULL`.
- Every `seal` and `append` decision is computed by `regional_log::plan_seal` and `regional_log::plan_append`.
- Promises (including on `Mismatch`), truncations, appends, and `due_index` updates (recomputed on truncation) are applied atomically in a SQLite `IMMEDIATE` transaction.
- No reply is sent until `COMMIT` completes durably.
- Reads (`read`, `due`, `hints`) use a separate pool of `query_only = ON` connections and never block the writer. `hints` executes all key lookups inside a single deferred read transaction so every returned `(last, due)` pair reflects one consistent committed WAL snapshot and never observes an in-flight batch.

## Group commit

A dedicated writer thread (`replica-writer`) drains write requests and commits batches of up to 256 requests (default: draining immediately queued work, then waiting up to 250 µs idle gap / 1 ms max window from the first item) in a single SQLite transaction with one fsync.

- Within a batch, requests for the same key execute sequentially and observe each other's mutations through an in-memory `KeyMeta` cache (populated from SQLite on cache miss).
- If a batch fails at any SQLite step or on `COMMIT`, the transaction rolls back, every cached `KeyMeta` mutated in that batch is evicted so the cache can never diverge from disk, and every request in the batch receives `ReplicaError::Unavailable`.
- Individual `Invalid` requests do not abort other valid requests in the same batch.

## Limits

- Maximum HTTP request body size: **32 MiB** (`server::MAX_BODY_BYTES`); `/v1/hints` is further capped at **4 MiB** (`server::MAX_HINTS_BODY_BYTES`) and **8192 keys** (`wire::MAX_HINTS_KEYS`).
- Writer channel capacity: **4096** queued requests (returns `Unavailable` when saturated on async paths).
- Read connection pool retains up to **16** idle connections by default.
- `HttpReplica` defaults to a **4 s** request timeout (2 s connect timeout) with keep-alive pooling (`pool_max_idle_per_host = 64`, `tcp_nodelay = true`).
- `KeyMeta` cache is unbounded in milestone 1 (one entry per touched key).
