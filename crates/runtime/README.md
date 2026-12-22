# regional-runtime

The beta durable object engine. Each object `<type>/<tenant>/<name>` is a private SQLite database. In one turn the runtime:

1. takes ownership of the key (it gets an epoch from the authority),
2. restores the published head into a local copy,
3. runs one trusted handler call in a write transaction, together with the receipt, alarm and wake-hint changes,
4. publishes the whole file through a fenced conditional update.

Results are returned only after publication. Work that was staged but not published is discarded and re-executed when the client retries.

Run `cargo test -p regional-runtime` for the engine alone. Run `cargo test -p regional-runtime --all-features` to include both application handlers and storage adapters.

## Choosing handlers

A default `regional-runtime` build includes the engine and [handler SDK](../handler/src/lib.rs) with an empty builtin registry. Register application handlers in a `Registry` and pass it to `Runtime::open_with`. Handler crates can depend directly on `regional-handler` to define types and schedule alarms.

The `agent` and `approval` features independently register the [agent adapter](../agent/src/handler.rs) and [approval object](../approval/src/lib.rs). Applications that previously relied on both builtin types must set `features = ["agent", "approval"]` on their `regional-runtime` dependency. The server opts into both and the native worker selects only `agent`. `Registry::empty()` always gives you explicit control of registration, including when another crate enables a feature in the same build.

## Hot owner path (delta backends)

With the `replicated-log` feature, a backend that implements `DeltaBackend` (currently `LogBackend`) switches the runtime to a different turn path. The snapshot path above stays unchanged for the SQLite and object-store authorities.

1. **Open objects.** The owner keeps each active object's database open in memory. Ownership is acquired once and kept until a publication is fenced.
2. **Page deltas.** After the local commit, the pages the turn wrote are taken from the in-memory file (`regional_log::MemCapture`). Only those pages are published. Nothing reopens, rereads or hashes the whole file.
3. **Pipelined commits.** Staged turns join a per-object queue. A caller that finds no group in flight publishes the whole queue as one group with `DeltaBackend::publish_turns`, and keeps publishing while turns arrive. Others stage new turns on the uncommitted local state meanwhile. Every caller returns only after its own turn is published.
4. **Failure handling:**
   - A fenced or stale group was not published. Its turns, and every turn staged after them, are discarded and staged again on reloaded state.
   - A group with an unknown outcome returns `Unconfirmed` for its turns and drops the local copy. A retry with the same event ID finds the receipt if the group survived.
   - An idle alarm turn confirms the head with `load_changed` before it reports no work.
5. **Reads** see committed state only. They wait for the queue to drain, confirm the head with `load_changed` (a read barrier for the log), then run on the open database.
6. **Eviction.** Idle objects are closed, least recently used first, once `max_cached_objects` is reached or open images exceed `max_cached_bytes` (default 128 MiB). The next access reloads them from the backend.

Run `RO_TEST_BACKEND=log cargo test -p regional-runtime --all-features` to run the whole suite on the hot path. `tests/hot.rs` covers grouped commits, unknown outcomes, superseded owners with queued turns, eviction, and page-sized deltas.

## Ingress ABI

All of these are synchronous and take `&self`. `Runtime` is `Send + Sync`. Call it from `spawn_blocking`, never from async code.

| Call | Returns |
| --- | --- |
| `Runtime::open(&Path)` | Shared worker on the SQLite authority file. It registers the enabled builtin types. Concurrent handles for the same file share an object cache under `<path>.objects/`. Keep a handle alive for the lifetime of a service. Dropping the last handle closes its connections and removes its cache. |
| `open_with(&Path, Config)` / `open_worker(&Path, Config)` | Same as `open` with a custom `Registry` and `Limits`. `open_worker` gives an independent worker, which models a separate process. |
| `open_with_backend(Arc<dyn Backend>, local_dir, Config)` | A worker on any authority, such as `RegionalStoreBackend::new(store, threads, max_concurrent)`. That constructor runs `qualify_provider` once. |
| `send(key, event_id, command) -> Result<Value>` | The receipt. |
| `send_fresh(key, event_id, command) -> Result<(bool, Value)>` | `true` only when this call published the receipt on its first observed attempt. Dispatch effects only on `true`. |
| `inspect(key) -> Result<Option<Value>>` | The handler's view of the published head, unwrapped. `None` means the object is missing, and nothing is created. |
| `receipt(key, event_id) -> Result<Option<Value>>` | The receipt. This also covers alarm deliveries (`rt:alarm:<name>`). |
| `events(key, after_revision, limit) -> Result<Option<Vec<Value>>>` | Entries in ascending revision order, at most 100. Each is `{"revision","event_id","status","reply"}` or `{"revision","event_id","status","error"}`. Command inputs are never returned. |
| `tick(now) -> Result<usize>` / `tick_report(now)` | Delivers due alarms and returns how many were delivered. A failing key is reported in `tick_report` and does not block the others. |
| `tick_type(type, now) -> Result<TickReport>` | Delivers only that type’s alarms, including objects that also have pending work. Each type rotates through its own bounded batches. |
| `ready(type) -> Result<Vec<String>>` | Sorted keys whose published head says they need a driver. Found by an authority scan only. |
| `wake_state(key)` | `{"revision","pending","next_alarm"}` |

Receipt JSON (format 1):

```json
{"format":1,"key":"approval/acme/x","event_id":"e1","revision":3,
 "status":"applied","reply":{...},"digest":"<sha256 of canonical command>"}
```

A rejected receipt has `"status":"rejected"` and `"error":"<message>"` in place of `reply`. `send` returns it as `Err(Error::Rejected { receipt, .. })`.

Input rules:

- **Keys:** exactly three segments. Each segment is 1-64 characters from `[A-Za-z0-9._-]` and cannot be `.` or `..`.
- **Event IDs:** 1-128 characters from `[A-Za-z0-9._:-]`. The `rt:` prefix is reserved.
- **Commands:** must be JSON objects.

Errors: `Error::status()` gives the HTTP status, `code()` a stable code, `retryable()` whether resending the same event is safe, and `to_json()` the response body.

| Error | Status | Code | Retryable |
| --- | --- | --- | --- |
| `InvalidKey` | 400 | `invalid_key` | no |
| `InvalidEventId` | 400 | `invalid_event_id` | no |
| `InvalidCommand` | 400 | `invalid_command` | no |
| `UnknownType` | 404 | `unknown_type` | no |
| `EventConflict` (same ID, different command) | 409 | `event_conflict` | no |
| `TooLarge` | 413 | `too_large` | no |
| `Rejected` (durable) | 422 | `rejected` | no |
| `Overloaded` | 429 | `overloaded` | yes |
| `Contended` | 503 | `contended` | yes |
| `Unconfirmed` (outcome unknown; resend the same ID) | 503 | `unconfirmed` | yes |
| `Backend` | 503, or 502 if invalid | `backend_unavailable` | yes for 503, no for 502 |
| `Handler` (panic) | 500 | `handler_failed` | no |
| `Corrupt` | 500 | `corrupt` | no |
| `Local` | 500 | `local_storage` | yes |

## Handler SDK

Implement `Handler` (`apply`, `inspect`, and optionally `pending`, `admit_external`, and `admit_public`) and register it with `Registry::register("type", handler)`. You can also use `FnHandler::new(apply_fn, inspect_fn)` with `.with_pending(...)`, `.with_admit_external(...)`, and `.with_admit_public(...)`, where:

```rust
apply_fn:   fn(&Transaction, &Value) -> Result<Value, String>
inspect_fn: fn(&Transaction) -> Result<Value, String>
```

How a handler interacts with the turn:

- **Results:** `Err` from `apply` rolls back the handler's writes and records a rejected receipt. A panic commits nothing.
- **Alarms:** schedule them with `alarms::schedule(tx, name, due, command)`. A handler that does not depend on this crate can insert into `rt_alarms` directly.
- **Command boundaries:** `admit_external` gates all `Runtime::send` calls (keeping alarm-only commands out of both public and internal sends). `admit_public` gates public tenant HTTP ingress in `regional-server` and fails closed by default so custom types must explicitly allowlist public commands.
- **Table names:** tables prefixed `rt_` belong to the runtime.

`tests/common/mod.rs` contains a complete custom type (`Counter`).

The `agent` feature also exposes `ready_agents(now)`, `tick_agent_alarms(now)` and `inspect_agent_run(key, run_id)`. The [agent adapter](../agent/src/handler.rs) decides which calls are ready and which commands public clients can submit.

## Wake index

Every head is published with one `i64` hint that combines the next alarm time with a pending flag. See `src/hint.rs`.

| Object state | Hint |
| --- | --- |
| idle without alarm | no hint |
| idle with alarm | alarm `t` |
| pending, no alarm | `-1` |
| pending with alarm `t` | `-2 - t` |

Because of this encoding, `due_keys(-1)` returns exactly the objects awaiting a driver, and `tick` finds due alarms for both idle and pending objects. Alarm times must be in `0..=hint::MAX_TIME`.

## Guarantees and limits

- **Acknowledgment:** happens at publication. Fenced publication: a deposed owner's turn is rejected, then re-run against the new head, where an existing receipt is returned instead of being applied twice.
- **Ambiguous publication:** retried with the identical op ID, then confirmed by comparing the exact snapshot. If a publication is confirmed only after an uncertain attempt, `send_fresh` returns `false`.
- **Retention:** receipts are retained for the last `receipt_retention` events (default 4096). An older event ID resent after it ages out executes again.
- **Approval:** `Expire` is accepted only from its alarm; `send` refuses it. An `Approve` that commits before the alarm fires wins.
- **Alarm delivery failures:** If the handler accepts an alarm but a runtime limit prevents committing its result, the alarm stays due and `tick_report` lists the failure. After correcting the limit or freeing capacity, the scheduler can deliver it on a later tick. An explicit handler rejection consumes the alarm and records a rejected receipt.
- **Cache memory:** warm objects are held in memory on every backend, except images over 2 MiB on the snapshot backends, which use a local file. `max_cached_objects` and `max_cached_bytes` (default 128 MiB) both apply, and `cached_bytes()` reports current use. Objects in use are never dropped, so concurrent turns can briefly exceed the limit.
- **Scans:** `tick` scans `due_keys` up to four times. Each scan returns every matching key, so a backlog of pending objects cannot hide due alarms. The cost grows with that backlog. The regional backend lists populated shards out of 4,096 possible shards. Each process verifies shard metadata on cold start and reuses wake hints when listing validators match the previous read. A changed or unverifiable shard needs another read.
- **Reads:** Every read checks the published revision with the authority. On snapshot backends, `inspect` and `receipt` can reuse small results for that revision. On a miss, the runtime opens a private SQLite database. Images up to 2 MiB are copied into memory for the duration of the read. Larger images use a temporary file. Cold or busy slots can require a full download.
- **Snapshots:** the whole object file is the snapshot, bounded by `max_state_bytes` (default 8 MiB). There are no delta checkpoints yet.

## Snapshot read benchmark

Each cached object can retain one successful inspection for the same handler instance and one receipt for the same event ID. Inspections have an estimated 8 KiB budget for JSON nodes and text. Receipt strings have a combined 4 KiB limit. Larger results are returned normally without caching. Replacing the snapshot, staging a new publication or evicting the object clears both entries. A failed revision check returns an error. History, evidence, wake-state and run-specific reads still use the private database.

Run the [warm read benchmark](tests/warm_head.rs) from the repository root.

```sh
cargo test --locked --release -p regional-runtime --features agent --test warm_head bench_snapshot_reads -- --ignored --nocapture
```

Two workers shared a local SQLite authority on an Apple M2 with 8 GiB RAM, macOS 26.0.1 and Rust 1.92.0. Each row measures 1,000 sequential reads of an unchanged revision after one warm-up read. Each result was checked outside the timer. The agent had one claimed model call. The benchmark also checked that the next poll saw a cancellation from the other worker.

Both comparisons show the median of each latency percentile across five runs per build, alternating which build ran first in each pair. Times are in microseconds.

### Reusing results after a revision check

The baseline at `00ccfe6` already used in-memory SQLite. Repeated reads now skip copying the image, opening SQLite and running the query or handler again.

| Warm read | Baseline p50 | Baseline p95 | Cached p50 | Cached p95 | p50 speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| Counter inspection | 57.54 | 61.08 | 1.38 | 1.54 | 41.70× |
| Counter receipt | 62.79 | 71.00 | 1.83 | 2.04 | 34.31× |
| Counter inspection with a 1 MiB blob | 83.42 | 95.25 | 1.33 | 1.42 | 62.72× |
| Counter receipt with a 1 MiB blob | 88.25 | 94.92 | 1.83 | 1.92 | 48.22× |
| Agent inspection | 63.46 | 74.62 | 1.88 | 2.00 | 33.76× |

These numbers measure cache hits on the local Rust read API. The 1 MiB blob stays in the object and the returned result is small. Cold reads, changing revisions, writes, HTTP, guest execution, remote storage latency and the replicated log are outside this comparison.

### Earlier file and in-memory comparison

The original benchmark compared the file-only implementation at `2861e06` with in-memory reads at `6180b9c`. Both copied the full image on each read.

| Warm read | File p50 | File p95 | In-memory p50 | In-memory p95 | p50 speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| Counter inspection | 592.17 | 723.83 | 58.25 | 65.75 | 10.17× |
| Counter receipt | 597.42 | 713.88 | 61.67 | 69.71 | 9.69× |
| Counter inspection with a 1 MiB blob | 608.71 | 726.38 | 82.46 | 97.75 | 7.38× |
| Counter receipt with a 1 MiB blob | 613.88 | 729.46 | 87.17 | 106.17 | 7.04× |
| Agent inspection | 601.17 | 776.08 | 62.67 | 72.54 | 9.59× |

## Commit-path metrics

`Runtime::commit_metrics()` returns cumulative totals for one worker, shared by
handles that share that worker. Totals start at zero on worker creation. The
runtime uses fixed-size relaxed atomic counters with no per-object allocation
or labels. A concurrent scrape can observe different fields at slightly
different points in time.

Each stage records elapsed nanoseconds from a monotonic clock as a count, sum
and fixed histogram. Inclusive bucket bounds are 10 µs, 100 µs, 1 ms, 5 ms,
10 ms, 25 ms, 100 ms, 250 ms and 1 s, with an overflow bucket. Counts include invocations that return
errors. Commands and alarm turns use the same stages across all handler types.
Duplicate commands and idle alarm checks contribute to the stages they reach.
Read-only operations such as inspection and receipt lookup are outside this
path.

| Stage | Measured work |
| --- | --- |
| `slot_wait` | Waiting for the per-object lock after admission |
| `acquire` | Acquiring ownership when required, including backend retries |
| `head` | Checking or loading the published head and restoring it locally when required |
| `local_stage` | Opening SQLite and staging the turn, including receipt checks, handler work, rollback and local commit |
| `apply`, `pending` | Handler callbacks within local staging |
| `sqlite_commit` | SQLite transaction commit within local staging |
| `snapshot_read`, `snapshot_hash` | Reading the committed local SQLite file and computing its publication operation ID. On the hot path, `snapshot_read` times WAL page capture, and the byte total counts captured page bytes. |
| `publish` | Publishing one staged snapshot, including retry backoff and any uncertainty check. On the hot path, publishing one commit group. |
| `publish_attempt` | One call to the publication backend, including calls that fail or are fenced |

Nested stage times overlap. An outer retry after fencing may stage and publish
again. The byte totals count SQLite snapshot bytes successfully restored on the
turn path, bytes read from local snapshots, and bytes passed to the backend per
publish attempt. The last total includes repeated submissions of the same
snapshot and represents logical payload bytes. Wire, WAL and filesystem I/O
volume depend on the backend and operating system.
