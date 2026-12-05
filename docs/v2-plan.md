# v2 plan: milestones 2–4

Goal: Durable Objects-class behavior within one region. Writes are acknowledged in milliseconds, reads are served by the owner, a single hot object handles 1,000+ turns/s, and memory and recovery time stay bounded. The v1 backends (SQLite authority and S3) keep their current code path unchanged. Every milestone ends with a measurement on the qualification harness.

Baseline from milestone 1 (one host, release build): v2 accepts 202 openings/s at the 195+10 offer, with p50 2.5–3.0 ms and p99 85–113 ms. v1 on local SQLite: 204/s, p50 1.7 ms, p99 43–58 ms. A v2 turn spends about 2.8 ms in local work (reopen, full-file read, hash, page diff) and 2 ms in the quorum commit. Each object allows one commit in flight. [Results](../qualification/v2-commit/README.md)

## M2: hot owner

The owner keeps each active object open and ships only the pages a turn wrote. Objects stop moving between the server and the worker.

| Step | Work | Owner |
| --- | --- | --- |
| 2.1 | `Leader::append_batch`: several entries in one quorum round. | lead |
| 2.2 | `DeltaBackend`: publish a run of turns as page deltas. `LogBackend` implements it and keeps its image current by applying deltas instead of diffing images. | lead |
| 2.3 | Hot path in the runtime for delta backends. The owner keeps a WAL-mode SQLite connection open per object, stages each turn on it, captures the turn's pages from the WAL (`regional_log::capture`) and publishes them. Reads of committed state run on the open connection after the backend's read barrier. Eviction closes idle objects. | lead |
| 2.4 | Single-owner agents. The server exposes an internal, worker-authenticated API (`send_fresh`, `inspect`, ready agents). With the log backend, the worker executes effects through it and never opens a runtime, so agent objects stay with one owner. | Astra |
| 2.5 | Re-measure: stage histograms and the 195+10 harness runs. | Astra |

Exit: mean local turn work below 0.5 ms, and v2 p99 at 195+10 no worse than v1 local SQLite.

## M3: pipelined commits

An object keeps executing while earlier turns are being made durable. Each reply waits for its own turn's commit, like Durable Objects' output gate.

| Step | Work | Owner |
| --- | --- | --- |
| 3.1 | Per-object commit pipeline (flat combining). Turns stage on the local uncommitted state, and one caller at a time commits the queued turns with `append_batch` while others keep staging. A fenced batch discards the speculative turns and retries them. A batch with an unknown outcome reports its turns as unconfirmed and resets the object. | lead |
| 3.2 | Bounded replica transport: a fixed set of dispatcher threads per replica replaces one OS thread per call. | Neon |
| 3.3 | Hot-object microbenchmark: one key, N concurrent callers, runtime and `LogBackend` over three HTTP replicas. | Astra |
| 3.4 | Simulation coverage for batched appends. | Astra |

Exit: one object sustains at least 1,000 turns/s, and all suites pass on v1 and v2.

## M4: compaction and bounded resources

Logs stop growing without bound. Recovery reads a base image plus a short tail. Owners hold no full images.

| Step | Work | Owner |
| --- | --- | --- |
| 4.1 | Protocol: append requests carry the leader's commit index. A replica compacts its committed, matching prefix into a base image (Raft snapshots). Recovery starts from a base. A replica behind the leader's base receives one through an install request. The leader keeps only the tail. | Neon (lead specifies and reviews) |
| 4.2 | Durable bases and compaction in `SqliteReplica`, with wire support. | Neon |
| 4.3 | `LogBackend` recovers from base plus tail and drops resident images. Owned state stays bounded. | lead |
| 4.4 | Simulation coverage for compaction, installs and recovery from a base. | Astra |
| 4.5 | Soak with RSS, replica disk and recovery-time sampling. | Astra |

Exit: memory, replica disk and recovery time stay flat over the soak.

## Working rules

- Delegates work in one shared checkout. Each owns explicit paths and does not run state-changing git commands. The lead reviews each change and commits it with Conventional Commits (`type(scope): summary`).
- Correctness claims need tests: unit tests, the runtime suite on both backends (`RO_TEST_BACKEND=log`) and the fault simulation. Performance claims need harness results committed with their commands and hardware.
- Out of scope: global placement, multi-region and scale-out across owners (M6).
