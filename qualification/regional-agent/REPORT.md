# Regional agent benchmark: local results

The benchmark ran the representative agent trace described in [README.md](README.md) on the real `RegionalStore` authority and the real runtime, agent handler and driver, against an instrumented in-memory object store. The matrix was 1, 8 and 32 concurrent agents, 0, 8 and 24 prior completed runs per agent, and disjoint and shared authority shards. It produced 15 cells and 1,692 agent traces (100 to 128 per cell) with 27,072 measured committed turns and 108,288 committed history turns. All of them passed verification. These are local results on one host. They establish request counts, bytes, conflict rates and relative cost. They are not deployment latencies.

| Run | Data | Binary (sha256) | Window (UTC, 2026-12-02) |
| --- | --- | --- | --- |
| Main matrix | [results/matrix.json](results/matrix.json), [tables](results/matrix-tables.md) | `b0503476e6894e54…` | 10:16–10:37 |
| Adapter sizing, 8 threads and 64 permits | [results/sensitivity-adapter-8x64.json](results/sensitivity-adapter-8x64.json) | same | 10:09–10:10 |
| Synthetic remote store, 10 ms per request and 10 ms per MiB | [results/sensitivity-remote-10ms.json](results/sensitivity-remote-10ms.json) | same | 10:10–10:15 |

The host was an Apple M2 with 8 logical CPUs and 8 GiB of memory, running macOS 26.0.1 and rustc 1.92.0. The source was commit `9fcaf9a` with a clean worktree outside this directory. The 24-hour endurance soak (0.2 + 0.1 requests per second) ran throughout. The benchmark ran at nice 10 and free disk stayed between 29.1 and 29.8 GiB, above the 20 GiB soak floor. Each JSON file records the full environment. Run-to-run tail variation on this shared host is large; see "Latency" below.

## Verification

| Check | Result |
| --- | --- |
| Worker killed after the provider accepted the `exec` submission and before anything about it was recorded | 1,692 of 1,692 traces |
| Cold replacement read the committed state, diagnosed the interrupted call, reconciled it from the provider and completed the run | 1,692 of 1,692 |
| Original `start` and approval receipts read back identical through the cold worker; approval `m:3` completed with `{"approved":true}` | 1,692 of 1,692 |
| Provider submissions per call | Exactly 1 for every model and sandbox call. 1,692 sandbox submissions in total, 0 duplicates |
| Unresolved outcomes (`started` or `unknown` calls) at the end | 0 |
| Parked agents reported by `ready_agents` | 0 |
| Publish rejections, Busy results, client-visible retries or replays | 0 in every cell, including all sensitivity runs |

## Findings

### 1. Snapshot transfer dominates bytes; most downloads are inspections

| Prior runs | Head snapshot | PUT per committed turn | GET per committed turn | Inspections' share of snapshot GET bytes | Retained per committed turn |
| --- | --- | --- | --- | --- | --- |
| 0 | 60 KiB | 49.5 KiB | 71.9 KiB | 92.7% | 49.3 KiB |
| 8 | 92 KiB | 89.5 KiB | 127.7 KiB | 97.6% | 70.8 KiB |
| 24 | 172 KiB | 170.5 KiB | 244.7 KiB | 98.8% | 110.1 KiB |

Values are for disjoint placement and are identical across concurrency. Every committed turn uploads the whole object file, so PUT bytes track head size. `Runtime::inspect`, `receipt` and `events` use `read_published`, which calls `Backend::load`. Each call therefore downloads and hashes the full snapshot even when the worker holds that exact revision. Turns already use `load_changed`, which skips the snapshot when the revision is unchanged. The driver inspects 1.19 to 1.62 times per committed turn before claims and in its stop and cancellation checks. Those inspections account for 93% to 99% of snapshot download bytes.

Nothing deletes superseded snapshots. At 32 agents with 24 prior runs, the authority held 577 MB for 5.5 MB of live heads, a ratio of about 100 to 1. Each measured turn added 170 KiB, a full new snapshot.

### 2. Requests per committed turn are stable at about 7.2

Measured trace, steady state, excluding startup probes. The figures are almost unchanged across history and concurrency:

| Verb and class | Per committed turn | Source |
| --- | --- | --- |
| GET shard | 3.5 to 3.8 | `load_changed` and `publish` read the shard, and every inspection reads it |
| GET snapshot | 1.44 | almost all from inspections |
| PUT shard | 1.13 to 1.19 | one CAS per publish, plus ownership acquisition on first touch |
| PUT snapshot | 1.00 | one content-addressed blob per publish |
| LIST shard | 0.01 to 0.31 | discovery and tick, amortized |

A replacement worker's startup costs 9 probe requests (4 PUT, 4 GET, 1 DELETE), 1 format GET and 1 legacy-prefix LIST before it serves anything.

### 3. Shard conflicts are cheap locally and dominate the tail once requests have latency

With no injected latency, a shared shard produced 0.04 to 0.11 CAS conflicts per measured turn and 0.02 to 0.06 per history turn. Disjoint shards produced none. The store's internal retry absorbed every conflict. The p99 difference between shared and disjoint placement is inconsistent in direction across cells and runs, so locally it is within host noise.

With 10 ms per request and 10 ms per MiB on 8 agents (4 trials, n = 512 per cell):

| Cell | p50 / p99 commit | CAS conflicts per turn | Requests per turn | Turns/s | Diagnosed p99 | Run completed p99 |
| --- | --- | --- | --- | --- | --- | --- |
| 8 agents, 0 runs, disjoint | 72 / 167 ms | 0 | 7.5 | 50.0 | 355 ms | 933 ms |
| 8 agents, 0 runs, shared | 118 / 798 ms | 3.3 | 14.0 | 25.9 | 1,359 ms | 1,956 ms |
| 8 agents, 24 runs, disjoint | 75 / 168 ms | 0 | 7.5 | 49.4 | 353 ms | 978 ms |
| 8 agents, 24 runs, shared | 115 / 781 ms | 3.0 | 13.3 | 26.2 | 1,049 ms | 1,979 ms |

The shard read-modify-write window grows with request latency, so 8 agents on one shard conflict about 3 times per committed turn. Each conflict costs another shard GET and PUT; the snapshot blob is uploaded only once. The shared cells nearly doubled requests per turn, raised p99 about 4.7 times and halved throughput. With these synthetic numbers, history size barely matters: a 172 KiB snapshot costs about 1.7 ms of transfer. Placement is a hash of the key. For 32 independent agents, the chance that any two share one of the 4,096 shards is about 11%. The conflict cost falls on co-located hot keys, and each shard holds at most 128 keys permanently.

### 4. Latency (local, CPU-bound)

| Agents | Measured commit p50 | Measured commit p99 (run 2) | Same cells in run 1 |
| --- | --- | --- | --- |
| 1 | 1.3 to 2.5 ms | 2.2 to 5.4 ms | 3.6 to 4.1 ms |
| 8 | 2.8 to 6.0 ms | 7.5 to 28.3 ms | 6.8 to 24.0 ms |
| 32 | 10.5 to 23.7 ms | 27.0 to 158.8 ms | 27.7 to 51.4 ms |

Pooled over every trial, provider-boundary shard and snapshot requests had a p99 of at most 0.04 ms in every cell (maximum 10.4 ms, during scheduler preemption), so local latency is local work: SQLite restore, handler, hashing and serialization. At 32 agents, authority calls took from 15% (no history, disjoint) to 54% (24 runs, shared) of model-claim time. The sensitivity run with 8 I/O threads and 64 permits cut that share to 13% to 16%, but measured p99 rose to 59 to 60 ms. The host saturates at about 616 to 1,190 committed turns per second, and waiting moves elsewhere rather than disappearing. The worker's 2-thread, 16-permit adapter is not the local bottleneck.

Tails are not reproducible at this sample size on a shared host. Run 1 used a binary that differed only by the adapter flags (same defaults). In run 1, the cell with 32 agents, 24 prior runs and disjoint placement measured 43.8 ms, and in run 2 it measured 158.8 ms. In run 2 that cell's tail came from a few slow recovery and dispatch turns: `operator_mark_unknown` p99 175 ms, `sandbox_handle` 153 ms and `claim_sandbox` 97 ms. Treat local p99 as an order-of-magnitude bound and compare cells only within one run. The per-type tables below give n = agents × trials ≥ 100 for every turn type.

### 5. Idle discovery is a fixed cost per process, not per agent

With every agent parked on approval, the worker cadence (`ready_agents` every 500 ms) plus the server cadence (`tick` every second) issued 179 LIST requests per minute and zero shard or snapshot GETs in every cell. Parked agents publish no wake hint, so each scan reuses the cached hints of unchanged shards. Objects listed per minute equal scans × occupied shards: 179 with one shard, 1,432 with 8 and 5,726 with 32. On S3 a LIST returns at most 1,000 keys, so a fully occupied prefix of 4,096 shards would need 5 pages per scan, about 900 LIST pages per minute per worker and server pair. This is not the dominant cost per committed turn. It is a standing request rate per process.

### 6. Cold recovery and the interrupted call

Replacement-worker construction took 0.2 to 0.9 ms in process, and about 150 ms with a 10 ms request latency, mostly the 11 probe and format requests. Times per agent from replacement start, run 2, as p99:

| Agents | Readable | Diagnosed | Reconciled | Run completed |
| --- | --- | --- | --- | --- |
| 1 | 2.4 to 7.1 ms | 5.6 to 11.6 ms | 10.4 to 23.3 ms | 38 to 59 ms |
| 8 | 3.7 to 15.6 ms | 8.3 to 34.0 ms | 18.9 to 65.6 ms | 50 to 125 ms |
| 32 | 17.8 to 59.9 ms | 32.6 to 217.4 ms | 68.6 to 295.0 ms | 134 to 373 ms |

Diagnosis is fully specified by the ledger. The interrupted sandbox call is `started` with its execution identity and sandbox ID recorded and no command handle. A provider lookup in the dedicated session returns the single accepted command, so reconciliation never resubmits. Finding the object is a separate problem. A `started` call publishes no wake hint, so neither `ready_agents` nor `tick` surfaces it until someone marks it unknown, after which pending cleanup makes it ready. This benchmark inspects the fixture's known keys. The server's tenant-scoped operator recovery endpoints ([contract](../../crates/server/README.md)) and the [agent recovery drill](../../ops/agent-recovery/README.md) cover discovery with only an operator credential. This benchmark does not time that path.

## What to change first

The rules in `docs/beta.md` call for a decision based on which cost dominates.

1. **Snapshot transfer dominates bytes, so start here.** Two changes are separable:
   - **Read path, before any storage format change.** Serve `inspect`, `receipt`, `events` and the new operator `inspect_evidence` from a revision-validated warm copy: call `load_changed` against the slot's verified revision and download only on change. On this trace that removes about 93% to 99% of snapshot GET bytes, which is 1.44 snapshot GETs per committed turn, on a warm worker, leaving the shard GET that validates the revision. It also implements the cheap cancellation check already planned in beta.md.
   - **Write path, the first storage change.** Prototype incremental publication: a base snapshot plus appended page or WAL deltas with periodic compaction, and reclamation of superseded blobs. Today each turn uploads and retains a full object of 50 to 172 KiB, and retained bytes grow by one head per turn without bound.
2. **Shard contention second.** It is negligible locally, but under 10 ms requests 8 co-located agents paid 3 conflicts per turn and 4.7 times the p99. Measure the real store's latency first. Then choose between spreading head placement (fewer keys per shard object) and cheaper conflict handling (re-reading and merging only the contended record without re-running the turn).
3. **Discovery last.** About 179 LIST requests per minute per process pair is fixed and small next to per-turn traffic. Revisit it after S3 pagination is measured at realistic shard occupancy.

After each change, re-run the identical trace: `run.py --label matrix` and the `sensitivity-remote-10ms` command in [README.md](README.md). Compare PUT and GET KiB per turn, requests per turn, CAS conflicts per turn and the verification columns.

## Not measured here

- **Real object-store behavior.** The provider is `InMemory`. There is no network round trip, TLS, S3 LIST pagination (one page here, up to 1,000 keys per page on S3), throttling or `SlowDown`, request pricing, or ETag semantics specific to the provider. The 10 ms runs use a fixed synthetic delay, not a measured distribution.
- **Process replacement.** Workers are replaced inside one OS process, with a new store handle, CAS probe and empty cache. Binary start, client construction, DNS and TLS setup, and loss of in-flight requests mid-call are excluded. The crash is an unwinding panic at a point where no authority request is outstanding. The [agent recovery drill](../../ops/agent-recovery/README.md) kills real processes against an S3 emulator.
- **Operator discovery, authorization and tenant isolation.** The "operator" here is trusted code that knows every key and calls the runtime directly. There is no HTTP, credentials or cross-tenant check, and the server's operator discovery endpoints are not exercised. The recovery drill covers these.
- **Deployment latency, multiple zones or regions, zone loss and billing.** There are no cost-per-1,000-runs numbers.
- **Open-loop load and saturation.** The load is closed-loop at 1, 8 and 32 agents. There is no arrival-rate sweep, queue age or admission control, and no HTTP server in the path.
- **Long-lived history.** Measurements stop at 24 prior runs; the agent's 32 lifetime runs cap 25+ runs. History retention, archival and pruning are not exercised.
- **Alarm-driven wakes, sandbox files and staging, model token limits, real provider service-time distributions** (fixed at 10 ms) **and sandbox execution.**
- **Snapshot garbage collection** does not exist, so retained-byte figures are upper bounds that grow with every turn.
- **Tail stability.** Local p99 values moved by up to 3.6 times between two runs on the shared host while the soak was running. An idle dedicated host is needed for comparable tails.
- **Correlated samples.** At 32 agents each cell has only 4 independent trials. Per-agent recovery times within a trial are correlated.

## Matrix tables (run 2)

| Cell | Trials ok | Measured turns | Commit p50 / p99 ms (n) | History commit p99 ms (n) | Turns/s measured |
| --- | --- | --- | --- | --- | --- |
| a1-h0-disjoint | 100/100 | 1600 | 1.30 / 2.24 (1600) | – (0) | 132.4 |
| a1-h8-disjoint | 100/100 | 1600 | 1.76 / 2.92 (1600) | 2.38 (4800) | 119.9 |
| a1-h24-disjoint | 100/100 | 1600 | 2.50 / 5.42 (1600) | 4.99 (14400) | 104.0 |
| a8-h0-disjoint | 13/13 | 1664 | 2.83 / 7.50 (1664) | – (0) | 750.2 |
| a8-h0-shared | 13/13 | 1664 | 3.34 / 19.16 (1664) | – (0) | 624.6 |
| a8-h8-disjoint | 13/13 | 1664 | 3.69 / 10.36 (1664) | 7.52 (4992) | 647.2 |
| a8-h8-shared | 13/13 | 1664 | 3.70 / 12.74 (1664) | 6.75 (4992) | 622.3 |
| a8-h24-disjoint | 13/13 | 1664 | 5.53 / 22.38 (1664) | 13.46 (14976) | 475.4 |
| a8-h24-shared | 13/13 | 1664 | 6.00 / 28.27 (1664) | 13.18 (14976) | 457.4 |
| a32-h0-disjoint | 4/4 | 2048 | 10.63 / 26.95 (2048) | – (0) | 1190.0 |
| a32-h0-shared | 4/4 | 2048 | 10.53 / 29.77 (2048) | – (0) | 1186.6 |
| a32-h8-disjoint | 4/4 | 2048 | 13.94 / 39.46 (2048) | 24.92 (6144) | 991.8 |
| a32-h8-shared | 4/4 | 2048 | 14.05 / 43.64 (2048) | 31.33 (6144) | 963.8 |
| a32-h24-disjoint | 4/4 | 2048 | 22.39 / 158.82 (2048) | 53.09 (18432) | 651.4 |
| a32-h24-shared | 4/4 | 2048 | 23.65 / 65.54 (2048) | 47.91 (18432) | 616.1 |

p99 commit latency (ms) by measured turn type; each type has n = agents × trials samples.

| Cell | n | start | claim_model | model_result | claim_tool | decide_approval | claim_sandbox | sandbox_plan | sandbox_submit_attempt | operator_mark_unknown | sandbox_handle | resolve_sandbox | sandbox_cleaned | inspect |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a1-h0-disjoint | 100 | 2.34 | 1.80 | 2.47 | 1.64 | 2.77 | 1.60 | 1.52 | 2.48 | 2.35 | 1.84 | 1.53 | 1.56 | 2.70 |
| a1-h8-disjoint | 100 | 2.17 | 2.08 | 2.50 | 2.14 | 4.75 | 2.46 | 2.12 | 1.98 | 9.16 | 2.76 | 2.25 | 2.22 | 2.06 |
| a1-h24-disjoint | 100 | 4.63 | 4.01 | 4.09 | 3.98 | 4.66 | 3.41 | 3.38 | 4.60 | 5.79 | 4.36 | 6.50 | 6.64 | 4.21 |
| a8-h0-disjoint | 104 | 8.18 | 4.76 | 3.96 | 4.11 | 10.36 | 3.83 | 6.94 | 13.11 | 5.13 | 3.62 | 3.57 | 3.73 | 3.67 |
| a8-h0-shared | 104 | 23.70 | 9.25 | 18.67 | 5.20 | 13.57 | 15.13 | 22.88 | 13.20 | 14.57 | 6.50 | 7.16 | 7.58 | 18.14 |
| a8-h8-disjoint | 104 | 7.03 | 6.46 | 6.31 | 58.61 | 14.30 | 5.72 | 5.53 | 4.68 | 6.63 | 5.17 | 5.91 | 5.75 | 5.11 |
| a8-h8-shared | 104 | 6.90 | 17.52 | 6.49 | 9.78 | 79.26 | 4.73 | 7.80 | 8.23 | 12.15 | 7.67 | 6.42 | 5.37 | 18.17 |
| a8-h24-disjoint | 104 | 17.03 | 11.75 | 18.04 | 13.25 | 24.88 | 32.51 | 15.76 | 7.48 | 24.72 | 14.67 | 13.45 | 9.94 | 20.05 |
| a8-h24-shared | 104 | 12.40 | 13.34 | 19.85 | 9.21 | 32.96 | 32.24 | 28.21 | 26.77 | 16.27 | 14.27 | 15.45 | 28.49 | 19.39 |
| a32-h0-disjoint | 128 | 27.89 | 21.11 | 19.85 | 15.12 | 34.95 | 22.96 | 21.14 | 23.73 | 20.61 | 17.86 | 22.14 | 26.95 | 17.06 |
| a32-h0-shared | 128 | 29.06 | 24.63 | 18.84 | 19.55 | 38.56 | 18.78 | 24.64 | 20.19 | 20.89 | 21.49 | 22.77 | 33.52 | 22.83 |
| a32-h8-disjoint | 128 | 37.28 | 33.92 | 26.96 | 21.90 | 45.81 | 33.11 | 31.56 | 31.15 | 39.33 | 24.39 | 32.88 | 35.20 | 22.42 |
| a32-h8-shared | 128 | 23.99 | 29.71 | 32.39 | 44.30 | 49.74 | 24.58 | 28.64 | 23.63 | 36.08 | 34.98 | 32.89 | 30.20 | 50.06 |
| a32-h24-disjoint | 128 | 40.52 | 37.28 | 51.03 | 34.64 | 49.38 | 97.36 | 46.42 | 48.86 | 174.66 | 152.54 | 40.21 | 39.63 | 39.78 |
| a32-h24-shared | 128 | 54.49 | 92.25 | 61.41 | 57.89 | 70.82 | 48.77 | 56.20 | 43.21 | 50.34 | 42.78 | 41.80 | 69.87 | 53.22 |

| Cell | Final head KiB | PUT KiB/turn | GET KiB/turn | of which snapshot GET | Requests/turn | Shard CAS conflicts/turn (measured) | History conflicts/turn | Retained KiB/turn |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a1-h0-disjoint | 60.0 | 49.5 | 71.9 | 71.2 | 7.62 | 0.0 | – | 49.3 |
| a1-h8-disjoint | 92.0 | 89.5 | 127.7 | 127.0 | 7.43 | 0.0 | 0.0 | 70.8 |
| a1-h24-disjoint | 172.0 | 170.5 | 244.7 | 244.0 | 7.43 | 0.0 | 0.0 | 110.1 |
| a8-h0-disjoint | 60.0 | 49.5 | 71.9 | 71.2 | 7.32 | 0.0 | – | 49.3 |
| a8-h0-shared | 60.0 | 50.9 | 76.4 | 71.2 | 7.31 | 0.0661 | – | 49.3 |
| a8-h8-disjoint | 92.0 | 89.5 | 127.7 | 127.0 | 7.22 | 0.0 | 0.0 | 70.8 |
| a8-h8-shared | 92.0 | 91.0 | 132.3 | 127.0 | 7.14 | 0.0409 | 0.024 | 70.8 |
| a8-h24-disjoint | 172.0 | 170.5 | 244.7 | 244.0 | 7.2 | 0.0 | 0.0 | 110.1 |
| a8-h24-shared | 172.0 | 172.0 | 249.4 | 244.0 | 7.14 | 0.0403 | 0.0198 | 110.1 |
| a32-h0-disjoint | 60.0 | 49.5 | 71.9 | 71.2 | 7.29 | 0.0 | – | 49.3 |
| a32-h0-shared | 60.0 | 56.0 | 92.2 | 71.2 | 7.36 | 0.1118 | – | 49.3 |
| a32-h8-disjoint | 92.0 | 89.5 | 127.7 | 127.0 | 7.16 | 0.0 | 0.0 | 70.8 |
| a32-h8-shared | 92.0 | 96.1 | 148.4 | 127.0 | 7.16 | 0.0718 | 0.0627 | 70.8 |
| a32-h24-disjoint | 172.0 | 170.5 | 244.7 | 244.0 | 7.22 | 0.0 | 0.0 | 110.1 |
| a32-h24-shared | 172.0 | 177.2 | 265.5 | 244.0 | 7.12 | 0.0522 | 0.0445 | 110.1 |

| Cell | Idle requests/min | LIST/min | GET shard/min | Objects listed/min | Discovery scan p99 ms |
| --- | --- | --- | --- | --- | --- |
| a1-h0-disjoint | 178.9 | 178.9 | 0 | 178.9 | 0.28 |
| a1-h8-disjoint | 179.0 | 179.0 | 0 | 179.0 | 0.24 |
| a1-h24-disjoint | 179.0 | 179.0 | 0 | 179.0 | 0.34 |
| a8-h0-disjoint | 178.9 | 178.9 | 0 | 1431.5 | 0.29 |
| a8-h0-shared | 178.9 | 178.9 | 0 | 178.9 | 0.27 |
| a8-h8-disjoint | 179.0 | 179.0 | 0 | 1431.7 | 0.29 |
| a8-h8-shared | 179.0 | 179.0 | 0 | 179.0 | 0.30 |
| a8-h24-disjoint | 179.0 | 179.0 | 0 | 1431.8 | 0.28 |
| a8-h24-shared | 178.9 | 178.9 | 0 | 178.9 | 0.64 |
| a32-h0-disjoint | 178.9 | 178.9 | 0 | 5726.2 | 0.38 |
| a32-h0-shared | 179.0 | 179.0 | 0 | 179.0 | 0.26 |
| a32-h8-disjoint | 178.9 | 178.9 | 0 | 5726.4 | 0.60 |
| a32-h8-shared | 178.9 | 178.9 | 0 | 178.9 | 0.77 |
| a32-h24-disjoint | 178.9 | 178.9 | 0 | 5726.1 | 0.39 |
| a32-h24-shared | 178.9 | 178.9 | 0 | 178.9 | 0.40 |

Cold recovery, ms from replacement-worker start, per agent (p50 / p99 / max).

| Cell | n | Readable | Diagnosed | Reconciled | Run completed | All agents p99 | Unresolved | Duplicate submissions | Receipts match |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a1-h0-disjoint | 100 | 1.3 / 2.4 / 3.6 | 3.5 / 5.6 / 5.9 | 8.0 / 10.4 / 14.9 | 30.4 / 38.2 / 42.9 | 38.20 | 0 | 0 | 100/100 |
| a1-h8-disjoint | 100 | 1.6 / 7.1 / 8.2 | 4.4 / 11.6 / 32.9 | 10.4 / 19.1 / 39.3 | 34.8 / 48.5 / 66.6 | 48.61 | 0 | 0 | 100/100 |
| a1-h24-disjoint | 100 | 1.9 / 3.5 / 5.4 | 5.7 / 10.2 / 17.2 | 14.0 / 23.3 / 52.9 | 42.5 / 58.6 / 116.6 | 58.79 | 0 | 0 | 100/100 |
| a8-h0-disjoint | 104 | 2.8 / 3.7 / 3.8 | 6.7 / 8.3 / 8.4 | 14.9 / 18.9 / 19.1 | 44.2 / 49.6 / 49.8 | 49.79 | 0 | 0 | 104/104 |
| a8-h0-shared | 104 | 3.2 / 14.0 / 14.0 | 7.6 / 22.3 / 22.8 | 17.1 / 42.3 / 44.2 | 46.8 / 93.5 / 93.6 | 93.76 | 0 | 0 | 104/104 |
| a8-h8-disjoint | 104 | 3.1 / 5.6 / 5.6 | 8.1 / 11.5 / 13.3 | 19.8 / 25.8 / 26.0 | 51.6 / 60.1 / 60.3 | 60.37 | 0 | 0 | 104/104 |
| a8-h8-shared | 104 | 3.0 / 4.5 / 4.6 | 8.3 / 17.0 / 17.1 | 20.1 / 27.5 / 28.2 | 51.1 / 61.0 / 61.7 | 61.80 | 0 | 0 | 104/104 |
| a8-h24-disjoint | 104 | 4.3 / 15.6 / 16.0 | 11.5 / 34.0 / 34.0 | 28.6 / 62.7 / 67.5 | 68.6 / 124.6 / 130.3 | 131.39 | 0 | 0 | 104/104 |
| a8-h24-shared | 104 | 4.8 / 8.1 / 8.6 | 13.4 / 21.2 / 21.7 | 33.0 / 65.6 / 68.1 | 74.0 / 116.8 / 117.9 | 118.13 | 0 | 0 | 104/104 |
| a32-h0-disjoint | 128 | 8.7 / 17.8 / 18.9 | 22.5 / 32.6 / 32.7 | 57.0 / 68.6 / 81.3 | 126.7 / 134.0 / 134.2 | 134.26 | 0 | 0 | 128/128 |
| a32-h0-shared | 128 | 8.0 / 19.2 / 21.1 | 23.9 / 34.6 / 35.8 | 58.3 / 81.5 / 89.6 | 129.4 / 139.5 / 139.6 | 139.65 | 0 | 0 | 128/128 |
| a32-h8-disjoint | 128 | 11.1 / 24.7 / 31.4 | 32.0 / 58.7 / 58.7 | 77.6 / 121.8 / 126.7 | 149.1 / 200.0 / 200.1 | 200.19 | 0 | 0 | 128/128 |
| a32-h8-shared | 128 | 7.3 / 17.9 / 20.2 | 27.0 / 44.9 / 46.8 | 75.6 / 107.7 / 113.0 | 150.3 / 187.3 / 187.7 | 187.77 | 0 | 0 | 128/128 |
| a32-h24-disjoint | 128 | 16.8 / 59.9 / 60.6 | 54.5 / 217.4 / 219.0 | 127.7 / 295.0 / 299.1 | 234.6 / 372.8 / 373.1 | 373.33 | 0 | 0 | 128/128 |
| a32-h24-shared | 128 | 12.6 / 31.4 / 40.3 | 43.6 / 64.0 / 64.6 | 118.1 / 186.5 / 208.9 | 237.8 / 278.2 / 289.7 | 290.10 | 0 | 0 | 128/128 |
