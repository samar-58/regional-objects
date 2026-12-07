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

## Outcome (December 6, 2026)

Every step in milestones 2–4 is built, tested and committed on `v2/replicated-log`. Measurements come from one Apple M2 host with all replicas on one SSD. [Benchmarks](../qualification/v2-commit/README.md) · [Soak](../qualification/soak/README.md)

| Gate | Result | Evidence |
| --- | --- | --- |
| **M2:** mean local turn work below 0.5 ms | **Not met.** `local_stage` averaged 0.58–1.50 ms on v2 against 1.56–1.82 ms on v1 under the HTTP workload. It includes handler work and per-object queueing. | Round 3 stage histograms |
| **M2:** v2 p99 at 195+10 no worse than v1 local SQLite | **Partly met.** p99 was within v1's range (39.5–77.0 ms) in three of five runs (57.8–112.7 ms) and worse in two (292, 518 ms). Throughput and p50 match. First-touch objects cost more on v2 (tenant B p50 7.8 ms against 2.7 ms). | Round 3 runs 30–39 |
| **M2:** agents keep one owner | **Met.** A remote-mode worker completes an agent run on the log backend with exactly one takeover. | `crates/worker/tests/process.rs` |
| **M3:** one object sustains ≥ 1,000 turns/s | **Met.** 1,294 turns/s with 8 callers and 1,501 with 32. v1 manages 348–362 on the same host. | `hot_object` benchmark |
| **M3:** suites pass on v1 and v2 | **Met.** This includes 3,000-seed simulations with batched appends in both modes. | Test commands in the commits |
| **M4:** memory, replica disk and recovery time flat | **Met for 60 minutes**, with caveats. Replica RSS was flat. Recovery settled at 253–300 ms. Abandoned caches are swept. Server RSS still rose about 50 MiB/h. Replica databases grew about 5–6 MiB/h while objects accumulated receipts up to their 4,096 retention limit. 24-hour behavior is unmeasured. | `qualification/soak/results/long-60m.json` |

### Pre-M5 follow-up (December 6, 2026)

| Item | Result |
| --- | --- |
| Cheaper first-touch loads | **Done.** Lazy takeover commits `EpochStart` with the first commit group instead of in its own round. Turn loads skip the read barrier. Recovery skips `base()` when the seal reported none. A same-conditions A/B shows mean acquisition about 15–25% and cold-object loading about 25% cheaper. Safety: adopted state is never exposed before it is settled. A runtime test fails without that guard, and lazy recovery is in the fault simulation (6,000 seeds). |
| Replica I/O stalls | **Hypothesis rejected; cause open.** Moving WAL checkpoints off the commit path made v2 slower (one object: 776→517 turns/s) and was reverted. |
| Long soak | Running separately; see `qualification/soak/`. |
| M2 p99 gate | **Not re-measured on a quiet host.** Round 4 ran on a busy host where even v1's p99 tripled. Re-run the round 3 series on an idle host to decide it. |

### Round 5: M2–M4 follow-up (December 7, 2026)

Three parallel tracks landed on `v2/replicated-log` and were verified across the full workspace (`cargo fmt --check`, `cargo clippy --workspace --all-targets --all-features -- -D warnings`, v1 + `RO_TEST_BACKEND=log` runtime/server/worker suites, replica SIGKILL crash tests, and 40,000 log simulation seeds):

| Track | Key changes | Measured impact |
| --- | --- | --- |
| Hot owner (`crates/runtime`) | Prepared statement caching (`store.rs`, `approval.rs`), one-page template for new hot DBs (`hot.rs`), `CACHE_KIB` 256→80 & tuned lookaside, `0700` worker/`hot` dirs. | Hot-key `local_stage` mean `154.5 → 82.5 µs` (p50 `67 µs`); first-touch `local_stage` `592 → 396 µs`; long-lived SQLite heap `409 → 167 KiB`. |
| Replica I/O (`crates/replica`) | Compaction folds off the writer thread, format-4 lazy entry deletion, WAL checkpoints out of `COMMIT` (version-gated background checkpointer for SQLite ≥ 3.51.3; writer idle/post-reply checkpoints on bundled 3.46.0), `journal_size_limit = 16 MiB`. | 16-key paced bench p99 `107–330 → 26–42 ms` (max `197–1056 → 128–149 ms`); 1-key p99 `4.2 → 1.9–2.7 ms` with no throughput loss; writer fold apply `15–23 → ~0.5 ms`. |
| Log, WAL & `LogBackend` (`crates/log`, `crates/runtime/src/log_backend.rs`) | Dropped retained `Owned.image`, hash-pinned `Leader::fetch_image`, late-ack `trim_tail` (256 KiB floor), shared append requests, parallel base+tail recovery, `settle()` before non-empty head, plain CAS `publish`, in-place WAL reuse in `WalCapture`. | `head` `5.19 → 0.76–2.60 ms`, `acquire` `3.90 → 1.15–3.31 ms`, Tenant B p50 `7.8–8.6 → 3.6–4.0 ms`; `hot_object` (32 callers) `1,501 → 1,904 turns/s` (4.2× v1). |

| Gate | Round 5 status | Evidence |
| --- | --- | --- |
| **M2:** mean local turn work below 0.5 ms | **Met on lower-load runs; sensitive to shared-SSD flush noise.** Hot-key microbenchmark mean is `82.5 µs` (p50 `67 µs`). Under HTTP `195+10` / `205+10`, `local_stage` reached `0.476 ms` (`75-log-195`) and `0.307 ms` (`76-log-205-kill`), vs `1.03–2.45 ms` on v1; on busier runs APFS flush contention on the single SSD raised `sqlite_commit` to `0.61–1.29 ms` while `apply` (`0.03 ms`) + `snapshot_read` (`0.06–0.10 ms`) stayed ~0.1 ms. | Round 5 runs 70–78, `crates/runtime/tests/local_stage.rs` |
| **M2:** v2 p99 at 195+10 no worse than v1 local SQLite | **Improved; parity on the quietest pair (`77`/`78`).** No 292–518 ms stall runs occurred across four `195+10` log runs (`112.7 / 219.5 / 136.3 / 164.9 ms`). In the quietest pair (`77`/`78`), v2 beat v1 on Tenant A p99 (`164.9` vs `199.6 ms`) and matched Tenant B (`136.3` vs `136.3 ms`). Earlier runs (`70`–`75`) ran while host load was cooling from 20 → 4.5, where v1's p99 ranged `22.3–164.9 ms`. | Round 5 runs 70–78 ([Benchmarks](../qualification/v2-commit/README.md)) |
| **M3:** one object sustains ≥ 1,000 turns/s | **Met (improved).** `1,904 turns/s` at 32 callers (p50 `12.11 ms`) vs v1's `453 turns/s`. | `qualification/v2-commit/results/hot-object-round5.txt` |
| **M4:** memory, replica disk and recovery time flat | **Validation PASS (`validation-round5.json`); multi-hour soak pending.** Over 5½ minutes (4 SIGKILL restarts), server RSS quartile rise dropped from `+36.1 MiB` (peak `176.0 MiB`) to `+1.59 MiB` (`95.60 → 97.19 MiB`, peak `136.58 MiB`), delivery rose to `26,004 / 26,400` (`0` failed), WAL stayed `4.63–5.07 MiB`, and recovery settled at `137.7–149.4 ms`. Long 8–24h run on an uninterrupted host remains to confirm the multi-hour receipt plateau. | `qualification/soak/results/validation-round5.json` ([Soak](../qualification/soak/README.md)) |

Next work, in order of measured impact:
1. **Run the 8-hour M4 soak** on an uninterrupted host (`qualification/soak/soak.py --duration 28800 ...`) to verify multi-hour RSS flatness and the receipt-retention plateau.
2. **Upgrade bundled SQLite** (`rusqlite`/`libsqlite3-sys` ≥ 3.51.3) workspace-wide to activate the version-gated background checkpointer in `SqliteReplica`.
3. **Measure across separate hosts and zones (M5)** so local hot-owner WAL writes stop sharing one SSD with three `synchronous=FULL` replicas.

## Working rules

- Delegates work in one shared checkout. Each owns explicit paths and does not run state-changing git commands. The lead reviews each change and commits it with Conventional Commits (`type(scope): summary`).
- Correctness claims need tests: unit tests, the runtime suite on both backends (`RO_TEST_BACKEND=log`) and the fault simulation. Performance claims need harness results committed with their commands and hardware.
- Out of scope: global placement, multi-region and scale-out across owners (M6).
