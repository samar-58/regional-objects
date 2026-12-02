# Representative regional agent benchmark

This benchmark runs a scripted, tool-using agent on the regional authority and measures the cost of each committed turn. It implements the representative agent workload in [docs/beta.md](../../docs/beta.md). It uses the real `RegionalStore`, `RegionalStoreBackend`, `Runtime`, `regional-agent` handler and `agent-driver::Driver`. No component is replaced by a test double. The object-store provider is `object_store::memory::InMemory` behind an instrumented wrapper. Results are in [REPORT.md](REPORT.md).

## Run

```sh
python3 qualification/regional-agent/run.py --label matrix   # full matrix, about 25 minutes
# Sensitivity runs reported in REPORT.md:
python3 qualification/regional-agent/run.py --agents 32 --history 24 --idle-secs 0 \
  --store-threads 8 --store-permits 64 --label sensitivity-adapter-8x64
python3 qualification/regional-agent/run.py --agents 8 --history 0,24 --target-samples 26 \
  --idle-secs 10 --store-delay-ms 10 --store-ms-per-mib 10 --label sensitivity-remote-10ms
```

`--store-threads` and `--store-permits` size the `RegionalStoreBackend`. The defaults are 2 and 16, matching `regional-worker`. `--store-delay-ms` and `--store-ms-per-mib` add synthetic latency at the provider boundary. `--model-delay-ms` and `--sandbox-delay-ms` set the provider service time, which defaults to 10 ms each.

`run.py` builds this crate with `--release --offline --locked` into `qualification/regional-agent/target`. The crate is outside the repository workspace, so the build never rewrites binaries under the workspace `target/` directory, including the pinned endurance binary. All children run at `nice 10`. Before every trial the runner aborts if free disk space is below 22 GiB, which is the endurance guard's 20 GiB floor plus a 2 GiB margin. The benchmark makes no network requests. Authority data stays in process memory, the local object cache uses a temporary directory that is deleted after each trial, and raw per-trial JSON goes to a temporary directory. The aggregate is written to `results/<label>.json` and `results/<label>-tables.md`, together with the source commit, worktree status of the relevant paths, binary SHA-256, toolchain, host and any concurrent soak processes.

A single cell can be run directly with `target/release/regional-agent-bench --agents 8 --history 24 --placement shared --idle-secs 60`. Its JSON output includes summaries and raw microsecond samples.

## Stack and instrumentation

```
agent-driver::Driver ──> Obj (times each turn and inspection, tags the thread)
   │  LoopbackModel / LoopbackSandbox ──HTTP──> loopback provider (records every submission)
   ▼
regional_runtime::Runtime ──> Traced backend (authority calls by turn type)
   ──> RegionalStoreBackend ──> RegionalStore ──> Metered object store ──> InMemory
```

- **Metered** (`src/meter.rs`) observes every provider request. It records the verb (GET, PUT, LIST, HEAD, DELETE) and the object class (shard, snapshot, format marker, CAS probe). It also records bytes moved, conditional failures (`Precondition` or `AlreadyExists`) and per-request latency, including the transfer of the buffered body. It records the set of shard objects written, which verifies shard placement. Optional `--store-delay-ms` and `--store-ms-per-mib` add a synthetic per-request and per-MiB delay. They are off in the main matrix.
- **Traced** (`src/traced.rs`) wraps the runtime `Backend`. The runtime calls its backend synchronously on the caller's thread, so a thread-local tag attributes each `acquire`, `load`, `load_changed`, `publish` and `due_keys` call to the turn type that issued it. Traced records its latency, the snapshot bytes it moved, rejected publishes, Busy results and unchanged-head answers.
- **Loopback provider** (`src/provider.rs`) is an HTTP/1.1 server on 127.0.0.1. Its scripted model derives each reply from the durable transcript, as the worker's scripted mode does. Its sandbox service gives each execution one dedicated session that admits a single command and supports allocate, submit, lookup and delete. The provider counts submissions by (kind, object key, call ID). Model and sandbox submissions each wait 10 ms by default.
- **Worker replacement** creates a new `RegionalStore` handle with an empty alarm-hint cache. It runs the CAS qualification probe, opens a new `RegionalStoreBackend` (2 I/O threads, 16 in-flight operations, the same values as `regional-worker`) and opens a `Runtime` with an empty local object cache. The old runtime is dropped, which deletes its cache. Only the object store is shared. The replacement is a new worker inside the same OS process, not a new process. The [agent recovery drill](../../ops/agent-recovery/README.md) covers process replacement against an S3 emulator.

## Trace

Every cell uses a fresh store. N agent keys are generated on N distinct authority shards (`disjoint`) or on one shard (`shared`). Shard IDs use the store's rule, the high 12 bits of SHA-256 of the key, and the run verifies them against the shard objects actually written. Each agent runs in its own thread with its own driver, so the offered load is a closed loop of N agents. Each agent issues its next transition when the previous one completes. A scheduler thread runs the worker's discovery cadence (`ready_agents` every 500 ms) and the server's alarm cadence (`tick` every second) against the current worker throughout.

1. **History (worker A).** Each agent completes H runs before measurement. Each run is `start`, then a model call that writes a 400-byte note, then the file tool, then a final model call. That is six committed turns per run. All runs and transcripts stay in the object.
2. **Park (worker A).** `start` run `m`. The model writes `plan.md` and requests approval (`m:1`). The tool claim follows (`m:2`). The run parks on approval `m:3`. The check confirms that the call is `awaiting` and that no parked agent appears in `ready_agents`.
3. **Parked-only baseline (worker A).** After a one-second warm-up, the same scheduler cadence runs for `--idle-secs` (60 s in the matrix, first trial of each cell) while every agent is parked. All provider requests in that window are recorded.
4. **Replace, approve, interrupt (worker B).** Worker A is replaced. `decide_approval` runs with a fixed event ID. The driver runs model `m:4`, which requests `exec`, and claims sandbox `m:5`. The sandbox adapter follows the worker's durable sequence: `sandbox_plan`, then provider allocate, then `sandbox_submit_attempt`, then provider submit. The worker dies as soon as the provider accepts the command. This is an injected panic that unwinds out of the driver. Nothing about the accepted submission is recorded. Worker B is then dropped.
5. **Cold recovery (worker C).** The clock starts before the new store handle exists. Per agent, the following timestamps are recorded:
   - **readable**: the first inspection returns the committed state.
   - **diagnosed**: the interrupted call is identified (`started` sandbox call with an execution identity and sandbox ID but no command handle) and marked unknown with `operator_mark_unknown` (actor `ops`), and the provider lookup by execution identity returns the finished command.
   - **reconciled**: `sandbox_handle`, then `resolve_sandbox` with the provider's logs and exit code, then provider delete with absence confirmed, then `sandbox_cleaned`.
   - **completed**: the driver resumes, final model call `m:6` completes the run.
6. **Verification.** The original `start` and `decide_approval` receipts read back through the cold worker byte-for-byte equal to the acknowledged ones. Approval `m:3` is completed with `{"approved":true}`. Run `m` completed. Zero calls are `started` or `unknown`. The provider saw exactly one submission for each model call and each sandbox call. Exactly N sandbox submissions occurred, one `m:5` per agent.

Matrix: agents 1, 8 and 32; history 0, 8 and 24; placement disjoint and shared. A single agent occupies one shard either way, so it runs only as `disjoint`, giving 15 cells. Each cell repeats the trace in `ceil(100 / agents)` independent trials (100, 13 and 4) so that every measured turn type has at least 100 latency samples. Phase latencies pool raw samples across trials. Every reported p99 states its n, and fewer than 100 samples are flagged as `p99_is_max`.

## Outputs

For each cell, `results/matrix.json` contains:

- `turn_latency`: commit latency (`send_fresh` call to return, fresh commits only) by turn type for the measured trace (park, replace, recovery) and for history building. Inspections are listed separately. Retries, replays and errors appear in `non_fresh_outcomes`.
- `load`: closed-loop concurrency, committed turn counts and achieved turns per second.
- `per_committed_turn`: provider requests per committed turn by verb and class, PUT and GET bytes per turn, snapshot GET bytes per turn, and shard CAS conflicts. Startup probe and format-marker requests are excluded and remain visible in `store_by_phase`.
- `authority`: backend calls by (turn type, method) with snapshot bytes, rejections, Busy results and latency. `authority_time_share` gives the fraction of each turn type's time spent inside authority calls.
- `idle_parked`: requests and listed objects per idle minute, and discovery scan latency.
- `recovery`: per-agent readable, diagnosed, reconciled and completed times, replacement-worker start time, and time until all agents finish.
- `verification`: receipt and approval matches, completed runs, unresolved outcomes, provider submissions and duplicates.
- `retained`: authority bytes after history and at the end, final head snapshot size, and retained bytes per committed turn.
