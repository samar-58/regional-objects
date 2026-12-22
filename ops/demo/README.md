# Demos and recovery drills

## Watch a command survive a crash

Run this from the repository root with Rust, Python 3 and Node 24.6 or later.

```sh
npm ci --ignore-scripts --prefix guest-shell
python3 ops/demo/crash.py
```

The [demo](crash.py) runs one real command in the sandbox and kills the worker and server before the result is saved. It restarts both on the same database, waits for the 35-second lease, and checks that two attempts saved one line. It then delivers the first attempt's result late and repeats the client's request. Every step it prints is checked, and the script exits with an error if one fails.

A loopback relay holds the first result so the crash always lands at the same moment. Use `--pause 2` to slow the steps down for a recording, or `--bin-dir target/debug` to skip the build. It uses temporary storage and generated credentials.

## Local approval and agent smoke test

From the repository root on macOS or Linux, run:

```sh
python3 ops/demo/smoke.py
```

The command requires Python 3, Cargo, Rust, and the normal Rust build tools.
Cargo may fetch dependencies on the first build. The running demo uses loopback
HTTP, SQLite, a scripted model, and the agent's built-in workspace file tools.
It requires no provider credentials, external API, or shell guest.

The script builds both binaries and gives them a private temporary directory.
It generates separate random bearer credentials for two tenants and keeps them
out of command arguments and output. All databases, fixture files and build
artifacts in the temporary directory are removed when the script exits.

The script checks that:

- An authenticated client submits and approves a request, then reads its receipt.
- The worker completes a scripted agent run with a file write, a file read and
  a final text response. The file and read result appear in the durable state.
- An unauthenticated receipt request gets HTTP 401. The other tenant gets HTTP
  404 for the same object and receipt paths.
- An external client writes, lists, edits and reads its durable workspace using four host calls. After a restart it replays the original request and recovers the same receipt and ordered results.
- After SIGKILL and restart, the client reads the same state and receipts from
  the original authority.
- An online snapshot taken while the processes are up can be restored to a
  fresh authority using `ops/local_snapshot.py` and served independently.

The kill occurs after the file run completes and while a second agent is parked for human approval. That agent recovers the original approval call ID, accepts a decision through authenticated HTTP, and finishes with one further scripted model call. Replaying the decision returns its original receipt. Restoring the earlier backup reproduces the parked state.

## Offline guest recovery

Run from the repository root on macOS or Linux with Node 24.6 or later, Python 3 and Cargo. Install the pinned guest dependency once.

```sh
npm ci --prefix guest-shell
cargo build --locked -p regional-server -p regional-worker -p regional-replica --features regional-worker/scripted-model
python3 -B ops/demo/guest_recovery.py
python3 -B ops/demo/guest_recovery.py --backend log
```

The [drill](guest_recovery.py) uses loopback, temporary credentials and disposable storage. It takes about 40 seconds per backend. A relay holds the published claim reply, a private patch and a published result reply for three independent tenants. A fourth tenant runs the scripted model and loses the guest reply. The harness sends SIGKILL to its worker and server, restarts them with a fresh cache and waits for the real scheduler. The log variant keeps three SQLite-backed replica processes running.

Each external batch must contain one committed line and one read. The model run must have exactly one follow-up assistant response. The harness also replays receipts, resubmits the stale patch and verifies that no files or calls change. These are process-loss checks on one host. They do not simulate losing a whole region.

## Durable workspace drill

Build the [embedded guest](../../guests/embedded/README.md#build-and-exercise) and the three Rust binaries above. From the repository root, run

```sh
python3 -B ops/demo/workspace.py
python3 -B ops/demo/workspace.py --backend log
python3 -B ops/demo/workspace.py --large
guest="$PWD/guests/embedded/target/release/regional-embedded-guest"
python3 -B ops/demo/guest_recovery.py --tree --embedded-v8 "$guest"
python3 -B ops/demo/guest_recovery.py --tree --embedded-v8 "$guest" --backend log
```

The workspace drill imports the Rust workspace crate and 4,096 distinct fixture files. Half the fixture data lives in a shared tenant layer. The default uses 16 MiB. The large variant uses 2 GiB and needs several GiB of temporary disk space for the import and backup. It checks lazy reads, incremental writes, cache hits, native and shell edits, binary data, permissions, symlinks and receipt replay. After stopping the owner and worker it restores the artifact database to a fresh path, removes the source directories, and starts two workers with two agents. The peer must see the original dependency. The final command masks a corrupted file read with `true` and must return exit 125 with its original root digest.

The recovery drill supports the same four interruption cases in tree mode. It checks the exact root at restart, then verifies one committed append or model continuation after the alarm. All processes run on one machine.

## Shared queue regression drill

Build the [embedded guest](../../guests/embedded/README.md#build-and-exercise) and run from the repository root.

```sh
cargo build --release --locked -p regional-server -p regional-worker -p regional-replica
python3 -B ops/demo/worker_selection.py --backend sqlite
python3 -B ops/demo/worker_selection.py --backend log
```

Allow about two minutes per backend, including two real 35-second expiries. The [drill](worker_selection.py) uses a loopback owner, mounted workspaces, temporary credentials and disposable storage. A relay captures real worker requests and stops their senders before releasing the requests in a chosen order. Each command prints a JSON report to stdout.

- Eleven scenarios check missing grants, excluded pools, revocation before claim and on retry, delayed denials, client cancellation, private results and replacement with the pinned image. Assertions cover receipts, committed bytes, workspace generation and the ready index.
- Two single-slot runs inject one new name before each discovery pass. Both across tenants and within one tenant the waiting `zzz` should run immediately after `m00`, ahead of `m01` through `m09`.
- To exercise two profiles with the same tenant grant, also pass `--toolchains "$work"` with the prepared `python/` and `bun/` directories. The tenant's Python worker must leave an exact Bun route untouched until the Bun worker starts. Each project must publish its own runtime version.

See [results and preparation commands](../../qualification/unkernel/worker-selection.md) and the [routing guide](../../crates/worker/README.md#shared-queue-routing). Commit `e1eff31` preserves the seven pre-fix cases, including the delayed cancellation of a later call.

## Recover a shared workspace on another host

The [two-phase drill](workspace_recovery.py) prepares a compacted SQLite backup and a trusted report on the source. A second installation restores a private copy, checks the edited project, peer, fork and checkpoint, resumes an upload and restarts the owner. Each shell command starts a fresh worker.

Follow the [build and transfer instructions](../../qualification/unkernel/workspace-recovery.md#reproduce). Finish verification within the upload's one-hour lifetime. The [operator guide](../README.md#restore-a-workspace-pair) covers restoring an existing backup outside the synthetic drill.
