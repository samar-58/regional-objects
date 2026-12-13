# Local approval and agent smoke test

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
cargo build --locked -p regional-server -p regional-worker -p regional-replica
python3 -B ops/demo/guest_recovery.py
python3 -B ops/demo/guest_recovery.py --backend log
```

The [drill](guest_recovery.py) uses loopback, temporary credentials and disposable storage. It takes about 40 seconds per backend. A relay holds the published claim reply, a private patch and a published result reply for three independent tenants. A fourth tenant runs the scripted model and loses the guest reply. The harness sends SIGKILL to its worker and server, restarts them with a fresh cache and waits for the real scheduler. The log variant keeps three SQLite-backed replica processes running.

Each external batch must contain one committed line and one read. The model run must have exactly one follow-up assistant response. The harness also replays receipts, resubmits the stale patch and verifies that no files or calls change. These are process-loss checks on one host. They do not simulate losing a whole region.

## Durable workspace drill

Build the [embedded guest](../../qualification/unkernel/embedded/README.md#build-and-exercise) and the three Rust binaries above. From the repository root, run

```sh
python3 -B ops/demo/workspace.py
python3 -B ops/demo/workspace.py --backend log
python3 -B ops/demo/workspace.py --large
guest="$PWD/qualification/unkernel/embedded/target/release/regional-embedded-guest"
python3 -B ops/demo/guest_recovery.py --tree --embedded-v8 "$guest"
python3 -B ops/demo/guest_recovery.py --tree --embedded-v8 "$guest" --backend log
```

The workspace drill imports the Rust workspace crate and 4,096 distinct fixture files. Half the fixture data lives in a shared tenant layer. The default uses 16 MiB. The large variant uses 2 GiB and needs several GiB of temporary disk space for the import and backup. It checks lazy reads, incremental writes, cache hits, native and shell edits, binary data, permissions, symlinks and receipt replay. After stopping the owner and worker it restores the artifact database to a fresh path, removes the source directories, and starts two workers with two agents. The peer must see the original dependency. The final command masks a corrupted file read with `true` and must return exit 125 with its original root digest.

The recovery drill supports the same four interruption cases in tree mode. It checks the exact root at restart, then verifies one committed append or model continuation after the alarm. All processes run on one machine.

## Shared queue cancellation baseline

Build the [embedded guest](../../qualification/unkernel/embedded/README.md#build-and-exercise) and run from the repository root.

```sh
cargo build --release --locked -p regional-server -p regional-worker -p regional-replica
python3 -B ops/demo/worker_selection.py --backend sqlite
python3 -B ops/demo/worker_selection.py --backend log
```

The [seven cases](worker_selection.py) characterize the behavior at `5bacdbd` on macOS arm64. A passing run means the baseline reproduced, including the cancellation hazard. Each case uses a fresh mounted workspace, temporary credentials and a loopback owner. A relay captures real worker requests and stops each sender before delivering the requests in a chosen order. The drill establishes which outcomes are possible. It does not measure their frequency.

- The authorized controls published one and two writes respectively. A worker granted only a different tenant cancelled a pending run before claim.
- A cancellation issued while the first call was pending still cancelled it after claim. Once a single-call run had completed, the same delayed request left it completed.
- With two calls, the delayed request cancelled the second call both before and after its claim. The first write remained visible. The owner rejected late private results. The drill checks committed bytes, workspace generation, claims, the ready index and replay receipts.

Keep grants and execution profiles consistent on each shared queue. The [worker](../../crates/worker/src/main.rs) currently responds to a blocked call by cancelling the entire run. Workers outside a future selected pool should leave the run untouched.

## Recover a shared workspace on another host

The [two-phase drill](workspace_recovery.py) prepares a compacted SQLite backup and a trusted report on the source. A second installation restores a private copy, checks the edited project, peer, fork and checkpoint, resumes an upload and restarts the owner. Each shell command starts a fresh worker.

Follow the [build and transfer instructions](../../qualification/unkernel/workspace-recovery.md#reproduce). Finish verification within the upload's one-hour lifetime. The [operator guide](../README.md#restore-a-workspace-pair) covers restoring an existing backup outside the synthetic drill.
