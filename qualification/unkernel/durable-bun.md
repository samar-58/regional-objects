# Offline Bun tests and bundling

**13 December 2026 · Use for local experiments.** The [Bun drill](durable_bun.py) at `53c118e` on `feat/offline-bun` runs Linux arm64 Bun 1.3.1 in a fresh Debian guest per command. BusyBox stays the default. Bun, Node and Python use a shared [profile definition](../../crates/profiles/src/lib.rs). Each profile has its own manifest and execution identity. A worker accepts one profile for its granted tenants.

## Inputs

The [manifest](embedded/src/bun-toolchain.json) binds the SDK, kernel, Debian disk, Bun archive and executable, guest RAM, [Bun lockfile](fixtures/bun/bun.lock), dependency integrity and layer digest. Host Bun 1.3.1 produced the lock with `bun install --lockfile-only --ignore-scripts`. [Preparation](bun_toolchain.py) checks the pinned npm archives and extracts only the Linux executable from the runtime package. The guest sees a read-only `/opt/tool/bin/bun`. The worker verifies whole images and rechecks each 128 KiB block it sends.

The drill imports the verified `is-number@7.0.0` tarball as a shared tenant layer under `node_modules` and checks the exact root before launching either project. It imports all four package files, runs no lifecycle scripts and needs no registry or credentials inside the guest. This tests a prepared JavaScript package. It does not qualify in-guest installs, native addons, package symlinks, workspaces, networked scripts or arbitrary Bun projects.

## Checks

- The [fixture](fixtures/bun/label.js) accepts nonnegative numbers. The [four tests](fixtures/bun/label.test.js) run with `bun test`. Changing the lower bound from inclusive to exclusive fails only the zero case. Repair restores the original root. The harness checks the named outcomes, pass and fail counts, exit status, operation replay, generation and pinned changes.
- The guest runs as uid 1000 with no network device. The probe verifies the runtime version, module resolution, a read-only executable and fresh scratch space. The build bundles [main.js](fixtures/bun/main.js) for Bun. Running the bundle prints `count 0`. After moving the tools and restarting the owner and worker with empty caches, all tests still pass. Rebuilding reproduces the exact bytes and root.
- Replacing the original dependency in one project leaves its existing bundle executable. The peer rebuilds with the original dependency and reaches the same digest. A cancelled command, corrupt staged artifact and equal-size changes to either image leave visible files unchanged.
- Killing a worker after a private append and restarting the owner produces a single published line on attempt two. The original Bun worker cancelled an interrupted BusyBox call. With [worker routing](worker-selection.md), the Bun worker leaves that retry pending and the drill cancels it through the client API. All three late results are rejected. No guest remains after recovery.

## Local results

The [SQLite](durable-bun-sqlite.json) and [three-replica log](durable-bun-log.json) reports match on the 16 instrumented calls' roots, diffs, exit codes and staging counters. Bundle SHA-256 was `30a9c777a0618f0e21e45335e7f1aedf9d3641bbc16d266432db88609beaea22`. Both runs used local SQLite artifacts on an 8 GiB Apple M2 with macOS 26.0.1. The log ran first. Rust 1.100.0 release builds used tiered Wasm, arm64 JIT, 192 MiB guest RAM and the macOS sandbox with a 768 MiB sampled child RSS guard. Node's six tests passed with both verified blocks and eager loading on these binaries. Python's three tests and archive build passed too.

| Owner | Cold tests, median / p95 (ms) | Warm tests, median / p95 (ms) | Peak guest RSS (MiB) | Peak worker + guest RSS (MiB) | Idle worker RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 1,523 / 1,534 | 1,170 / 1,305 | 253.09 | 268.27 | 13.00 |
| Replicated log | 1,570 / 1,606 | 963.5 / 1,099 | 265.62 | 283.09 | 13.70 |

Each latency cell covers two successful test commands from submission to observed completion. Nearest-rank p95 is the larger value. Cold workers indexed 175,265,536 bytes. Warm workers reused those indexes. The JSON separates admission, queue, claim, preparation, spawn, startup, compilation, boot, command and publication. RSS sampling every 75 ms can miss peaks and count shared pages twice. Totals exclude the owner, replicas and harness.

On each backend the recorded calls read 24,793 logical workspace bytes, stored 7,265 new bytes and had 57 cache hits. The repair and cold rebuild stored zero new bytes. Imports, interrupted calls and recovery are separate. These small samples establish fixture behavior on one machine. Repeat on deployment hardware before setting latency or memory budgets.

## Reproduce

Use a trusted Unix host with Python 3.11+, Rust 1.100.0, `curl`, `tar` and Node 24.6+ for the SDK build inputs. Run from the repository root. Use the existing npm lockfile for the embedded SDK. The Bun workload has a separate lockfile. The first builds download dependencies including V8.

```sh
export RUSTUP_TOOLCHAIN=1.100.0
npm ci --ignore-scripts --prefix guest-shell
cargo build --release --locked --manifest-path qualification/unkernel/embedded/Cargo.toml
cargo build --release --locked -p regional-server -p regional-worker -p regional-replica
work=$(mktemp -d)
python3 -B qualification/unkernel/bun_toolchain.py "$work/tools"
python3 -B qualification/unkernel/durable_bun.py "$work/tools" > "$work/sqlite.json"
python3 -B qualification/unkernel/durable_bun.py "$work/tools" --backend log > "$work/log.json"
```

Preparation accepts `--offline` with a verified cache and always requires an unused destination. The drills make private copies of the images for fault injection. Allow about one minute per backend including lease expiry. The worker needs only the two pinned images, the matching [embedded host and extension sources](embedded/README.md#execution-boundary), authorized workspace storage and owner access.

## Rollout

Follow the [worker configuration](../../crates/worker/README.md#offline-guest-and-external-agents). Keep the 20-second guest and 30-second supervisor deadlines. Qualify Linux isolation, deployment memory and concurrency separately before offering this profile to untrusted users. Drain active claims before changing the worker, guest or profile. For rollback remove `bun_toolchain` and deploy the previous compatible binaries. No storage format changed. A matching Bun profile is required to execute the project again.
