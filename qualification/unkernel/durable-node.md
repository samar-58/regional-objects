# Durable offline Node qualification

**13 December 2026 · Adopt for local qualification.** Keep BusyBox as the default. On branch `feat/durable-offline-node`, commit `1f8ed3f`, the [drill](durable_node.py) reproduced one project repair and a second project's build through the HTTP owner and embedded worker. Both [SQLite](durable-node-sqlite.json) and the [three-replica log](durable-node-log.json) passed on one Apple M2 with 8 GiB of RAM and macOS 26.0.1. Both used local SQLite artifacts. Deployment hardware, cross-machine storage recovery and concurrent tenants remain unqualified.

## What ran

The [SDK control](durable-node-control.json) used Node v25.9.0 on the host and inside Linux, the pinned Unkernel SDK, 192 MiB guest RAM, guest JIT and prepared dependencies. All six protocol tests passed. After an edit, only the file-limit test failed. Repair restored all six passes. Its in-memory mount, lazy host tool reads and template restores have a different lifetime from the worker measurements.

The embedded host already bundled the kernel and SDK. The new [manifest](embedded/src/node-toolchain.json) pins the Debian EROFS image, Linux arm64 GNU Node v25.9.0 executable, module ABI 141, kernel, SDK core, lockfile, archive integrity, preparation policy and initial dependency root. The [worker](../../crates/worker/src/guest.rs) fingerprints the executable containing that manifest, the profile selection and engine and isolation settings. The [child](embedded/src/toolchain.rs) verifies the actual image buffers before accepting input, then the [adapter](embedded/src/sdk.mjs) exposes the read-only disk and executable to Linux. No host directory is mounted. The authorized workspace root and generation separately pin the live project, including edits to its dependencies.

The [preparation step](node_toolchain.py) verifies downloads outside the worker. The drill verifies the lock and tarball, imports the dependency as a tenant layer and checks its digest. It removes the source and dependency staging directories before starting the worker. The only skipped file is `unkernel/dist/unkernel.wasm` (12,692,003 bytes). Its digest matches the bundled kernel and exceeds the 8 MiB workspace file limit. The guest can import the SDK and verify its factory and version. Launching nested kernels from that package, arbitrary npm installs, lifecycle scripts, native addons and unrestricted symlinks are outside this qualification.

- Each command runs as uid 1000 in a fresh guest with writable `/work`, disposable `/tmp`, no network device and a read-only tool mount. The drill checks every normal call's generation and pinned diff, including the expected nonzero exit. Changing the limit from 64 to 63 stored 7,363 bytes. Repairing it restored the original digest and stored zero new bytes.
- After killing the worker and owner, the drill moves the toolchain and starts fresh processes. It checks both ledgers, the repaired project root and the bytes of the generated file. The [executable build script](fixtures/build.mjs) reproduces its artifact. A private edit to one project's dependency leaves the peer's original package usable.
- The [loopback relay](../../ops/demo/guest_recovery.py) holds real staged publications. Cancellation, a corrupt unpublished blob and same-size changes to either image leave the visible files unchanged. A killed worker's Node append publishes exactly once on attempt two after the real 35-second lease. A BusyBox attempt cannot resume under the Node profile. Replaying all three late results changes no state. No guest remains after recovery.

## Reproduce

Use Python 3.11+, a Unix host, Rust 1.100.0 and Node 25.9.0 for the control and build inputs. Run from the repository root. Allow space for the two release builds, cached downloads and temporary copies of the images. The first build fetches V8. The preparation command takes a new directory and accepts `--offline` if the download cache is already populated.

```sh
export RUSTUP_TOOLCHAIN=1.100.0
npm ci --ignore-scripts --prefix guest-shell
cargo build --release --locked --manifest-path qualification/unkernel/embedded/Cargo.toml
cargo build --release --locked -p regional-server -p regional-worker -p regional-replica
work=$(mktemp -d)
python3 -B qualification/unkernel/node_toolchain.py "$work/tools"
python3 -B qualification/unkernel/project.py --offline --sdk pin --prepared --memory 192 > "$work/control.json"
python3 -B qualification/unkernel/durable_node.py "$work/tools" > "$work/sqlite.json"
python3 -B qualification/unkernel/durable_node.py "$work/tools" --backend log > "$work/log.json"
```

The worker needs the embedded executable and its [Deno extension sources](embedded/README.md#execution-boundary), the two image files, authorized artifact storage and owner access. Only the import harness needs the fixture and npm archive. No provider account or online package install is needed during execution. The drill makes private copies for fault injection. It uses a 768 MiB sampled macOS RSS guard with the pure-computation sandbox. On other hosts the drill does not enable the macOS guard or sample RSS. Keep those runs on trusted, isolated machines.

## Measurements

Rust 1.100.0 release builds used V8's tiered Wasm compiler, arm64 JIT and the existing 20 s guest and 30 s supervisor deadlines. Each latency cell reports median / nearest-rank p95 in milliseconds for two successful six-test runs, from submission to observed completion. The p95 is simply the larger sample. A cold worker starts with an empty artifact cache. A warm worker has run earlier calls. Every guest is a new process.

| Owner | Cold worker (ms) | Warm worker (ms) | Peak guest RSS (MiB) | Peak worker + guest RSS (MiB) | Idle worker RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 3,769.5 / 3,802 | 3,663 / 3,776 | 507.28 | 529.11 | 13.53 |
| Replicated log | 3,786 / 3,821 | 3,695 / 3,719 | 507.58 | 526.16 | 17.27 |

RSS peaks cover the instrumented calls. Sampling approximately every 75 ms can miss peaks, count shared pages twice and add a polling delay to wall time. Totals exclude the owner, replicas and harness. The JSON records admission, queue time, claim, execution and publication separately. A loopback relay times owner calls. The worker records spawn time and the supervised interval. Across the 16 recorded calls per backend, completed staging records account for 6,737,745 logical bytes read, 9,351 new bytes stored and 58 cache hits. Imports, interrupted attempts and recovery are separate.

For the four successful test commands on SQLite, median startup through verified profile loading took 651.5 ms. Synchronous Wasm compilation took 11 ms. The SDK returned a kernel after another 24 ms. The first workspace request arrived 293.5 ms from the start of the JavaScript runner. This overlaps the 2,484.5 ms command interval, which includes waiting for the guest to be ready. Do not add the first-request time to the other stages.

**Next experiment.** The child eagerly verifies about 197 MiB of image bytes, while the test command reads about 38 MiB from the Node mount. Compare that baseline with an immutable verified image shared across disposable children. Measure initialization, first workspace access, RSS and physical footprint again. Require identical file, recovery and tamper checks before adoption. Keep concurrency at one for this drill.

**Rollback.** Drain outstanding calls and remove `node_toolchain` to select BusyBox again. Keep the previous executable and matching images available for already pinned attempts. This profile adds no storage format. Restore the authority and artifact database together if restoring data.
