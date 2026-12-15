# Running Unkernel in Rust

**Decision, 12 December 2026.** Use embedded V8 for the next offline backend. Keep Node available as the default. The supervised Rust executable boots the pinned Linux guest and runs the shared BusyBox shell protocol without Node on the execution host. Wasmtime remains a research path if a native host becomes worth maintaining.

## Execution boundary

The worker starts one disposable Rust process with an empty environment. [Rust](src/main.rs) starts a single-threaded Tokio event loop, embeds V8 through `deno_core` and compiles the bundled Wasm bytes with `v8::WasmModuleObject::compile`. The binary contains the kernel, the SDK core and a fixed list of JS modules. The default build captures a V8 startup snapshot holding the pinned Deno web extensions, static web globals and the parsed, linked SDK module. Each child evaluates the SDK only after it sets up its own clock and entropy source, so no time origin or random state comes from the build. The executable needs no Cargo source tree at runtime. The [Railway image](../../ops/railway/Dockerfile) runs a smoke test in the final image. Snapshots require a native build. Use `--no-default-features` to cross-compile or to build the source-startup control. That build loads the extension JavaScript from absolute Cargo paths during trusted initialization, so include those sources at the same paths when moving it. No Deno CLI, Node runtime, disk-backed module loader or network extension is installed in this host.

The [bootstrap](src/bootstrap.js) provides text decoding, clocks, timers, streams, entropy and event-loop yielding. The [SDK adapter](src/sdk.mjs) supplies the compiled module to the pinned SDK's internal `createKernelOn` entry point. The SDK handles Linux scheduling, devices, the command channel and the filesystem bridge. Both hosts use the same [runner](../../guest-shell/src/runner.mjs), [bounded filesystem](../../guest-shell/src/limited-fs.mjs) and [request validation](../../guest-shell/src/protocol.mjs). Guest arm64 JIT can be disabled independently of Wasm compilation.

The worker retains the JSON pipe, cancellation checks, parent deadline, Unix CPU limit and attempt fencing. SQLite holds no guest or V8 state. A fatal V8 error or runaway computation can be handled by terminating the child. The V8 heap limit is 128 MiB. Total resident memory also includes Wasm, generated code, mapped files and other native allocations. Production deployments need independent OS-level memory, filesystem, network and process controls before running untrusted tenants.

## Build and exercise

For Debian, follow the [Bun](../../qualification/unkernel/durable-bun.md), [Python](../../qualification/unkernel/durable-python.md) or [Node](../../qualification/unkernel/durable-node.md) drill. See the [Node startup comparison](../../qualification/unkernel/node-startup.md) for image read measurements. The worker builds a verified index of the two external images. The child checks the selected [profile manifest](../../crates/profiles/src/lib.rs), kernel and SDK before entering isolation. After isolation, only the existing pipe supplies bounded binary replies to image requests. Each block is verified by the worker. The Node-only eager control loads and verifies complete images in the child before isolation. The BusyBox commands below require neither image.

From the repository root, use the npm lockfile to populate build inputs. The separate Cargo workspace keeps V8 out of ordinary builds. The [Linux CI job](../../.github/workflows/rust.yml) builds the release guest with `require-linux-sandbox`, runs its Rust tests and exercises the shared shell contract with that binary. Tested on Apple silicon with Rust 1.100.0. The V8 crate downloads its platform-specific static library during the build.

```sh
npm ci --ignore-scripts --prefix guest-shell
cargo +1.100.0 build --release --locked --manifest-path guests/embedded/Cargo.toml
guest="$PWD/guests/embedded/target/release/regional-embedded-guest"
printf '%s' '{"command":"sort input > output && cat output","files":{"input":"b\na\n"}}' | "$guest"
REGIONAL_TEST_GUEST_BIN="$guest" npm test --prefix guest-shell
cargo build --locked -p regional-server -p regional-worker -p regional-replica --features regional-worker/scripted-model
python3 -B ops/demo/guest_recovery.py --embedded-v8 "$guest"
python3 -B ops/demo/guest_recovery.py --embedded-v8 "$guest" --backend log
npm ci --ignore-scripts --prefix integrations/mcp
python3 -B ops/demo/external_agent.py --embedded-v8 "$guest"
```

The MCP client and JS test harness use Node. Run the MCP demo separately from `cargo test --workspace --all-features`. The demo rebuilds the default worker at the same path used by the process tests, which need the HTTP model feature.

The worker needs only the built executable for the embedded guest. Point [the worker config](../../crates/worker/README.md#offline-guest-and-external-agents) at a trusted read-only copy. The deployment digest covers the whole executable, the guest JIT setting and the Wasm compiler profile. Drain outstanding claims before a rebuild or engine change. Requalify after SDK updates because the bundled chunk and its exports are private implementation details. Review the bundled Linux, SDK and V8 distribution obligations before shipping the binary.

## Chromium profile

The `chromium` profile is experimental. Keep browser verification disabled until an isolated guest on the intended pool has returned all three captures and the expected diagnostics within the execution budget. A worker can verify an image's integrity before claiming work. Rendering also depends on the selected binaries, guest kernel and deployment limits.

On a trusted preparation machine, stage reviewed Linux arm64 files in a directory outside the project. Include `bin/node`, `bin/chromium`, shared libraries in `lib` and optional assets in `share`. Use regular files. The [offline packer](../../ops/prepare_chromium_profile.py) adds the repository's [launcher](../../profiles/chromium/bin/preview) and [capture script](../../profiles/chromium/preview.mjs) and rejects links and replacements for these files.

Place the pinned `debian.erofs` in an output directory, then run the following command from the repository root with Python 3.11 or later.

```sh
python3 -B ops/prepare_chromium_profile.py /reviewed/browser /opt/regional/chromium
```

The packer checks the [bundled Debian digest](../../profiles/chromium/toolchain.json), writes a new `chromium.img` and prints an `execution_profile` object. Merge it into the [guest configuration](../../crates/worker/README.md#offline-guest-and-external-agents) alongside the embedded executable, tenant grants and workspace storage. Retain the reviewed SHA-256 and size when moving the image to another host. Only the absolute directory changes on relocation. Keep the worker and guest binaries in sync, then route the dedicated preview agent to a `chromium` pool.

The image has a 1 MiB padded UTF-8 JSON index of relative path and length pairs followed by regular file data, with a total limit of 512 MiB. The worker hashes both images at startup and checks every block it sends. Each fresh guest sees a read-only `/opt/tool` mount, a writable fork at `/work` and 512 MiB of Linux memory. Changing the runtime pin changes the deployment fingerprint. Drain outstanding claims before rotating the profile.

### Local browser image

Node controls headless Chromium through the Chrome DevTools Protocol over private pipes inside the guest. The harness creates a fresh browser context at each width, pauses new targets for interception, serves local GET requests from the pinned static tree and blocks downloads and service workers. It inspects layout in a separate JavaScript world and records console errors and exceptions. The guest has no external network device. Chromium runs without a nested browser sandbox, so this launcher must stay inside the isolated guest.

On 15 December 2026 the previous Playwright-based image repeatedly reached the 30-second guest CPU limit on an Apple silicon host in Low Power Mode. Importing the library alone consumed about 24 seconds of guest CPU in a diagnostic run. The direct driver keeps the 25-second command deadline, 30-second supervisor deadline and 30-second CPU limit. See the [React DOM results](../../qualification/unkernel/react-verification.md) for end-to-end timings and image hashes. The same host ran both backend configurations using the embedded release guest and a 1,100 MiB RSS guard.

To reproduce the image, verify each input before unpacking regular files into a clean tool directory. Use the following layout.

- Place the pinned Linux arm64 Node v25.9.0 executable in `bin/node`. Use the same Debian disk as the [offline Node profile](../../profiles/node/toolchain.json).
- Verify the arm64 pack SHA-256 `30000a9cf258b2d933cb2a319325d8625281be2bbf97b239445e5119310a5956`, then Brotli-decompress its four members. Place `chromium` in `bin/`. Unpack `al2023.tar` at the root, `swiftshader.tar` in `lib/` and `fonts.tar` in `share/`. [Chromium v158.0.1 arm64 pack](https://github.com/Sparticuz/chromium/releases/download/v158.0.1/chromium-v158.0.1-pack.arm64.tar)
- Replace `share/fonts.conf` with the following UTF-8 bytes, omitting the trailing newline. `<fontconfig><dir>/opt/tool/share/fonts</dir><cachedir>/tmp/fonts-cache</cachedir></fontconfig>`

The qualified direct Chromium image is 355,899,972 bytes with SHA-256 `daa52f1d1b580d80a29a5aca1a27220dc57f2269c5e2e203c399c41335e6d0d7`. Prepare it without a `node_modules` directory. Requalify whenever the harness, guest, image or resource budget changes.

## Wasmtime compatibility

Run the [probe](../../qualification/unkernel/wasmtime_probe.py) from the repository root with `uv run --no-project --with wasmtime==51.0.0 python qualification/unkernel/wasmtime_probe.py`. It uses the Python binding to the native Wasmtime engine as a small test host. It never grants a host directory or invokes a system shell.

The [trace](../../qualification/unkernel/wasmtime-results.json) records one memory import, 13 WASI Preview 1 calls and 70 Unkernel-specific imports. The probe implements just the early boot calls, supplies a 64 MiB memory and exposes the bundled initrd via a synthetic descriptor. Unimplemented imports trap on use. The kernel enters `_start`, reads its initrd, writes the console and reaches `wasm_switch_to`. The probe deliberately traps there. This demonstrates kernel startup, leaving userspace and shell execution unverified on Wasmtime.

The SDK wraps `wasm_switch_to`, `wasm_snapshot_point`, `poll_oneoff`, `sched_yield` and `proc_exit` in `WebAssembly.Suspending`. It enters `_start` or `kw_resume` and `ret_from_fork` via `WebAssembly.promising`. When switching tasks it parks one continuation by task ID and starts or resumes the next on the same kernel instance. An ordinary synchronous import returning an integer would resume the wrong task. A native port needs equivalent independently resumable kernel stacks sharing memory, wakeups, the vsock command transport and the filesystem bridge. A useful first gate is to alternate two real Linux tasks on one instance, then run a timer-driven shell command and edit a mounted file. Turning off the guest JIT only removes the need to translate arm64 blocks dynamically.

## Local validation and cold starts

The release host passed the same 23 shell tests as Node. The [recovery drill](../../ops/demo/guest_recovery.py) passed all four crash windows on both SQLite and the three-replica log. The [external MCP demo](../../ops/demo/external_agent.py) passed with both hosts. The worker treats a signal or unexpected runner exit as an interruption eligible for recovery. Runner exits 2 and 3 report a rejection. A shell's own nonzero exit travels inside a normal JSON reply and may include valid file edits.

Run `python3 -B qualification/unkernel/engines.py --count 7` from the repository root on macOS with Python 3.11+ and Node on PATH. The [harness](../../qualification/unkernel/engines.py) alternates host order, validates each response and captures process wall time and peak RSS with macOS `/usr/bin/time -l`. The [56 samples](../../qualification/unkernel/engine-results.json) used an 8 GiB Apple M2, Node v25.9.0, Unkernel 0.3.0-261130-3ef745b and a 64 MiB guest. Each cell is the median of seven fresh processes. JIT here refers to the guest arm64 translator.

| BusyBox workload | JIT | Node time | Rust/V8 time | Node peak RSS | Rust/V8 peak RSS |
| --- | --- | ---: | ---: | ---: | ---: |
| Sort two lines and write a file | On | 277.9 ms | 212.2 ms | 183.3 MiB | 164.9 MiB |
| Sort two lines and write a file | Off | 278.7 ms | 215.1 ms | 150.5 MiB | 131.6 MiB |
| 12,000 shell increments | On | 679.3 ms | 697.8 ms | 196.0 MiB | 170.7 MiB |
| 12,000 shell increments | Off | 1,259.4 ms | 1,299.8 ms | 150.2 MiB | 130.9 MiB |

With JIT enabled, the embedded host cut median cold file-edit time by 24% and peak RSS by 10%. The arithmetic loop took about 3% longer. Keep JIT enabled for mixed workloads. Even with JIT disabled the embedded medians exceeded 128 MiB RSS. These small, single-process tests exclude worker discovery and durable publication. Measure concurrent workloads and repository-scale commands on the deployment OS before setting admission limits.

### Startup snapshot

The [comparison](../../qualification/unkernel/startup_snapshot.py) alternated the default build with a `--no-default-features` control at `06cdde3`. Each sample was a fresh sandboxed process with a 64 MiB guest, arm64 JIT on, on the same 8 GiB M2 in Low Power Mode. A request rejected during validation loads all JavaScript without starting the kernel. The edit is the sort command above. Each cell is the median of 15 samples. [Raw results](../../qualification/unkernel/startup-snapshot.json)

| Workload | Wasm | Source time | Snapshot time | Source peak RSS | Snapshot peak RSS |
| --- | --- | ---: | ---: | ---: | ---: |
| Rejected request | Tiered | 51.3 ms | 18.5 ms | 34.3 MiB | 24.5 MiB |
| Rejected request | Baseline | 54.5 ms | 19.4 ms | 34.3 MiB | 25.0 MiB |
| Sort two lines and write a file | Tiered | 401.4 ms | 368.0 ms | 167.0 MiB | 166.9 MiB |
| Sort two lines and write a file | Baseline | 406.1 ms | 371.0 ms | 101.7 MiB | 99.9 MiB |

The snapshot removes about 33 ms of JavaScript setup from every guest. Kernel compilation and Linux boot dominate the remaining time. To remove that from the request path, see [single-use preboot](../../crates/worker/README.md#single-use-busybox-preboot).

## Mounted workspace memory

Run `python3 -B qualification/unkernel/mounted_memory.py --count 5` on macOS with Python 3.11+ and the binaries built above. The [harness](../../qualification/unkernel/mounted_memory.py) imports a workspace and submits ordered calls through the HTTP owner and a single worker. It validates command output, completion and a single attempt for every call. Each guest is a fresh process. The worker and its artifact cache persist within each profile. File copies use `cp` followed by `cmp` against the source in the same mount.

The default profile lets V8 promote hot Wasm functions to optimized code. The optional `--wasm-baseline-only` profile uses Liftoff throughout, sets `--optimize-for-size` and limits V8 semi-spaces to 1 MiB. Both profiles use the same 64 MiB Linux guest, arm64 JIT, 128 MiB V8 heap limit and worker deadlines. The V8 heap limit covers only part of process RSS. For the worker configuration use [these settings](../../crates/worker/README.md#offline-guest-and-external-agents).

The harness wraps the guest with macOS `/usr/bin/time -l` to capture peak RSS and wall time from launch through exit, including filesystem requests. Worker RSS is sampled separately with `ps` at roughly 50 ms intervals during each call. This can miss brief worker peaks. The elapsed times exclude discovery and final owner publication. The memory figures describe one concurrent guest on this machine. OS enforcement and concurrent admission limits require separate qualification.

[Recorded run](../../qualification/unkernel/mounted-memory-results.json) on Apple silicon with a release guest and debug worker. Each cell is the median of five calls. The tiered profile ran first.

| Mounted workload | Tiered peak RSS | Baseline peak RSS | Tiered time | Baseline time |
| --- | ---: | ---: | ---: | ---: |
| Sort 11 bytes into a file and read it | 167.02 MiB | 101.56 MiB | 390 ms | 390 ms |
| Copy and compare 1 MiB | 178.00 MiB | 106.34 MiB | 650 ms | 690 ms |
| Copy and compare 8 MiB | 196.83 MiB | 124.64 MiB | 2,400 ms | 2,660 ms |
| 12,000 shell increments | 173.94 MiB | 105.06 MiB | 1,200 ms | 3,030 ms |

The largest baseline guest reached 124.78 MiB across 20 calls. Sampled worker peaks were 89.27 MiB with tiered guests and 84.27 MiB with baseline guests. Worker RSS after the last command was 89.19 and 84.19 MiB respectively. A stopped guest releases its process memory while the worker retains its allocator and bounded artifact cache. The 128 MiB target applies to the guest process alone. Use tiered compilation for CPU-heavy commands and check deadlines before selecting the smaller profile.

To exercise worker and owner loss under this profile, run `python3 -B ops/demo/guest_recovery.py --tree --wasm-baseline-only --embedded-v8 "$guest"` with the guest path set as above. Add `--backend log` for the three-replica owner.

## macOS isolation and concurrency

The [optional worker policy](../../crates/worker/README.md#macos-guest-isolation) runs the trusted executable with an empty environment. It initializes V8 and the fixed module loader before entering the named macOS `pure-computation` sandbox. The runner reads its first command and loads the shell modules only after the policy succeeds. The sandbox permits communication over inherited pipes. The worker handles artifacts and publication separately. A native test in a fresh process exercises the same policy and requires permission errors for opening a host file, creating a host file, connecting to a local listener, binding a listener and starting another process.

Run on macOS with the release guest, debug worker, server and replica binaries from the build instructions above.

```sh
cargo +1.100.0 test --release --locked --manifest-path guests/embedded/Cargo.toml
python3 -B qualification/unkernel/isolated_density.py
python3 -B ops/demo/guest_recovery.py --tree --macos-isolation --embedded-v8 "$guest"
python3 -B ops/demo/guest_recovery.py --tree --macos-isolation --embedded-v8 "$guest" --backend log
```

The [density harness](../../qualification/unkernel/isolated_density.py) runs one low-memory worker with four slots, a 128 MiB per-guest RSS guard and separate tenant workspaces. Each command copies and compares 1 MiB and returns its own tenant marker. The drill requires all requested guests to overlap, one attempt per call and zero child processes after publication. A final worker with a 16 MiB budget must reject the command with exit 125 and preserve the original root digest.

[Local observations](../../qualification/unkernel/isolated-density-results.json) from one pass on Apple silicon, in increasing concurrency order with a warm worker. The harness samples Darwin’s resident size and physical footprint approximately every 25 ms. Each peak is the largest sampled simultaneous sum across the worker and its direct children. RSS can include shared pages in multiple processes. Physical footprint uses macOS memory accounting. Both omit the owner and measurement process.

| Concurrent guests | Peak RSS | Peak physical footprint | Worker footprint after completion |
| ---: | ---: | ---: | ---: |
| 1 | 131.72 MiB | 87.05 MiB | 13.30 MiB |
| 2 | 239.81 MiB | 164.69 MiB | 15.89 MiB |
| 4 | 458.44 MiB | 322.61 MiB | 22.36 MiB |

The largest individual guest sample was 106.47 MiB. The supervisor samples RSS and can miss transient peaks. The macOS API is deprecated. Repeat qualification on the deployment host before setting admission limits.


## Linux isolation

The [Linux developer profile drill](../../qualification/unkernel/linux-toolchains.md) measures cold and warm Node, Python and Bun workloads, memory pressure and task limits under the same worker policy.

Run as an unprivileged user on a Linux host with a systemd user manager, delegated cgroup v2 CPU, memory and task controllers, swap accounting, `close_range` with `CLOSE_RANGE_CLOEXEC` and synchronized seccomp filters. Build the release guest as above. Run each drill from the repository root in its own fresh scope. The script moves only its own process into a supervisor subgroup before enabling the controllers.

```sh
cargo build --locked -p regional-worker -p regional-server -p regional-replica
cargo +1.100.0 test --release --locked --manifest-path guests/embedded/Cargo.toml
systemd-run --user --scope -p Delegate=yes python3 -B qualification/unkernel/linux_isolation.py
systemd-run --user --scope -p Delegate=yes python3 -B qualification/unkernel/linux_isolation.py --recovery sqlite
systemd-run --user --scope -p Delegate=yes python3 -B qualification/unkernel/linux_isolation.py --recovery log
```

The [native test](src/isolation.rs) checks host file access, TCP connections, listeners and subprocess creation before and after installing the [filter](src/linux.rs). It also checks an existing thread and an attempt to re-enable process dumps. The [worker drill](../../qualification/unkernel/linux_isolation.py) runs the [Linux policy](../../crates/worker/README.md#linux-guest-isolation) against a real mounted workspace.

On Ubuntu 24.04.5 LTS arm64, kernel 6.8.0-147-generic, the native test and all three drills passed in a four-vCPU VM.

- A 128 MiB, 32-task guest wrote and reread a file. The drill observed the configured controls, seccomp filter mode and no-new-privileges flag on the running guest.
- At 16 MiB the kernel killed the guest for memory pressure. A separate one-task limit blocked thread creation. Both returned exit 125 on the first attempt. A fresh worker read the original file.
- Killing only the worker cleared the guest cgroup within two seconds and left the workspace unchanged.
- SQLite and replicated-log owners recovered across lost claim replies, private edits and lost publication replies. Each append and model continuation appeared once.

V8 can log a denied scheduling query on stderr. The tested workloads completed with the query blocked. The filter still permits executable memory for V8. These checks cover one arm64 development VM. Repeat them on the target host, including x86-64 if applicable, and qualify sustained multi-tenant pressure, aggregate resource budgets and the worker’s workspace protocol before accepting untrusted workloads.
