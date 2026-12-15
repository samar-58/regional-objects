# Unkernel for durable agents

Local investigation, 12 December 2026. **Use a verified dependency tree and load tools on demand for the next prototype.** Both approaches work with the upstream SDK. The project drill below tests a real package in a disposable Debian guest. The smaller BusyBox measurements isolate kernel and filesystem behavior.

## Execution engine

**13 December update.** The [durable Node drill](durable-node.md) runs the offline project on the embedded worker and a mounted workspace. The [startup comparison](node-startup.md) qualifies verified image blocks for that profile and measures the costs of precompilation, clean templates and single-use prebooted guests. The [mounted edit comparison](workspace-chunks.md) measures artifact reads, staging and storage for a one-byte change in an 8 MiB file. The [offline Python build](durable-python.md) uses the same verified block reader with a multi-file interpreter image and a pinned wheel. The [local Git drill](durable-git.md) checks staged changes after restart. The [packed repository drill](git-packs.md) exercises 1,027 files and the pack size limit. The [Bun drill](durable-bun.md) tests a locked JavaScript dependency and reproducible bundling. The [offline package cache](bun-cache.md) compares frozen guest installs with prepared dependencies. The earlier SDK experiments below provide controls.

**16 December update.** The [isolate decision](preboot.md) keeps one V8 isolate per disposable guest process. It measures end-to-end edits with and without a single-use prebooted BusyBox guest on both authorities.

The Linux drills cover [single-guest resource limits](linux-toolchains.md) and [concurrent publication under memory pressure](linux-neighbors.md) on a local Ubuntu arm64 VM.

The [Rust/V8 host](../../guests/embedded/README.md) runs the pinned BusyBox guest without a Node installation on the worker. It uses the shared shell contract. The [Wasmtime probe](wasmtime_probe.py) runs the same kernel to its first Linux task switch. The separate Debian project and memory experiments below use Node as their host.

## Cold project recovery

The [workspace recovery drill](workspace-recovery.md) moved a compacted SQLite pair from macOS to a fresh Ubuntu VM. It checks the real mounted worker, shared dependency chunks, checkpoints, forks and a pending upload. The earlier SDK experiment below uses an inline tree.

The [project harness](tree.py) ran the same four-file Node project on the SQLite authority and a three-replica log. Each stage starts a new owner with a fresh cache and a [new 64 MiB Debian guest](tree.mjs) on the candidate SDK. The trusted Python driver uses the worker HTTP API and the real offline claims. It stores a generation and SHA-256 root in a single inline file named `tree`. The guest only sees the materialized project, read-only tools and a separately mounted read-only dependency. No guest sees the object credential or artifact directory.

1. All six tests passed. The guest introduced a deliberate regression. The store wrote the 6,628-byte source file and two manifests, 7,083 bytes total. The compact JSON completion command was 268 bytes.
2. A replacement owner loaded the changed root. Five tests passed and the expected file limit test failed. The guest repaired the source and returned exit 1 for the failing test run. The object committed the repair and advanced the generation. All original artifacts were still present, so the repair wrote zero new artifacts.
3. Another fresh guest passed six tests. A final restart recovered generation 2 and the exact original root. The harness then replaced the root manifest with corrupt bytes and verified rejection before mounting.

[Raw results](tree-results.json) separate artifact writes, project reads, deduplication checks, guest dependency reads and compact command size. Command size excludes the transport envelope and replicated SQLite pages. Each stage reads all 11,782 project bytes including manifests. This experiment shows proportional artifact writes for a fixed edit. It does not establish scalable reads or physical replication costs.

Run from the repository root. The toolchain uses the same verified cache as the offline Node project drill. Omit `--offline` on the first run to populate it.

```sh
cargo build --locked -p regional-server -p regional-replica
python3 -B qualification/unkernel/tree.py --offline
python3 -B qualification/unkernel/tree.py --offline --backend log
```

This fixture assumes a trusted single writer, local temporary storage, a fixed file set and at most one directory level. The inline pointer belongs only to this test object. Ordinary file tools could overwrite it. The [mounted workspace](../../crates/worker/README.md#durable-workspaces) stores its root separately and stages changes through the worker.

## Host memory per guest

The earlier 575 MiB peak covered several guest lifetimes and a snapshot in one process. To size a single job, run the first guest through the edit, measure the host process high-water mark and exit. Disabling Unkernel's arm64 JIT reduced median peak RSS by 119 MiB on the offline Node project. The SDK still runs the Linux kernel as WebAssembly.

| Workload | JIT peak RSS | Interpreter peak RSS | JIT elapsed | Interpreter elapsed |
| --- | ---: | ---: | ---: | ---: |
| Debian, Node import, six tests and edit | 362 MiB | 243 MiB | 4,143 ms | 4,834 ms |
| BusyBox sort and file edit | 184.1 MiB | 151.6 MiB | 338 ms | 301 ms |
| BusyBox arithmetic loop | 195.4 MiB | 150.4 MiB | 742 ms | 1,368 ms |

Each value is the median of five fresh processes per mode, alternating the order in successive pairs on an 8 GiB Apple M2 with Node 25.9.0. Guest RAM was 64 MiB throughout. For short commands that fit the deadline, enable the [worker option](../../crates/worker/README.md#offline-guest-and-external-agents) to save memory. Keep the default for CPU-heavy sessions. These samples describe the fixed workload. [Raw observations](memory.json)

The Debian runs used the candidate SDK, prepared dependency and on-demand tools. Timing starts before cold boot and ends after stopping the guest. Peak RSS includes host startup and mounts. Each process verified the dependency, all six tests and the edited file. The interpreter compiled zero guest blocks. To repeat, run the following from the repository root, adding `--offline` once the cache is populated. Omit `--single` to include the separate snapshot, cancellation and repair checks.

```sh
python3 qualification/unkernel/project.py --sdk candidate --memory 64 --prepared --single
python3 qualification/unkernel/project.py --sdk candidate --memory 64 --prepared --single --no-jit
```

In one additional run with two independent Debian processes starting together, the largest sum of sampled RSS values was 617 MiB with the JIT and 457 MiB with the interpreter. Both pairs completed. Sampling via `ps` about every 50 ms can miss peaks and count shared pages twice. A production concurrency limit needs physical memory measurements under sustained load.

The BusyBox runs used the pinned SDK via the actual runner. Timing includes startup and exit. macOS `/usr/bin/time -l` reports maximum resident set size in bytes. Run each input with and without `--no-jit`.

```sh
printf '%s' '{"command":"sort input > output && cat output","files":{"input":"b\na\n"}}' | /usr/bin/time -l guest-shell/bin/guest-shell --no-jit
printf '%s' '{"command":"i=0; while [ $i -lt 12000 ]; do i=$((i+1)); done; echo $i","files":{"input":"b\na\n"}}' | /usr/bin/time -l guest-shell/bin/guest-shell --no-jit
```

## Offline Node project

The [launcher](project.py) verifies the Linux Node archive, SDK tarballs and matching Debian images before extracting them to temporary storage. The [guest drill](project.mjs) runs as uid 1000 without a network device. It copies four files from the real `guest-shell` package into memory, including its lockfile and six [protocol tests](../../guest-shell/test/protocol.test.mjs). The tests run with Linux arm64 Node 25.9.0 and npm 11.12.1. The native control uses the same Node version on macOS. [Project measurements](project-results.json)

1. Boot a cold guest. Run `npm ci --offline --ignore-scripts` with its single archive already in npm's cache, or link `node_modules` to the read-only, pre-extracted package. Import the installed SDK, check its factory and exact version, then pass six tests.
2. Change the quota from 64 to 63 in the guest. Verify the changed source bytes before handing them to the next workspace. Stop the machine.
3. Boot a clean template with an empty workspace, then restore it with the edited source and prepared dependencies. Require exactly the quota test to fail. Repair the source with `sed` and save the verified repair. Start another command and abort it after observing a private overwrite. Discard that workspace.
4. Restore the template again. Check that scratch and workspace markers are absent, both read-only mounts refuse writes, the dependency loads and all six tests pass with the original source. The handoff uses a host memory map. Durable publication, host failure and cross-tenant isolation require separate tests.

### What saved time

On the newer SDK, with 192 MiB of guest RAM and on-demand tools, installing dependencies took 9.14 s. Mounting the same dependency from its verified archive removed that step. The six tests themselves took about 1.6 s in either guest and about 150 ms natively. The test command exercises protocol code. Loading the SDK is a separate assertion in each guest.

| Stage | Offline install | Prepared dependency |
| --- | ---: | ---: |
| Prepare mounts and boot | 279 ms | 289 ms |
| Install | 9,140 ms | Skipped |
| Import and verify dependency | 1,117 ms | 1,355 ms |
| First six tests | 1,655 ms | 1,676 ms |
| **Sum of these stages** | **12,191 ms** | **3,320 ms** |
| First workspace bytes written, including the edit | 17,948,003 | 6,564 |
| Peak host process RSS over the whole drill | 645 MiB | 587 MiB |

These paired observations are `install-192` and `prepared-192` in the results. Each is one run on an Apple M2 with 8 GiB. The sum excludes downloads, archive extraction, host process launch, the guest version probe and later restores. The prepared case assumes the host already has a verified dependency layer. This package has one dependency and needs no install scripts. Projects with native addons, generated files or postinstall steps need a separately qualified build. Key reusable layers by lockfile, platform, Node ABI and build policy.

### Capacity and recovery

- The candidate at 64 MiB with on-demand tools exited 137 during installation. The prepared path completed the full drill at 64 MiB with **575 MiB peak host RSS**. Installation completed at 96, 128 and 192 MiB. Exit 137 alone does not establish the cause. Size the pool using observed host memory under concurrency.
- At 192 MiB, both SDK versions passed with eager and on-demand tools. In the `both-eager-192` and `both-lazy-192` runs, RSS after mount preparation was 223 and 82 MiB respectively. The lazy mount uses the SDK's read-only `nodeFs` on a temporary directory containing only verified Node and npm files. The project stays in `MemoryFs`.
- In the paired 192 MiB candidate runs, restoring the clean in-memory template and completing a shell check took 20–31 ms. The two encoded snapshots were about 24 MiB each. The timer excludes decoding and transport. Cancellation took 56 ms from launching the overwrite command to observing its rejection and verifying the private bytes. This measures a disposable guest, with no worker queue or object commit.
- Stage CPU is process CPU across host threads. `rssMiB` samples the whole process after each stage and `peakRssMiB` uses its high-water mark. Mount `errors` include negative path lookups. Success requires checking the actual exit status, TAP results, dependency and file contents.

### Run the project drill

From the repository root, use Python 3.11+, curl, tar with xz support and Node 25.9.0. The first command downloads about 190 MiB to the system temporary cache. Extraction uses additional temporary space. Use `--cache PATH` to choose the cache. Subsequent commands verify the cached files offline.

```sh
python3 qualification/unkernel/project.py
python3 qualification/unkernel/project.py --offline --tools eager
python3 qualification/unkernel/project.py --offline --sdk candidate
python3 qualification/unkernel/project.py --offline --sdk candidate --prepared
python3 qualification/unkernel/project.py --offline --sdk candidate --prepared --memory 64
```

The default runs both SDKs at 192 MiB. Use `--memory 96` or `--memory 128` for the smaller installation probes. A failed stage exits nonzero. The 64 MiB installation failure is recorded separately in the results.

## What to optimize

1. **Keep a small pool of clean, single-use guests for bursts.** Start the existing isolated process ahead of demand with an empty mount, wait for a successful no-op, supply a workspace once, then terminate the process after the result. Cap both pool size and idle time. Boot on demand when empty. A prepared process cost about 182–185 MiB RSS here. Warming one per idle agent would defeat the density goal. Compare hit rate, wasted boots and end-to-end latency against cold execution before enabling it.
2. **Build on the SDK's filesystem interface.** Use immutable input manifests and a private writable layer per command. Resolve metadata locally and fetch file bytes on demand. Keep the guest offline. A trusted component can serve reads from an authorized immutable root. Publish validated changes only with the object's result. Prove this with a small project before building a general storage engine. [Filesystem interface](https://github.com/pithings/unkernel/blob/3ef745b/js/core/fs.ts)
3. **Keep a clean boot snapshot as an alternative for bursts.** A shared template must predate all tenant data. Validate restored machine identity, entropy, clocks, workspace freshness and resource cleanup before using it for independent sessions. Measure decoding and transport if using an encoded template. The fast restore below uses a live snapshot object and a compiled module in one Node process.

The [existing agent CLI drill](../guest-cli/README.md) already ran the Linux Claude Code binary against an offline synthetic model. With a 512 MiB guest it took 14.3–16.6 seconds for three turns. A fast BusyBox start addresses only a fraction of that workload. The next toolchain test should separate CLI initialization, guest CPU, filesystem requests and model wait time.

## Measurements

Apple M2, 8 GiB, macOS arm64, Node 25.9.0, 64 MiB guest, one command at a time. The pin is `0.3.0-261130-3ef745b`. The candidate is `0.3.0-261211-8c60aa6`, installed in a separate temporary copy. Both passed all 22 guest-shell tests. The candidate requires Node 24.20 or later. Check deployed Node versions and launch flags before changing the pin. [Release changes](https://github.com/pithings/unkernel/compare/3ef745b...8c60aa6) · [Samples](measurements.json)

Each row gives the median of ten samples for sorting two lines, writing the result and reading it back. Each sample uses a new Node process. The runner timer includes process launch, protocol handling and exit. The four SDK timers start **after** Node loads the SDK and after any stated preparation. They include supplying the file, guest execution, stopping the guest and verifying the output. They exclude worker discovery, the object transaction and publication.

| Measurement | Pin | Candidate |
| --- | ---: | ---: |
| Current runner, launch through exit | 282.3 ms | 292.1 ms |
| SDK, cold kernel | 181.1 ms | 152.6 ms |
| SDK, fresh guest using an already compiled module | 123.2 ms | 57.1 ms |
| SDK, restore clean in-memory template | 16.8 ms | 19.3 ms |
| SDK, already booted unused guest | 9.5 ms | 9.8 ms |

Preparing that last guest inside Node took another 174.0 ms on the pin and 145.0 ms on the candidate. Moving it before admission helps when a guest is ready. A package upgrade alone showed no launch-to-exit improvement here. The SDK supports passing a compiled module through `kernel`. Reusing it requires a compatible process or thread lifetime. [Kernel options](https://github.com/pithings/unkernel/blob/3ef745b/js/core/instance.ts#L83-L90)

### Does a long-lived process stay small?

Three fresh processes per configuration each restored the same clean template 40 times. Each guest received a new file, checked that the preceding guest's scratch file and output were absent, wrote both and returned the expected value. All 480 restores passed these checks. RSS samples cover the Node process after each stop, including any threads, runtime caches and unreclaimed memory. They exclude peaks between samples.

| Execution | Pin, highest sampled RSS per run | Candidate, highest sampled RSS per run |
| --- | --- | --- |
| Inline in Node | 698, 688, 701 MiB | 325, 286, 301 MiB |
| New SDK worker thread per restore | 353, 362, 364 MiB | 323, 323, 322 MiB |

The candidate contains an [upstream fix for stopped kernel stacks](https://github.com/pithings/unkernel/commit/f06079e9). The measurements are consistent with better reclamation. They do not isolate that patch or prove a long-term bound. An earlier ad hoc inline loop reached about 760 MiB on the candidate. Recheck under sustained load with an enforced process memory limit. The thread experiment required Node's `--allow-worker` permission solely for the fixed probe. Keep the normal runner's process boundary and restricted permissions.

### What the guest sees

- **Lazy reads work.** Both SDKs mounted 4,096 synthetic filenames through `MemoryFs`. Reading one source file, writing a temporary file and renaming it evaluated just one distinct source callback. Metadata was already resident. This bypassed our [runner's 64-file limit](../../guest-shell/README.md). Remote latency, a writable overlay and large directory walks still need measurement.
- **A live mount can show stale data.** After reading an existing file and looking up a missing file, the host replaced the first and created the second. The next command still saw the old bytes and missing name on both versions. Unmounting and mounting again exposed both edits immediately. A separate check saw both after 1.15 seconds. The SDK documents a one-second metadata cache. Use an immutable input generation per guest. [Mount behavior](https://github.com/pithings/unkernel/blob/8c60aa6/README.md#mount-host-files)
- **Change events need validation.** The probe observed create, write and rename. An open handle retains its original path for change reports after rename. Track file identity and directory moves, check final state, and compare with a full-tree reference in tests. The current runner scans all outputs and recounts the directory tree on each create. These costs belong to our adapter. [MemoryFs implementation](https://github.com/pithings/unkernel/blob/3ef745b/js/core/memfs.ts#L366-L395) · [Runner limits](../../guest-shell/src/limited-fs.mjs)

## When to patch Unkernel

| Evidence to collect | Smallest change worth testing |
| --- | --- |
| Live sessions require immediate host edits and remounting disrupts open files | Add a mount option for metadata cache lifetime or explicit invalidation. Cover negative lookups, writes, renames and open handles. Prefer an upstream patch. |
| Package trees spend most of their time in small 9p requests | Compare the custom file mount with a read-only toolchain image and a private [CowDisk overlay](https://github.com/pithings/unkernel/blob/3ef745b/js/core/block.ts#L350-L365). Stage its 4 KiB blocks privately. A disk flush must never publish the object's workspace. Consider batching only after tracing requests. |
| Repeated startup dominates despite precompilation | Profile kernel boot, initramfs and guest tool initialization separately. Test a minimal pinned offline image with the required binaries installed. The distro's Node and npm shims can download on first use. [Guest tools](https://github.com/pithings/unkernel/blob/8c60aa6/README.md#L555-L565) |
| Guest CPU dominates a real test suite | Profile the emulated arm64 code and JIT with the newer release. Compare against native execution. Reconsider the execution backend if the required workload misses its budget. |

## Reproduce the BusyBox measurements

From `guest-shell/` with the pinned dependency installed, run the [lifecycle harness](../../guest-shell/bench/lifecycle.mjs) and [workspace probes](../../guest-shell/bench/workspace.mjs). Run each restore mode three times in separate processes. The loop stops early above 850 MiB sampled RSS. Only the worker probe uses worker threads.

```sh
node --test --test-concurrency=1 test/*.test.mjs
node bench/lifecycle.mjs
probe() {
  node --experimental-wasm-jspi --disable-warning=ExperimentalWarning \
    --permission --allow-fs-read=. --max-old-space-size=128 --max-semi-space-size=16 "$@"
}
probe bench/workspace.mjs files
probe bench/workspace.mjs inline
probe --allow-worker bench/workspace.mjs worker
```

For the candidate, copy `src/`, `bin/`, `test/` and `bench/` into an empty temporary directory. Run `npm install --ignore-scripts --no-audit --no-fund --no-package-lock unkernel@0.3.0-261211-8c60aa6` there and repeat the commands. The synthetic probes use no model, provider credentials or guest network.
