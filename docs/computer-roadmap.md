# Regional Objects computer roadmap and agent handoff

## Current priority · 17 December 2026

Launch Regional Objects as a standalone open-source runtime first. **Ferry is on hold until the runtime ships.** Defer Ferry integration and the [interactive browser proposal](browser-verification-plan.md). Preserve existing APIs and tests.

The first release should let a developer build from source, recover an acknowledged command after a restart and run a custom Rust object locally without a cloud account.

### Open-source release checklist

- [x] Apply the [MIT License](../LICENSE) to original code and document [third-party redistribution requirements](../THIRD_PARTY.md). Keep prebuilt guest binaries and images private until the corresponding source and notices are ready.
- [x] Scan the source and reachable history, remove personal paths from current results and add [security checks](../.github/workflows/security.yml), [contribution instructions](../CONTRIBUTING.md) and [private reporting guidance](../SECURITY.md).
- [ ] Review the [remaining publication checks](launch-readiness.md#before-opening-the-source), including author metadata and historical paths. Rerun scans on the final refs and confirm GitHub private reporting is available when opening the repository.
- [ ] Pin a release candidate and verify the [local demo](../ops/demo/README.md), [custom object example](../examples/scheduled-job/README.md) and [CI checks](../.github/workflows/rust.yml) from a clean checkout. Distinguish the default runtime from optional guest and storage integrations in the release notes.
- [ ] Publish the reviewed source and a tagged release with setup instructions, tested platforms, known limits and recovery guidance. Repeat the quickstart from the public tag.

Track shared hosting, tenant isolation under load, long endurance runs and cross-host failover in the [service beta plan](beta.md). Keep availability and capacity claims limited to measured results. These tests can proceed independently of the source release.

## Durable computer roadmap

13 December 2026 · Baseline `aefb76d` on `main` · Scope limited to this repository

**Start here.** Give a named Regional Object a durable Linux workspace where an agent can run a project's tests, repair a failure, fork a working copy and recover on another worker. An idle project should require no running guest.

**Project verification.** Keep project execution inside the runtime's isolated workers. If a check needs an unavailable toolchain, dependency or browser, report it as unsupported. Never count a skipped check as a pass.

- Milestones 1 and 2 cover the [offline Node drill](../qualification/unkernel/durable-node.md) and [verified image measurements](../qualification/unkernel/node-startup.md).
- Milestone 3 covers [incremental edits](../qualification/unkernel/workspace-chunks.md), [recovery on a fresh Linux VM](../qualification/unkernel/workspace-recovery.md) and [storage inventory](../qualification/unkernel/workspace-gc.md). Keep live deletion disabled. Independent physical host recovery remains open.
- Milestone 4 covers [Python](../qualification/unkernel/durable-python.md), [local Git](../qualification/unkernel/durable-git.md), [Bun](../qualification/unkernel/durable-bun.md), [frozen installs](../qualification/unkernel/bun-cache.md), [packed Git repositories](../qualification/unkernel/git-packs.md), [Linux resource limits](../qualification/unkernel/linux-toolchains.md), [two concurrent tenants](../qualification/unkernel/linux-neighbors.md) and [shared queue routing](../qualification/unkernel/worker-selection.md).

**Follow-up worker test.** Combine mixed Python and Bun pools with the shared Linux budget and worker loss. Keep developer profiles opt-in. Use [one route file across all workers](../crates/worker/README.md#shared-queue-routing) and consistent grants within each pool.

The [accepted architecture](durable-agent-computer.md) defines the recovery contract. This file records the implementation baseline and proposes the work ahead. Sections labelled proposed describe future work. Recheck the linked code and the current branch before implementing a change. Keep client applications, provider credentials and production data outside local drills.

## Where execution happens today

1. A caller submits a run with a stable event ID. The [owner](../crates/runtime/README.md) publishes a bounded turn. The agent orders calls and permits one active run. Inspection and cancellation remain available during execution.
2. The [driver](../crates/driver/src/lib.rs) and [worker](../crates/worker/src/main.rs) claim a call. A fresh [offline claim](../crates/agent/src/offline.rs) pins an attempt, input root and execution fingerprint, and arms an expiry alarm in the same transaction. A replayed claim receipt cannot authorize another launch.
3. The [guest supervisor](../crates/worker/src/guest.rs) starts a disposable child. The [embedded Rust host](../guests/embedded/src/main.rs) uses V8 via `deno_core` to compile the bundled Unkernel Wasm. The [SDK adapter](../guests/embedded/src/sdk.mjs) and [runner](../guest-shell/src/runner.mjs) boot Linux and run BusyBox by default. The Node SDK host supports the inline path. Mounted trees require the embedded host and a configured artifact backend. The opt-in [Node](../profiles/node/toolchain.json), [Python](../profiles/python/toolchain.json) and [Bun](../profiles/bun/toolchain.json) profiles run inside Debian. The [personal Railway launcher](../ops/railway/start.py) selects embedded V8 with baseline Wasm compilation.
4. Linux sees `/work`. A [bounded pipe protocol](../crates/workspace/src/bridge.rs) serves the attempt's private [tree](../crates/workspace/src/lib.rs). The worker verifies immutable content, stages changed files and ancestor manifests, and submits the new root. Host paths, object storage credentials and provider grants stay outside the guest.
5. The [agent](../crates/agent/src/tree.rs) checks the active run, ordered call, attempt and expected root. Accepted publication advances the generation and commits the result with the workspace change. The guest exits. The next command starts at `/work` with fresh processes, environment and scratch space.

Keep guest execution outside the owner transaction. A child can be killed independently of the owner. The durability boundary is a completed call. A workspace checkpoint contains files and origin metadata. Live CPU, memory, shell state, sockets and open descriptors do not survive.

## Existing capabilities and limits

| Area | Implemented | Limits and next questions |
| --- | --- | --- |
| Execution | Offline shell, cancellation, bounded retry, embedded V8 and Node hosts. | One disposable guest per command. No general developer image, long-lived terminal or guest internet access on the offline path. |
| Placement | Optional tenant routes and exact agent overrides select a pool before scheduling. A retry keeps its original execution fingerprint. | A missing pool or incompatible worker can leave a call pending indefinitely. Queue positions live within one worker process. |
| Files | Immutable directory manifests, private writes, tenant dependency layers, verified cache, 256 KiB chunks for large files. | Mounted and HTTP reads fetch intersecting chunks. Legacy single blobs load as a unit. The 8 MiB file limit and 64 MiB resident file budget are distinct. |
| Versions | [Workspace API](workspace-api.md) supports pinned imports, resumable uploads, atomic writes, paged diffs, named checkpoints, restore and same-tenant forks. | Forking walks reachable hashes. No automatic three-way merge. Restore advances the generation, even when a digest repeats. |
| Storage | Paired SQLite databases, [offline backup compaction and verified restore](../ops/README.md#tree-workspaces), optional [S3 workspace storage](workspace-s3.md) with immutable packs and scoped indexes. | Replicating the authority alone leaves local artifacts behind. Qualify a real bucket, independent physical hosts and online reclamation separately. |
| Isolation | Empty child environment, command limits, optional [Linux cgroups and seccomp](../crates/worker/README.md#linux-guest-isolation). | The personal deployment uses a restricted guest and lacks dedicated per-guest cgroup budgets. Treat it as trusted personal compute. |

The archive decoder accepts up to 256 MiB compressed and 2 GiB expanded. A repository can exceed the guest's resident file budget. The importer skips oversized files and unsupported entries. Check the skip report, file modes and required paths before claiming a build is reproducible. The worker guide lists [tree, link, cache and quota limits](../crates/worker/README.md#durable-workspaces). History and unpublished stages consume quota.

## Recovery rules for every change

- **One visible result per call.** Computation may repeat. The current guest deadline is 20 seconds, supervisor deadline 30 seconds and claim lease 35 seconds. At most two attempts are allowed. A scheduler must deliver the alarm. If longer builds need more time, design renewal and fencing together before increasing timeouts.
- **Check identity on retry.** Recheck grants and match the original image, input digest and generation. Reject stale attempts, including those reaching a replacement owner. Changing engine settings or toolchain contents changes execution identity. Drain incompatible workers before rollout.
- **Distinguish command outcomes.** A valid nonzero shell exit can commit edits. A cancelled or superseded attempt cannot publish. Discard an invalid overlay even when the shell hides a failed read. A lost response requires a receipt lookup before retrying a mutation.
- **Separate external effects.** Automatic retry is safe only for bounded, private offline work. A networked command, provider mutation or publication needs a separate effect record and idempotency or reconciliation. Never silently redirect an offline retry to a remote executor.
- **Preserve compatibility.** Offline claims use storage format 8, tree workspaces 9 and versioned publication 10. Check old readers, migrations, backup and restore before introducing another format. Preserve both owner state and all referenced artifacts. A rollback copy on the same volume cannot recover a lost volume.

## Evidence and research targets

These are historical measurements. They cover different machines, hosts and timing windows. Reproduce a baseline on the target host before choosing budgets.

- [Cold host benchmark](../guests/embedded/README.md#local-validation-and-cold-starts). On an Apple M2, a fresh embedded process sorting two lines with the guest JIT enabled took a median 212.2 ms and 164.9 MiB peak RSS. This excludes discovery and publication.
- [Mounted memory benchmark](../guests/embedded/README.md#mounted-workspace-memory). Baseline-only Wasm peaked at 124.78 MiB across 20 mounted guest calls on Apple silicon. Worker and owner memory are additional. The shell loop took 3,030 ms versus 1,200 ms with tiered compilation.
- [Offline Node experiment](../qualification/unkernel/README.md#offline-node-project). A separate Debian SDK harness ran six protocol tests with a prepared dependency at 64 MiB guest RAM and 575 MiB peak host RSS. Installation at that size exited 137. At 192 MiB, preparing dependencies ahead of time avoided a 9.14 s install. These experiments used an in-memory project mount.
- [Restore experiment](durable-agent-computer.md#why-a-memory-snapshot-alone-is-insufficient). Guest memory restored a scratch marker while the supplied workspace mount determined the files at `/work`. A template restore of 20–31 ms in the Node experiment excluded decoding and transport.
- [Linux qualification](../guests/embedded/README.md#linux-isolation). A single arm64 VM passed the resource, worker-loss and recovery drills. Repeat on deployment hardware before offering untrusted tenants access.

**Proposed performance goals.** Investigate sub-100 ms launch to first successful shell response and under 128 MiB peak guest-process RSS for the small shell profile. Report cold and warm results separately. Establish a measured budget for developer workloads before setting their admission limits. Measure the cost of restoring a live session against replaying from committed files.

## Milestone 1 — durable offline Node project

**Locally qualified on macOS arm64, 13 December 2026.** The [worker drill](../qualification/unkernel/durable_node.py) passed on [SQLite](../qualification/unkernel/durable-node-sqlite.json) and the [three-replica log](../qualification/unkernel/durable-node-log.json). The [decision record](../qualification/unkernel/durable-node.md) covers the [pinned control](../qualification/unkernel/durable-node-control.json), one skipped dependency file, recovery checks and reproduction. Keep the Node profile opt-in pending Linux resource qualification. The original acceptance criteria follow.

1. **Capture a control.** Run the prepared dependency fixture with the pinned SDK. Record the exact Node build, guest architecture, SDK, image hashes, dependency integrity, host OS and compiler settings. Identify which inputs the embedded runner lacks. Keep host-side download and verification separate from offline execution.
2. **Define a toolchain manifest.** Bind kernel, guest userspace, runtime binary, architecture, ABI, lockfile, install policy, dependency layer digests and execution settings to the worker fingerprint. Verify bytes before launch. Large executables and guest system libraries belong in an immutable toolchain image. The workspace file limit makes copying a Linux Node binary into the project unsuitable.
3. **Mount a real project.** Start with the six protocol tests and their pinned dependency. Use a read-only toolchain and private writable `/work`. Reuse [tenant layers](../crates/worker/src/tree.rs) where their path and symlink rules fit. Check module resolution, executable bits, temporary directories, generated files and dependency changes. Keep toolchain files out of project diffs.
4. **Exercise the real worker.** Submit through the owner, run tests, edit a fixture so exactly one test fails, verify the failure, repair it and rerun. Inspect the published diff after each command. Restart both processes with cold caches and verify the same root and result. Run a second project with a small build artifact before generalizing support.
5. **Prove negative cases.** Kill the worker after a private write, cancel a call, submit a stale result, replace the image before retry and corrupt a staged artifact. Assert that stale changes never appear and a peer retains the original shared dependencies. Repeat recovery on SQLite and the replicated log.
6. **Deliver evidence.** Commit a repeatable drill, a small fixture, machine-readable measurements and a short decision record linking them. Report unsupported features and skipped files. Keep the profile experimental if the fixture needs host filesystem access, unrestricted networking or relaxed integrity checks.

**Completion test.** A clean worker with only the verified toolchain, authorized storage and owner access can reproduce the edit, fail, repair and restart sequence. It can do so without credentials for a sandbox provider, a host project checkout or an online package install. A mismatched image fails closed.

## Milestone 2 — startup and memory

**Locally qualified on macOS arm64, 13 December 2026.** Use [verified image blocks](../crates/worker/src/toolchain_image.rs) for the optional Node profile. The [24-call comparison](../qualification/unkernel/node-startup.json) kept a disposable child per call and zero idle guests. Median time from preparation to first workspace request fell from 994 to 559 ms on cold workers and from 972 to 375 ms on warm workers. Warm median peak guest RSS fell from 496 to 296 MiB. These are developer workload measurements. The small shell goals remain separate.

The [decision record](../qualification/unkernel/node-startup.md) includes queue and execution timings, the additional cold scan, rollback, [SQLite](../qualification/unkernel/node-blocks-sqlite.json) and [replicated-log](../qualification/unkernel/node-blocks-log.json) recovery. The [SDK comparison](../qualification/unkernel/node-lifecycle.json) evaluated precompilation, template restore and one waiting guest with the same six tests. Keep all three experimental. The prebooted process alone held about 203 MiB while waiting. Require deployment isolation, aggregate budgets and a representative workload before enabling a pool.

## Milestone 3 — workspace files and recovery

**Range reads and incremental staging qualified locally on macOS arm64, 13 December 2026.** The [mounted edit drill](../qualification/unkernel/workspace-chunks.md) changed one byte in an 8 MiB file. Cold artifact fetches and bytes staged per edit fell from 8,391,494 to 265,030. Warm fetches stayed at zero. Both builds added the same 265,030 bytes to storage. All 20 edits on SQLite and the three-replica log matched the baseline roots and full file hashes. Both used local SQLite artifacts. On each backend the worker discarded a private write when the shell masked a corrupt chunk read.

**Shared dependency recovery passed from macOS to an Ubuntu arm64 VM, 13 December 2026.** The [transfer drill](../qualification/unkernel/workspace-recovery.md) restored a compacted SQLite pair on a new disk without shared mounts or a checkout. After 67 more revisions, a checkpoint and a fork still recovered the original and first edit outside the project's recent history. The peer retained the original dependency. Both the VM and a macOS control resumed a partial upload, rejected a stale restore and verified all three heads after another restart. Both systems shared one physical machine. Repeat on independent hardware before claiming physical host loss recovery.

The [file implementation](../crates/workspace/src/file.rs) and [tests](../crates/workspace/tests/chunks.rs) cover immutable parts across edits, forks and tenant layers.

**SQLite inventory qualified locally on macOS arm64, 13 December 2026.** The [read-only inventory](../ops/workspace_inventory.py) matched two compacted backups. An idle agent needed 17 staged artifacts to finish an import. A worker retry recovered four more and rejected a late publication. The [decision record](../qualification/unkernel/workspace-gc.md) specifies a proposed reader and writer fence and its failure tests. Use offline copies for reclamation.

## Milestone 4 — broader offline toolchains

**Python qualified locally on macOS arm64, 13 December 2026.** The [CPython drill](../qualification/unkernel/durable-python.md) passed on SQLite and the three-replica log. Both reproduced the same executable archive after a failed test, repair and cold restart. The guest read a locked wheel from a shared tenant layer. A wrong wheel, corrupted runtime images and an incompatible retry failed closed. Keep the profile opt-in pending Linux resource tests. General package installation and third-party native extensions remain open.

**Offline Git experiment passed on macOS arm64, 13 December 2026.** The [Git drill](../qualification/unkernel/durable-git.md) initializes a local repository explicitly after archive import. Both backends preserved the staged index and modified file across a cold restart. Git restored the original source and the locked build reproduced the archive. Guest device numbers can change the index and workspace digest across separate initializations. Compare Git object IDs and build bytes across independent runs. Git is a verified project dependency in this experiment. Larger repositories and an immutable Git profile remain open.

**Bun qualified locally on macOS arm64, 13 December 2026.** The [Bun drill](../qualification/unkernel/durable-bun.md) ran four tests with one locked dependency, broke and repaired the zero boundary, reproduced a bundle after a cold restart and exercised cancellation, tampering and retry on both authorities. No profile is enabled by default. These drills cover prepared dependency layers. They leave installation inside the guest open.

**Frozen Bun install passed on macOS arm64, 13 December 2026.** The [cache comparison](../qualification/unkernel/bun-cache.md) reproduced the prepared bundle on both authorities. Empty, damaged, wrong-lock and cross-tenant inputs failed. No lifecycle hook ran. A second install stored zero new bytes. Keep the prepared layer for this fixture. General package resolution and a networked registry remain open.

**Packed Git recovery passed on macOS arm64, 13 December 2026.** The [1,027-file drill](../qualification/unkernel/git-packs.md) rejected two oversized packs, imported the split history and verified the staged index and all pack bytes across restart on both authorities. Git's pack size setting could still produce an oversized file for a single blob. Check sizes before import. Independent restores agreed on Git contents but differed in workspace digest.

**Single-guest limits tested on Ubuntu arm64, 13 December 2026.** The [Linux drill](../qualification/unkernel/linux-toolchains.md) ran the locked Node, Python and Bun projects under seccomp and cgroup v2. All three hit a 128 MiB cgroup limit. At 256 MiB they passed cold and warm tests and reproduced the build artifacts on both authorities. A one-task limit also failed without a workspace change. No guest remained after publication. Keep developer profiles opt-in.

**Two concurrent tenants tested on Ubuntu arm64, 13 December 2026.** In the [shared budget drill](../qualification/unkernel/linux-neighbors.md), two Bun guests overlapped under one worker. When one hit its memory limit, its peer still published. Both passed again on the same worker. A separate control exposed a pre-claim cancellation when the only available worker lacked the tenant grant.

**Shared queues qualified locally on macOS arm64, 13 December 2026.** The baseline at `e1eff31` reproduced a delayed worker cancellation reaching a later call and ten arrivals overtaking a waiting job. At `8b97f6b` the [regression drill](../ops/demo/README.md#shared-queue-regression-drill) passed on [SQLite](../qualification/unkernel/worker-selection-sqlite.json) and the [three-replica log](../qualification/unkernel/worker-selection-log.json). A worker denial now checks the next pending call and previous attempt. A client can still cancel its run. Missing local grants defer without an assignment. Only a compatible worker can consume a pinned retry.

Two workers with the same tenant grant ran Python and Bun on separate agents. The exact Bun route waited while only the tenant's Python pool was available. The [scheduler](../crates/worker/src/schedule.rs) admitted the waiting name second in both the tenant and object arrival tests. The [decision record](../qualification/unkernel/worker-selection.md) covers scope and rollout. Repeat under a Linux parent budget with one worker killed after a private write. Verify that the peer publishes, the replacement uses the pinned image and every guest exits.

**Native project verification tested locally, 13 December 2026.** The [verification API](project-verification.md) queues a check on a fork of a pinned source in one destination transaction. The [offline Bun drill](../qualification/unkernel/verification.md) covered frozen installation, failure, repair, stale reports, cancellation and artifact retrieval on both authorities. The next dependency test should exercise a representative project with transitive packages, a missing archive and a changed manifest.

**Browser verification proposed for Linux VMs, 16 December 2026.** The [React DOM drill](../qualification/unkernel/react-verification.md) captured static builds locally in the opt-in Chromium guest. The [implementation plan](browser-verification-plan.md) adds interaction checks, pinned browser workers and Linux qualification gates. Keep each profile disabled until it passes its target-host drill.

## Further engine experiments

Keep Unkernel as the Linux compatibility layer for the first developer image. Start at the boundary between the worker and SDK. Change one variable at a time against the same pinned workload.

1. Repeat the [instrumented Node comparison](../qualification/unkernel/node_startup.py) on deployment hardware. Use the [worker scheduler](../crates/worker/src/schedule.rs) and [shell mix](../qualification/shell-mix/README.md) to separate queue delays from guest work. Capture filesystem operation counts and bytes with `REGIONAL_WORKSPACE_METRICS=1`.
2. Compare any embedded prototype with a fresh process under the same memory limits. The [pinned SDK microbenchmarks](../qualification/unkernel/README.md#measurements) measured 181.1 ms for cold launch, 123.2 ms with a compiled module, 16.8 ms with a pristine boot snapshot and 9.5 ms with an unused prebooted guest on a small shell workload. These SDK timers exclude process startup and preparation. The current child exits after one request, so compiled-module reuse requires an explicit change in process lifetime or a compatible cache.
3. If demand warrants a worker pool, prepare single-use children before any tenant data arrives, bind exactly one claim, then terminate the child. Limit idle time and total memory, fall back to cold launch, and report hit rate and wasted boots. Verify isolation of scratch, environment, mounts, entropy and descriptors across attempts. Repeat cancellation and crash tests under load. Treat reuse across tenants and eliminating the child process as separate isolation research.
4. If profiling implicates the SDK, isolate a minimal upstream change and compare it with the pinned version. Track the private SDK entry point and bundled assets across upgrades. A [Wasmtime probe](../guests/embedded/README.md#wasmtime-compatibility) reached the kernel task switch. A native port still needs resumable task stacks, devices, command transport and mounts. Require a two-task scheduling demo and a mounted shell edit before considering a backend switch.

## Proposed follow-on work

| Order | Work | Evidence required before enabling it |
| --- | --- | --- |
| 3, remaining | Test the proposed collection fence without deletion and repeat recovery on independent hardware. | Prove reachability across current roots, history, origins, checkpoints, layers, forks, pending uploads and in-flight publication. Repeat the [transfer drill](../qualification/unkernel/workspace-recovery.md#reproduce) with the source machine unavailable. |
| 4 | Broaden toolchains. Extend the local package cache, Git and Linux experiments to representative projects and deployment hardware. | For each image run a locked offline build, failing test, repair and cold restart. Document native addon, symlink and install script support. Separate Git metadata from archive imports, which supply a source snapshot. |
| 5 | Add explicit network capabilities. Start with a trusted registry fetcher and integrity-checked cache. Then evaluate scoped outbound access, credential mediation and authenticated preview routing. | Prove default denial, grant revocation, bounded transfers, no credential leakage and safe handling of ambiguous external effects. Keep preview listeners separate from retryable offline calls. |
| 6 | Add managed sessions. Define start, inspect, stream, signal, PTY reconnect, expiry and termination. Evaluate live suspend and resume separately. | Fence session ownership after worker loss. Specify when writes become visible, how output resumes, and what happens to sockets. Pair any execution snapshot with the exact filesystem generation, kernel, disks and devices. Reject incompatible restores. |
| 7 | Expose a computer SDK and parallel branches. Compose stable operations over the owner API, then add conflict-aware merge and placement across hosts. | Two forks can edit independently. A merge uses a common base and rejects stale targets or conflicting edits. A worker move preserves receipts and verifies artifacts before accepting work. |

**Isolation and capacity apply throughout.** Before enabling untrusted tenants, qualify per-guest and aggregate CPU, memory, task, disk and network budgets. Test noisy neighbors, cross-tenant access denial, orphan cleanup, host loss and peak concurrency. Account separately for the owner, worker cache, guests and any pooled capacity. Preserve zero running guests for idle projects by default.

### Proposed SDK, illustrative only

```ts
const computer = await Computer.create({ imageDigest, sourceCommit, repository })
const result = await computer.exec("node --test")
const checkpoint = await computer.checkpoint("before-edit")
const branch = await computer.fork(checkpoint)
await branch.exec("npm run build")
const diff = await branch.diff(checkpoint)
await computer.restore(checkpoint, { expectedHead })
```

The example assumes prepared dependencies and a caller-supplied current head. The existing HTTP API already exposes files, checkpoints, forks and diffs. A wrapper must preserve operation IDs, receipts, pinned roots, generation checks and destination authorization. Reserve `suspend`, `resume` and `expose` for separately qualified session capabilities.

## Local verification for contributors

Run from the repository root. Use the [CI workflow](../.github/workflows/rust.yml) for the current full suite. The examples below use Rust 1.100.0, Python 3.11+ and Node 25.9.0 for the project harness. The first builds fetch dependencies, including a platform-specific V8 library. Use disposable storage and synthetic inputs.

```sh
export RUSTUP_TOOLCHAIN=1.100.0
cargo fmt --all --check
cargo clippy --workspace --all-features --all-targets --locked -- -D warnings
cargo test --workspace --all-features --locked
python3 -B ops/test_workspace_snapshot.py
python3 -B ops/upgrade/drill.py
```

Run these sequentially after the Rust tests. The embedded host has its own Cargo workspace. The final command downloads verified assets on its first run and exercises the separate SDK control.

```sh
npm ci --ignore-scripts --prefix guest-shell
cargo build --release --locked --manifest-path guests/embedded/Cargo.toml
guest="$PWD/guests/embedded/target/release/regional-embedded-guest"
REGIONAL_TEST_GUEST_BIN="$guest" npm test --prefix guest-shell
cargo build --locked -p regional-server -p regional-worker -p regional-replica --features regional-worker/scripted-model
python3 -B ops/demo/workspace.py
python3 -B ops/demo/guest_recovery.py --tree --embedded-v8 "$guest"
python3 -B ops/demo/guest_recovery.py --tree --embedded-v8 "$guest" --backend log
python3 -B qualification/unkernel/project.py --sdk pin --prepared --memory 192
```

For larger changes use the [repository import drill](workspace-api.md#github-import-and-recovery), [S3 qualification](workspace-s3.md), [Linux isolation drills](../guests/embedded/README.md#linux-isolation) and [shell scheduling harness](../qualification/shell-mix/README.md) as applicable. Record resource requirements and platform restrictions before running a drill.

## Handoff after each experiment

Record the branch and commit, changed paths, reproduction commands, host details, image digests and limits. Include sample counts, cold and warm median and p95 latency, peak guest and total memory, bytes read and stored, cache hits, retry counts and idle resources. Separate queue delay, process startup, compilation, boot, command execution and durable publication. Check results and file bytes before counting a sample as successful.

Finish with a decision to adopt, revise or stop the experiment, the evidence behind that decision, any rollback implications and the next smallest test. Link new evidence from this file. Keep measured results distinct from targets and leave unrelated qualification output intact.
