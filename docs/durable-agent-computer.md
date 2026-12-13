# A durable computer for each agent

Accepted architecture · 12 December 2026

**One named Regional Object owns each agent.** The Rust runtime publishes its state. A companion worker runs bounded effects. Unkernel supplies an offline Linux process only while a command is executing. The default path requires no external sandbox account. A remote provider remains a separate capability for workloads that need it.

The target experience is an agent that edits a project, waits days for approval, then runs a test on a different worker using the exact files it committed. While it waits, it needs no guest process. The first recovery boundary is a **completed command**. After a crash, an interrupted offline command can start again from its last committed inputs.

## What survives

| State | Where it lives | Behavior on wake |
| --- | --- | --- |
| Object identity, runs, transcript, approvals, call ledger, alarms | The object's existing SQLite database | Recover the published revision through the current authority. |
| Project files | Inline file map or a versioned root pointing to immutable artifacts | Mount the last committed tree at `/work`. |
| Toolchain | A versioned, read-only image selected by digest | Recreate the same execution environment on any compatible worker. |
| Shell variables, working directory, processes, sockets, scratch space | One disposable guest | Start each command in `/work` with a clean environment. Use an explicit project path for a subdirectory. |
| Provider credentials | Worker-managed grants | Recheck authorization before dispatch. Keep credentials outside the guest and the workspace. |

For example, a command that runs `cd app && npm test` must supply that directory on every invocation. An interrupted test can rerun. A future interactive terminal that must resume a running process would need a stronger contract.

## One owner, disposable compute

Keep the [runtime's publication protocol](../crates/runtime/README.md) and the [agent's ordered calls](../crates/agent/README.md). Both model-driven runs and external MCP batches enter the same ledger. One active run owns the workspace. Other objects can execute concurrently.

1. **The object decides.** A bounded turn records the requested tool and publishes a wake hint. A worker with an available slot claims the next eligible call. Only a fresh, published claim authorizes execution.
2. **The worker executes.** It releases the object between turns. An offline shell gets a private writable view of its input files and a pinned toolchain. The worker bounds guest RAM, elapsed time, output and scheduling slots. Unix builds also cap CPU time. The optional [Linux policy](../crates/worker/README.md#linux-guest-isolation) enforces per-command memory, CPU and task budgets and blocks host file opens, sockets and subprocesses. The object can still accept cancellation and inspection.
3. **The object commits.** A second turn checks the active run, call, attempt and input version. It publishes the changed files, exit status, bounded output and next runnable call together. A successful publication is the first point at which another command may observe the edits.

The companion worker uses the [owner’s internal API](../crates/server/src/internal.rs) for the replicated log. The log stores published page changes on replicas. A local SQLite authority remains the single-machine option. The same agent state machine runs on both. A guest never holds a SQLite transaction open.

```mermaid
sequenceDiagram
    participant A as Agent or MCP client
    participant O as Regional Object
    participant W as Worker
    participant G as Unkernel guest
    A->>O: Submit run with stable ID
    O-->>A: Published admission receipt
    W->>O: Claim next offline call
    O-->>W: Published attempt, input digest, image, expiry
    W->>G: Verified files and command
    alt Result arrives first
        G-->>W: Private files, exit code and output
        W->>O: Submit conditional patch
        O->>O: Commit patch, receipt and continuation together
    else Worker disappears
        O->>O: Alarm invalidates attempt and wakes call once
        W->>O: Replacement claims same input and image
    end
```

A crash can cause repeated computation. The guarantee is **one visible result per call**. Commands may read clocks or randomness. Unpublished writes disappear. A stale worker can talk to a valid new owner, so every completion also checks the attempt number. The owner epoch alone cannot distinguish those workers.

### Wasm execution

Use **embedded V8 in a disposable Rust process** for the next offline execution backend. Keep Node as the default until the new host has deployment evidence. Both reuse the Unkernel SDK and the same shell implementation. The [Rust host](../qualification/unkernel/embedded/README.md) supplies the kernel directly to V8. The SDK manages suspended Linux tasks, devices and mounts through JavaScript Promise Integration. Wasmtime can start this kernel but needs its own task scheduler and device layer to run commands.

The supervisor owns cancellation, the execution deadline and the durable claim. Each child owns its V8 isolate, guest RAM and temporary files. Keep the engine out of the SQLite owner so a runaway command or fatal engine error can be contained by terminating its process. The worker still sends a bounded JSON request and validates the response. For tree workspaces the same pipes carry bounded filesystem requests scoped to one attempt.

### Recovery depends on what a call can change

| Operation | Recovery rule |
| --- | --- |
| Inline file edit | Apply the edit and complete the call in the same SQLite turn. Recover its receipt. |
| Offline command with private writes | Discard an unpublished attempt. Permit a bounded retry from the same input after fencing the old attempt. |
| Model call, GitHub mutation, remote execution or any command with external effects | Recover by provider evidence or a verified idempotency contract. Preserve uncertain outcomes for reconciliation. |

Keep GitHub and model calls in their existing adapters. For the first repository workload, import a pinned source tree and a verified dependency bundle through the trusted host. Run tests offline. Giving a command unrestricted network access would invalidate the retry rule. Daytona stays available for existing grants. The new path must work with zero Daytona credentials.

## Implemented recovery protocol

The public HTTP and MCP contract stays unchanged. The call kind remains `sandbox`. An explicit `offline` record identifies the retryable executor. A missing remote ID cannot establish that a command was offline. See the [state machine](../crates/agent/src/offline.rs), [driver](../crates/driver/src/lib.rs) and [worker](../crates/worker/src/guest.rs).

1. **Claim.** The first worker sends `offline_claim` for the earliest pending call with the previous attempt number, image digest and Unix time. The object binds the existing command to its current file digest, records attempt 1 and schedules a unique [alarm](../crates/runtime/src/alarms.rs) for 35 seconds later in one transaction. The worker checks the mounted files against the reply before guest launch. Only a fresh claim authorizes dispatch.
2. **Finish.** The object accepts `workspace_result` for inline files or `tree_result` for mounted trees for the current started attempt on the active run with the same workspace digest. Completion removes the alarm. A nonzero shell exit can publish valid edits. Invalid output and oversized patches return a bounded failure with the original files. Remote completion, planning and reconciliation commands cannot mutate an offline attempt.
3. **Expire.** The server scheduler or a standalone worker delivers the alarm. The first expiry returns the call to pending with its original image and file digests. A worker with another image skips it before checking the budget. The owner also declines incompatible claims. The retry can wait indefinitely for a matching worker. A changed input on a matching claim, an accepted policy denial or expiry of attempt 2 records exit 125, cancels the run and suppresses dependent tools. Publication order decides a race between completion and alarm delivery.
4. **Deny a pending call.** A worker enforces grant revocation only for an explicitly assigned agent. An authorized worker can enforce a run budget. The owner accepts `cancel_pending` only for the next pending call on the active run with the observed previous attempt. The worker must match the pinned execution environment to deny a retry. A late denial cannot reach a newer attempt or a later call.
5. **Cancel or lose a reply.** Client cancellation disarms the alarm and fences the call immediately. The worker polls for changes and stops the guest when it observes cancellation or replacement. A lost reply leaves the published state authoritative. A replayed claim never dispatches. If the result was lost before publication the next attempt starts from the committed input.

### Rollout and limits

Drain old workers and upgrade every owner and reader before enabling the new workers. The first offline claim raises that object's persisted format to at least **version 8**. Earlier readers refuse the object. Existing legacy started calls keep their original reconciliation rules. Do not downgrade readers after the first claim.

For a shared queue with different profiles, deploy the same [route file](../crates/worker/README.md#shared-queue-routing) to every worker and select a pool per process. Exact agent routes override tenant defaults. A route selects a worker for the whole agent and confers no permissions. Keep grants consistent within a pool. The [worker selection drill](../qualification/unkernel/worker-selection.md) checks missing pools, replacement, revocation and order under continuous arrivals.

Deploy immutable guest packages with consistent grants and synchronized clocks. At startup the worker fingerprints either the embedded executable or Node and its deployed runner, SDK and kernel. Both fingerprints include the JIT setting. Mount them read-only and drain outstanding attempts before changing versions. This assumes a trusted deployment. A digest does not isolate a malicious host process. The worker checks the workspace separately on each invocation. The owner rejects new remote claims with more than four seconds of clock skew. The guest command deadline is 20 seconds, the worker allows 30 seconds and the alarm becomes due at 35 seconds. Delayed admission or publication can consume that margin. Recovery also depends on scheduler availability.

## Repository-sized workspaces

The [worker import commands](../crates/worker/README.md#durable-workspaces) opt an idle agent into format 9. The object holds a digest and generation. Small inline workspaces continue to use the complete file map. Both paths use the same public tools.

The [Rust filesystem](../crates/workspace/src/lib.rs) fetches a directory manifest when a command enters that directory. The [file layer](../crates/workspace/src/file.rs) verifies chunk manifests and loads only the parts a command touches. Small files and legacy single blobs load as a unit. The worker caches verified immutable bytes across commands. A tenant can import a shared dependency tree once. Writes under that tree create private blobs and manifests. The embedded Linux mount receives filesystem replies over pipes. Host paths, database credentials and artifact identifiers stay in the worker.

The [workspace API](workspace-api.md) lets a trusted client stream a commit-pinned archive, upload files, read byte ranges and page through changes outside the run transcript. The owner accepts a staged root only while idle and only against the expected digest and generation. Import origins and named checkpoints keep roots available across edits. Forks grant the destination access to the reachable immutable hashes and keep future writes private. New files larger than 256 KiB use 256 KiB chunks. The guest, native binary tools and HTTP service share the same range reader.

For an in-place edit the worker stages touched chunks, reuses the remaining digests and writes the new file and ancestor manifests before proposing a root. The [owner](../crates/agent/src/tree.rs) checks the run, ordered call, generation, digest and shell attempt, then publishes the result and advances the generation in one turn. A failed integrity check discards the overlay even when the command masks the error. Unpublished stages remain unreachable from the agent. Quotas include these bytes until an operator restores a compacted backup pair.

## Delivery order

**Guest qualification.** The [offline project drill](../qualification/unkernel/README.md#offline-node-project) passed on both SDKs with a 192 MiB Debian guest. It exercised installation, a failing edit, repair, cancellation and two clean restores. At 64 MiB the candidate completed with a prepared dependency tree and failed during an offline install. Use a verified dependency layer with private writes for repository workloads. Measure the host process for admission decisions.

| Stage | Pass condition | Decision |
| --- | --- | --- |
| 1. Toolchain feasibility | Passed locally for the six protocol tests. The newer guest ran them in about 1.6 seconds versus 150 ms on the host. | The upstream SDK supports this workload. Larger projects and native addons still need measurements. |
| 2. Worker loss | Passed locally on SQLite and a three-replica log with both worker and owner killed. | Keep both in the release drill. |
| 3. Persistent tree | The [mounted workspace drill](../ops/demo/workspace.py) exercised 4,096 cold files with 2 GiB of fixture data on SQLite. The first command read one manifest and 11 bytes of file content, then wrote one blob and one manifest. | Measure artifact replication and remote access costs before multi-host deployment. |
| 4. Deployment | Repeat the [shell mix](../qualification/shell-mix/README.md) with concurrent tenants, worker loss and idle periods. Separate discovery delay, guest boot, execution and publication. | Require OS-enforced tenant isolation, memory and process limits, denied guest egress, and measured admission limits before hosting untrusted tenants. |

**Crash drill.** The [recovery harness](../ops/demo/guest_recovery.py) kills both processes at three publication boundaries. Each external batch ends with one appended line and one read. A fourth run uses a scripted model, loses the private guest output and resumes with one assistant continuation. The [runtime tests](../crates/runtime/tests/offline.rs) cover late writes during replacement, cancellation, revoked grants, invalid trees, retry exhaustion and external effects. Run the [local instructions](../ops/demo/README.md#offline-guest-recovery) after changes to the worker, runtime or guest.

**Remaining durability work.** The [S3 workspace backend](workspace-s3.md) shares immutable data, scoped indexes and upload progress across owners and workers. The local SQLite configuration still needs its matching artifact database. The [offline SQLite snapshot tool](../ops/README.md#tree-workspaces) compacts a new backup pair using all retained roots and fork links. Real-provider recovery qualification, replication policy and live garbage collection remain open.

## Why a memory snapshot alone is insufficient

In a local probe with Node 25.9.0 and Unkernel `0.3.0-261130-3ef745b`, a 64 MiB guest produced a 15,927,044-byte encoded snapshot. Restoring it recovered a marker in `/tmp`. A fresh mount at `/work` was empty. Supplying a replacement file there returned the replacement contents. This was an in-memory SDK check on one machine. Snapshot size varies, and this sample exceeded the [default 8 MiB object limit](../crates/runtime/src/runtime.rs).

Reproduce from `guest-shell/` with the pinned dependency installed. The SDK runs offline with a disposable in-memory mount.

```sh
node --experimental-wasm-jspi --permission --allow-fs-read=. --input-type=module <<'JS'
import { createKernel, encodeSnapshot, decodeSnapshot, MemoryFs } from "unkernel";
const options = { memoryMiB: 64, log: () => {} };
const mount = new MemoryFs();
const vm = await createKernel({ ...options, mounts: { "/work": mount } });
const setup = await vm.exec("sh", ["-c", "echo marker > /tmp/probe && echo workspace > /work/probe && sync"]);
if (setup.exitCode || !mount.readdir("/").some(entry => entry.name === "probe")) {
  throw new Error("guest setup failed");
}
const bytes = encodeSnapshot(await vm.snapshot({ stop: true }));
console.log("snapshot bytes", bytes.byteLength);
const restored = await createKernel({
  ...options, restore: decodeSnapshot(bytes), mounts: { "/work": new MemoryFs() }
});
const result = await restored.exec("sh", ["-c", "cat /tmp/probe; cat /work/probe || echo missing-workspace"]);
console.log(result.stdout.toString());
await restored.stop();
JS
```

If interactive sessions become a requirement, evaluate guest snapshots as separate artifacts paired with an exact filesystem generation, kernel, disks and device configuration. A command-based agent can recover from its ledger and files alone.
