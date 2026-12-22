# Hetzner pilot and agent runtime release plan

**Decision · 17 December 2026**

**Release decision.** Measure verified agent repairs per server-hour on the same Hetzner machine, then verified repairs per dollar under realistic demand. A cheaper server alone establishes no runtime advantage. Hold the cost-led agent launch until we demonstrate both useful recovery and lower total cost than the cheapest comparable sandbox. No Hetzner performance or cost result has been recorded yet.

**Developer promise.** Disconnect during a build, edit the project again and reconnect by ID. Retrieve the artifact for the exact revision submitted, see that it is now stale and keep the later edit intact. The developer never has to manage a VM.

**First engineering decision.** Keep durable workspaces and fenced publication. Choose the execution engine on evidence. The [benchmark plan](../qualification/hetzner/README.md) compares a conventional container, Regional Objects with Unkernel and Regional Objects with native Linux on one server. Managed provider pricing is a separate comparison. The BusyBox pilot below tests deployment and restart only.

## Locked scope

| Decision | First Hetzner run |
| --- | --- |
| Host | One fresh Hetzner Cloud x86-64 server, Ubuntu 24.04 LTS, target 4 vCPU, 8 GiB RAM and 80 GB disk for a native image build. These are starting resources, not a measured minimum. No nested KVM required. |
| Access | One trusted operator, synthetic inputs only. Restrict inbound SSH to the operator. Keep port 8080 on host loopback. Use a fresh Compose project and data volume. |
| Runtime | Existing [single-host Compose service](../ops/single-host.compose.yaml), one owner, one shared worker slot, external tool mode. No hosted model or Ferry dependency. |
| Storage | SQLite authority and workspace artifacts together on the named volume. One writer deployment. Save evidence and a verified backup separately. |
| Workload | Tenant `owner`, dedicated source `workspace_1`, dedicated verifier `hz_checks`. Leave `personal` untouched. Use the workspace and verification APIs. The personal launcher does not provision generic jobs. |
| Execution | Release embedded V8, baseline Wasm, one fresh process and isolate per BusyBox attempt, 64 MiB guest RAM, guest internet disabled, mandatory Linux seccomp, preboot off. Keep the existing 20 s command, 30 s supervisor and 35 s lease. |

The [launcher](../ops/railway/start.py) shares service resources. It does not set a hard per-guest memory limit. This pilot cannot qualify hostile tenants, high availability, arbitrary builds or a cost advantage over commercial sandboxes.

## Implementation order

Each row is a reviewable change or experiment. Move to the next decision only when its inputs are available. Keep the pilot configuration reproducible throughout.

| Order | Work | Exit condition |
| --- | --- | --- |
| 0 · Host baseline | Select a clean commit, record its image ID and run the [pilot client](../qualification/hetzner/pilot.py) below. The image preparation script uses committed inputs from `HEAD`. | Access, repair, isolation, restart and idle checks pass on Linux. Save the evidence. |
| 1 · Measurement first | Run the [single-slot driver](../qualification/hetzner/README.md#run-the-first-comparison) with both container policies and the existing [Bun jobs route](../qualification/unkernel/jobs.md#direct-sqlite-worker-with-multiple-profiles). Verify Linux resource accounting on the same idle host. | Same task IDs and expected behavior, all arrivals accounted for, repeatable cold and warm measurements. Identify time in queue, compute and publication. |
| 2 · Isolate engine cost | Add a benchmark-only native Linux executor behind the existing worker interface. Keep production defaults unchanged. Run all three paths on the same host with identical budgets. | A per-workload report shows whether emulation, file transfer, idle occupancy or scheduling dominates. Select a viable path per supported workload or hold. |
| 3 · Developer experience | Package the winning safe path for one opt-in Bun queue and complete the SDK repair workflow below. A benchmark-only executor requires separate isolation review before deployment. | A developer can run the example from a clean checkout, resume by ID and verify the artifact with no manual queue provisioning. |
| 4 · Recovery and economics | Run the crash, cancellation and paired restore tests. Repeat the same-host trial on the packaged candidate, then compare against real managed sandbox usage. | Publish an internal decision record with the exact commit, host, images, coverage, failures, pricing inputs and cost per verified repair. |
| 5 · Release decision | Repeat the [Linux checks](../.github/workflows/rust.yml) and first-host smoke test on that exact candidate. | Apply the [cost gate](#cost-gate-for-the-agent-release). Keep the independent [source release checklist](computer-roadmap.md) intact. |

**Next decision in step 1.** The local macOS diagnostic passed a ten-repair batch and a separate repair with a 30-second wait. The real Docker control and Linux counters still need a paired host run. Keep the worker unchanged until those results are available. The host rehearsal can proceed independently.

## Developer workflow to ship

The [TypeScript SDK](../sdk/typescript/README.md) submits jobs to queues. The single-host launcher currently provisions shell and verification routes only. A developer following the pilot cannot run the SDK job example against that deployment. Close this gap before presenting the agent workflow as ready.

1. **Provision one opt-in offline Bun queue.** Extend the [launcher](../ops/railway/start.py) and [Compose configuration](../ops/single-host.compose.yaml) to provision `compute` and its private `job.compute` tree, grants and Bun worker route together. Use the existing [verified Bun image preparation](../qualification/unkernel/durable-bun.md#reproduce). Keep the default installation unchanged. Reject missing images or inconsistent routes at startup. Test that ordinary workspace routes deny access to queue storage. Follow the [existing queue contract](jobs.md#provision-a-queue).
2. **Provide a runnable TypeScript repair example.** Use the [same boundary-condition repair](../qualification/hetzner/README.md#one-completed-repair) as the benchmark. Use Bun's built-in test runner and no registry dependencies. From a clean checkout, document one command after host setup. Run a failing test, show the actual diagnostic, apply a source edit via the workspace API and submit the repaired revision with `bun test && bun build` and explicit entry and output paths. Save the prepared ID, request and input digest before submission. Keep the token out of the saved record.
3. **Demonstrate recovery and revision identity.** Exit the client after admission. Advance the source again. Reconnect with a fresh SDK client and the saved ID. Check the input digest, stale-source flag and exact artifact bytes for the repaired revision. Leave the later edit intact. Repeat on the current head and verify a current pass. An identical submission must return the same job. A changed request under the same ID must fail. A missing retained artifact must be reported explicitly.
4. **Test failure during execution.** Interrupt a running job on the target host and recover one published result. Separately run the [delayed publication drill](../qualification/unkernel/jobs-recovery.md) against the same build to show that an expired attempt cannot replace the winner. Verify cancellation and paired restore before using real projects. Capture guest launches during native edits, tests and idle time. Record observed limits and failures alongside the example.

**Acceptance.** A developer outside the implementation team can repeat the example on a fresh host using the documented SDK and launcher, without editing databases, writing routing JSON by hand or calling private endpoints. Require a real failing test, a verified working artifact, correct stale and current results, recovery by ID, no guest for native edits and no guest left waiting. Store the candidate SHA, image ID and redacted transcript. A BusyBox pass alone leaves this gate open.

Defer new hypervisors, bare V8 scripting, warm guest reuse, browser sessions, guest internet and multi-host storage. Reopen a decision when a measured workload needs it. The [standalone source release](computer-roadmap.md) keeps its own publication checks.

## First run on the host

Use a clean private checkout on the dedicated server with Docker Engine, Compose v2 or later, Bash, Git, Python 3.11+, curl and OpenSSL. Run the blocks in the same Bash session from the repository root. Choose a fresh deployment for each exercise. Never point the verifier at a project tree. Each accepted check replaces the scratch tree.

### 1. Build and record the candidate

```bash
set -euo pipefail
umask 077
test -z "$(git status --porcelain)"
git ls-files --error-unmatch qualification/hetzner/pilot.py
test "$(uname -m)" = x86_64
docker version
docker compose version
df -h / /var/lib/docker
sha=$(git rev-parse HEAD)
work=$(mktemp -d "$HOME/ro-hz.XXXXXXXX")
printf 'Keep the private evidence directory %s\n' "$work"
printf '%s\n' "$sha" > "$work/revision"
uname -a > "$work/host"
unset REGIONAL_BUN_TOOLS REGIONAL_CHROMIUM_CONFIG REGIONAL_SHELL_PREBOOT_MS
export REGIONAL_IMAGE="regional-objects:hz-$sha"
ops/railway/deploy.sh --prepare "$work/context"
docker build --tag "$REGIONAL_IMAGE" "$work/context"
docker image inspect --format '{{.Id}} {{.Architecture}}' "$REGIONAL_IMAGE" | tee "$work/image"
```

Use only `--prepare` with the deployment script. Calling it without arguments targets Railway. Keep the context and image private. A failed guest probe blocks the run. Preserve seccomp and diagnose the build or host.

### 2. Start and exercise the service

Generate the token once for this fresh pilot. Store it in a private secret manager before leaving the session. Avoid shell tracing, full Compose configuration dumps and environment dumps.

```bash
export REGIONAL_TOKEN
REGIONAL_TOKEN=$(openssl rand -hex 32)
export REGIONAL_WORKSPACE_COUNT=1
export REGIONAL_VERIFIERS='[{"tenant":"owner","agent":"hz_checks"}]'
project="ro-hz-$(openssl rand -hex 5)"
printf '%s\n' "$project" > "$work/project"
compose=(docker compose -p "$project" -f ops/single-host.compose.yaml)
"${compose[@]}" config --quiet
"${compose[@]}" up --detach --wait --wait-timeout 150
curl --fail --silent --show-error http://127.0.0.1:8080/ready
"${compose[@]}" port runtime 8080 | grep -Fx '127.0.0.1:8080'
"${compose[@]}" logs --no-color runtime | grep -F 'Guest startup test passed'
python3 -B qualification/hetzner/pilot.py exercise "$work/evidence.json" | tee "$work/exercise.log"
docker top "$("${compose[@]}" ps -q runtime)" -eo uid,pid,comm | tee "$work/idle.txt"
```

Inspect the process list. The launcher, server and worker should run as UID 10001. No guest should remain after completion. The startup probe itself boots a guest before serving. Record that separately from the two verification commands.

### 3. Restart and recover by ID

```bash
"${compose[@]}" stop
"${compose[@]}" up --detach --wait --wait-timeout 150
python3 -B qualification/hetzner/pilot.py resume "$work/evidence.json" | tee "$work/resume.log"
```

The client uses loopback only. It refuses to start the exercise on populated trees or overwrite a record. The first phase writes synthetic data. The resume phase compares the recorded receipt before replaying the exact repair event. If interrupted, inspect the existing runs and receipts before attempting another exercise. Use a fresh project for a clean repeat.

## Decision gates

| Gate | Evidence required |
| --- | --- |
| Access | Invalid token receives 401. The published port is loopback only. The mandatory sandbox startup test passes and service processes drop privileges. |
| Repair | Native `hz-seed` writes `draft`. Guest check `hz-broken` returns exit 1 and a pinned diagnostic containing `draft`. Native `hz-repair` changes the file to `ready`. The previous check becomes stale. |
| Isolation | `hz-fixed` runs with a distinct Linux boot ID and clean guest temporary directory. Exit 0, current source and exact `ready` output are required. Neither check advances the source generation or leaks the scratch file into source. |
| Restart | Both `PASS exercise` and `PASS resume` appear. Source digest and generation, receipt, verification report and pinned output survive. Replaying the same repair leaves the source unchanged. |
| Idle | No guest survives publication. Record worker and owner memory separately from guest use. A running server still consumes resources. |

**All five gates green permits a private synthetic demo on this host.** Stop on any mismatch. Do not advertise a hosted sandbox replacement or general Linux compatibility from this result.

## Before real project data

- **Interruption.** On a separate disposable fixture, cancel a running command after a private write. Kill the worker during another attempt and check that the launcher restarts. Verify only the winning attempt can publish, the old result is rejected, and no cancelled bytes appear. Use the [recovery drill](../qualification/unkernel/jobs-recovery.md) for the stale-result test in its own harness. Generic jobs use separate provisioning.
- **Restore.** Drain admissions and stop the Compose service. Follow the [paired snapshot procedure](../ops/README.md#back-up-a-workspace-pair) on the mounted volume. Keep the manifest SHA-256 separately, transfer the verified pair off-host and restore to a new volume. Give UID/GID 10001 access. Start the same image in isolation, run `resume` with the saved record and verify a fresh command. Record elapsed recovery time and the latest recovered write. A restart on the original disk does not prove recovery from disk loss.
- **Rollback.** On the first failed trial, stop the project and preserve its volume, image ID and evidence. Never use `down -v`. For upgrades, retain the prior image and matching verified database pair. Fence the new writer and reconcile later writes before switching back. Never open a newer storage format with an unverified older binary.

## Cost gate for the agent release

- **Correctness comes first.** Require the [developer workflow](#developer-workflow-to-ship), recovery gates and agreed isolation level. Compare equivalent outputs under the same latency and reliability requirements. Never count a stale result as validation of a newer revision.
- **Prove runtime efficiency.** On the same host, report verified repairs per server-hour, CPU-seconds and GiB-seconds per verified repair. Establish the highest sustainable rate for each path. At low load equal throughput is expected. Record unused capacity without assigning it hypothetical revenue.
- **Prove customer savings.** At the intended arrival pattern, compare total recurring infrastructure cost per verified repair against the least expensive comparable sandbox. Include unused host capacity when actually reserved, shared services, retries and storage. Replace the earlier monthly-price illustration with measured usage. Keep a separate record of actual trial spend.
- **Decide.** Higher or equal cost, unresolved uncertainty, missing evidence or broken guarantees mean hold. A lower price caused solely by infrastructure procurement cannot support a runtime efficiency claim. Use 3× more verified repairs per dollar as an engineering target. A 10× advantage remains a longer-term hypothesis. Neither is a measured result.

Use the [benchmark decision rules](../qualification/hetzner/README.md#how-to-act-on-the-result) to select the next change. Limit any claim to the workloads, scale, trust boundary and versions actually tested.
