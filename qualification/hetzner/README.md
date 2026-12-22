# Agent execution benchmark on Hetzner

**Status · single-slot driver available.** The [benchmark](benchmark.py) runs the container control and existing Unkernel route separately. The [local macOS diagnostic](macos-diagnostic.json) passed ten Unkernel repairs and a separate repair with a 30-second wait. It used debug server and worker binaries with a release guest. Real Docker, paired Linux measurements, the native worker adapter and provider economics remain open. The [BusyBox pilot](pilot.py) covers service restart. See the [release plan](../../docs/hetzner-pilot.md) for deployment and recovery.

**Question.** For the same machine and service quality, how many correct, recoverable agent tasks can we finish per hour? Which implementation delivers those tasks for the least money at the demand customers actually generate?

## What to compare

Use the same Hetzner instance exclusively for the entire sequence. Run the variants separately. Keep the same CPU and memory ceiling, disk, kernel, region, input bytes, tool versions, network policy, deadlines and test driver. Record CPU model and steal time on shared vCPUs. No host credentials or network access inside the workload. Use only reviewed synthetic projects.

| Path | Work performed | What it establishes |
| --- | --- | --- |
| A · Conventional container | Run native x86-64 Bun in an unprivileged Linux container. Let one session serve related commands and stop or pause during waits. Persist source, request identity and results outside the container. | Best realistic self-hosted sandbox baseline. Compare a warm session with stop-on-idle and retain the cheaper valid policy. |
| B · Current runtime | Rust file operations, private workspace forks, embedded V8 and Unkernel with the pinned Linux ARM64 Bun profile. | Cost and capacity of the existing design, including ARM64 translation. |
| C · Runtime with native execution | Keep B's owner, queue, scheduler, tool routing and publication. Run the same native Bun image as A in an isolated ephemeral container for each execution. | Incremental cost of the execution path. B versus C includes workspace transfer, boot, architecture and runtime differences. Time them separately. |

A must recover the same inputs and outputs after reconnect and enforce equivalent publication and cancellation guarantees. Charge its persistence, orchestration and cleanup. A raw command without those guarantees is useful as a timing floor only. Compare equivalent trust boundaries. This test cannot establish hostile tenant isolation.

For C, start at the [worker tree execution branch](../../crates/worker/src/guest.rs#L826) and [WorkspaceShell contract](../../crates/driver/src/lib.rs#L131). Preserve native file tools. Materialize the pinned test tree into a private scratch directory, run with bounded resources and import only validated changes through the normal tree and attempt checks. Include staging and cleanup time. Give C its own image fingerprint and route. Reject unsupported filesystem features explicitly. Never pass the worker's storage directory, credentials or a Docker socket into workload code. The first adapter is for qualification only.

## One completed repair

One task starts with a broken multi-file project. The client observes the expected failing boundary test, waits for a scripted decision, reads and repairs one file, then submits a test and build against the new revision. The client saves the request and job ID before submission and disconnects after admission. It changes the source again, reconnects by ID and verifies the earlier artifact against its pinned revision. Check that the later edit survived and the report says the earlier output is stale. A follow-up current-head check belongs to the developer acceptance test and must be identical across variants if included in timing.

One verified repair earns **one** success. The expected failed test, edit, retry, reconnect and output reads are part of its cost. A late result, wrong bytes, lost newer edit, missing artifact or duplicate publication earns zero. Separate intentional cancellations and fault drills from the normal throughput cohort. Include their costs at the specified frequency when modeling production demand.

### Run the first comparison

The [driver](benchmark.py) generates a trace from the [fixed repair](repair.py). Commands come from the checked-in fixture. The seed namespaces job IDs. `--interval-ms 0` offers the entire batch at once when the adapter becomes ready. Positive intervals schedule arrivals from that same instant, independently of completions. A single slot serves them in order. The deadline includes queueing. The scripted wait holds that slot, so this first experiment cannot estimate multi-tenant utilization during model waits.

Run the offline tests from the repository root with Python 3.11+. The optional native fixture test needs Bun 1.3.1 and `sha256sum`. It uses a Docker CLI double and runs only the two checked-in commands in a temporary directory. Never use its timings for a comparison.

```bash
python3 -B -m unittest discover -s qualification/hetzner -p 'test_*.py' -v
python3 -B qualification/hetzner/benchmark.py --help
```

For a paired trial use a clean checkout on the same otherwise idle x86-64 Ubuntu 24.04 host. Run the following blocks in one Bash session as a trusted operator with access to the local system Docker Engine and sudo. Use cgroup v2 and Docker's systemd driver. Stop competing workloads first. Keep other Docker clients and containers off the host. Record the instance type, region, disk, cache preparation, rate source and actual rental period separately.

```bash
set -euo pipefail
umask 077
test -z "$(git status --porcelain)"
test "$(uname -m)" = x86_64
test "$(docker info --format '{{.CgroupVersion}} {{.CgroupDriver}}')" = '2 systemd'
test -z "$(docker ps -q)"
evidence=$(mktemp -d "$HOME/ro-benchmark.XXXXXXXX")
printf 'Evidence directory %s\n' "$evidence"
export RUSTUP_TOOLCHAIN=1.100.0
npm ci --ignore-scripts --prefix guest-shell
cargo build --release --locked --manifest-path guests/embedded/Cargo.toml --features require-linux-sandbox
cargo build --release --locked -p regional-server -p regional-worker
python3 -B qualification/unkernel/bun_toolchain.py "$evidence/tools"
docker pull --platform linux/amd64 oven/bun:1.3.1
image=$(docker image inspect --format '{{.Id}}' oven/bun:1.3.1)
```

The shell function creates a new accounting slice for every block. The operator must be able to read the service counters. If the host uses a different service layout, locate the actual daemon groups first. Never include a parent alongside one of its descendants.

```bash
common=(--count 10 --seed 1 --interval-ms 0 --wait-ms 0 --deadline-ms 90000)
services=(--service-cgroup /sys/fs/cgroup/system.slice/docker.service
          --service-cgroup /sys/fs/cgroup/system.slice/containerd.service)
run_repair_block() {
  local label=$1 slice
  shift
  slice="robench$(openssl rand -hex 6).slice"
  sudo systemd-run --scope --slice="$slice" -p CPUAccounting=yes \
    -p MemoryAccounting=yes -p IOAccounting=yes \
    setpriv --reuid="$(id -u)" --regid="$(id -g)" --init-groups --reset-env python3 -B qualification/hetzner/benchmark.py \
    "$@" --slice "$slice" --out "$evidence/$label" "${common[@]}"
}
run_repair_block warm container --policy warm --image "$image" "${services[@]}"
run_repair_block embedded unkernel --bun-tools "$evidence/tools"
run_repair_block stop container --policy stop --image "$image" "${services[@]}"
cmp "$evidence/warm/manifest.json" "$evidence/embedded/manifest.json"
cmp "$evidence/stop/manifest.json" "$evidence/embedded/manifest.json"
for label in warm embedded stop; do
  python3 -m json.tool "$evidence/$label/report.json"
done
```

For a local diagnostic, omit the slice, daemon groups and price. Use the [Bun preparation steps](../unkernel/durable-bun.md#reproduce) to create the tools directory and binaries. Add `--bin-dir target/debug` for existing debug server and worker builds. Use a new output directory for every invocation.

```bash
python3 -B qualification/hetzner/benchmark.py unkernel --bun-tools "$work/tools" --out "$work/diagnostic"
```

### Reading a block

- **Inputs.** Compare the full `manifest.json` across paths. It includes the entry commands, project, patch and expected output hashes, arrival schedule and accepted attempt. Only first-attempt completions qualify. A worker lease retry remains real work even if it disqualifies a repair.
- **Outcomes.** `outcomes.jsonl` records one row per scheduled repair with queue delay, stage times, admission IDs, observed receipts, source freshness, artifact digest or failure. Check both job statuses and the preserved later edit. The bundle hash must be stable within a block. Across architectures compare behavior and exact result bytes. An interrupted block with no final report is unusable.
- **Quality.** `report.json` includes setup, final shutdown, observed jobs, launches, binary or image identity, checkout and host metadata. The observation window runs from adapter setup through shutdown, including scripted waits and idle gaps. It includes the Bun builds and excludes host binary compilation, image downloads, manifest generation and final deletion of the temporary directory. An infinite p95 or undefined cost per success is encoded as `null`. The first rehearsal exits nonzero on any unsuccessful task, failed quality gate or invalid requested measurement.
- **Coverage.** The [sampler](meter.py) checks driver, owner, worker and Docker container membership and looks for the embedded guest in the driver scope. It requires both Docker daemons in the supplied service groups on A. Launches on B count completed guest log records and can miss crashes. Inspect the host CPU residual and steal time for unexplained work. The memory integral uses 100 ms samples, including daemon idle memory on A. Peaks are lifetime values per group. Reported disk growth covers the private workspace before removal and excludes Docker storage. Missing roles, counters, resets, OOM kills or a sampling gap above 500 ms invalidate resource accounting. Verify coverage and idle processes on Linux before drawing conclusions.
- **Money.** No price is assumed. An optional positive `--host-usd-hour` calculates a normalized host-only allocation for a metered block. A run without valid counters omits this estimate. Keep the full rental bill and production demand model separate. Only compare blocks that pass the same quality and accounting checks.

The [container control](container_control.py) persists input and output bytes and request identity in SQLite outside the bind mount. Warm mode keeps the sandbox alive between the test and build. Stop mode removes it after each command. The [embedded adapter](embedded.py) uses the real loopback jobs API and direct SQLite worker with the default tiered Wasm Bun profile. Both paths reopen saved tickets and check replay. This exercise covers client reconnect within a live block. Owner restart, worker death, lease recovery, independent tenant concurrency and hostile inputs require separate trials. Introduce C only after this paired Linux run succeeds.

## Trial design

These are proposed starting parameters for a private experiment. Record changes before collecting results.

- **Separate workloads.** Run 100 paired file edits to measure guest avoidance, the repair above as the primary task, and a build-heavy check using the [offline React project](../unkernel/fixtures/react/) with prepared dependencies. Add an independent representative repository before generalizing. Keep cohorts separate until actual customer traces provide weights. A fast edit cannot offset a broken build.
- **First pass.** Use one job slot per variant. Start with 10 repairs per path, no artificial wait. Verify the expected failure, successful build, exact output and no live guest after completion. Profile startup, staging, command, publication and retrieval separately. Record cold first use and warm dependency caches independently.
- **Capacity.** Sweep 1, 2 and 4 slots within the same total host budget. Run separate test tenants with one queue and source each. The [scheduler](../../crates/worker/src/schedule.rs#L97) admits one active turn per tenant per worker, and [each queue](../../docs/jobs.md#provision-a-queue) accepts one outstanding job. The single-slot personal launcher remains the smoke configuration. Raising a worker count alone cannot test this matrix.
- **Demand.** Increase offered work in steps until quality falls below the proposed gates or the backlog grows across consecutive windows. Retest the highest passing step for 30 minutes with no growing backlog. Use the confirmed rate as sustainable capacity. Schedule arrivals independently of completions. Then replay identical low, normal and burst traces, including no wait and a 30-second simulated model wait outside the guest. For initial synthetic demand, use 25% and 70% of the container control's sustainable arrival rate, then 2× the normal rate for a one-minute burst. Replace these with customer arrivals for the commercial decision. Measure actual queue age and release of guest and worker resources during waits.
- **Repeatability.** Rotate A/B/C, B/C/A and C/A/B over at least three matched blocks. Reset workspaces between blocks and use identical cache preparation. Target at least 100 offered repairs per path per decision condition per block. Use different times of day on shared hardware. Run longer if the ranking changes. Keep cold-start samples and all failures visible. Rotate queues and export evidence before [retention limits](../../docs/jobs.md#submit-and-inspect) apply.
- **Quality.** Proposed normal-load gates are ≥99% verified repairs by 90 seconds from scheduled arrival and p95 ≤30 seconds excluding only the scripted wait. Preserve existing per-command limits. Count failed and missing tasks as deadline misses and include queue delays. Report p95 across offered tasks with failures treated as infinite latency. Any wrong revision, duplicate publication or leaked private write disqualifies the path. Validate restart, delayed publication, rollback and cancellation separately using the [pilot gates](../../docs/hetzner-pilot.md#before-real-project-data).

## Scorecard

Use the entire observation window, including warmup when part of service startup, gaps, retries and final drain. Measure idle baseline separately. Record build SHA, image digests, host configuration, billing interval, cache policy, offered work, admitted work, attempts, correct completions, timeouts, cancellations, errors, skipped arrivals and resource data per block.

| Metric | Calculation |
| --- | --- |
| Verified repairs per server-hour | Verified repairs divided by total server-hours consumed, including idle time during the trace |
| CPU-seconds per repair | Total CPU usage delta in seconds divided by verified repairs |
| GiB-seconds per repair | Integral of cgroup memory usage in GiB over seconds divided by verified repairs |
| Infrastructure cost per repair | Total comparable spend for the workload window divided by verified repairs |
| Verified repairs per dollar | Verified repairs divided by total comparable spend in the same currency |
| Runtime efficiency gain | Candidate sustainable verified repairs per server-hour divided by A's, under the same quality gates |
| Customer cost advantage | Cheapest qualifying sandbox cost per verified repair divided by the candidate's |

Zero verified repairs fails the run. Report its spend and treat cost per success as unbounded. Never divide by attempted commands, assume every vCPU is fully occupied or multiply a nominal hardware discount by an estimated speedup.

For repeatable host tests, report throughput first. A fixed host price cancels in the throughput ratio when configurations and observation periods match. For a normalized cost estimate, charge the same server-hour rate for actual host time occupied by each variant. Keep that estimate separate from the actual invoice for renting the test server. Avoid charging CPU and memory a second time on a bundled server.

For customer economics, run the same trace against the smallest viable managed sandbox with realistic pause or shutdown behavior. Include any external state service needed for recovery. Record provider, region, plan, billing increments, usage records, storage, IPs, egress, backups, required fees, discounts and currency conversion date. Compare at equal demand over the same horizon. Charge idle provisioned capacity once. For a shared fleet, show measured allocation and reconcile to the fleet bill. Model additional hosts only from validated capacity. Report labor and introductory credits separately. Exclude identical model charges and include any measured difference.

## How to act on the result

| Evidence | Next decision |
| --- | --- |
| B beats A and either wins against C or ties C within noise | Keep the existing engine for that workload. Avoid another production backend. |
| C beats A and B materially on builds and passes the same gates | Evaluate a hardened native Linux build route. Retest the packaged path with its real isolation and staging costs. |
| Both runtime paths lose to A | Profile workspace transfer, queueing, publication and guest startup. Change the largest measured contributor and rerun the identical trace. |
| Hardware efficiency wins but managed execution is cheaper at actual demand | Hold the cost-led launch. Test smaller allocations or on-demand execution. |
| Different blocks disagree or a cheaper equivalent competitor remains untested | Mark the comparison inconclusive. Gather more evidence before making a savings claim. |

The final report must name the workload, winning configuration, sensitivity to utilization, measured savings range and known exclusions. Report both the per-block range and paired differences. Require a consistent advantage across matched blocks that exceeds observed run-to-run variation. A tie or a failed quality gate gives no basis for a cheaper-runtime claim.
