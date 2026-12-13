# Two Bun tenants under a shared Linux budget

**13 December 2026 · Local evidence only.** On both [SQLite](linux-neighbors-sqlite.json) and the [replicated log](linux-neighbors-log.json), one guest hit its own memory limit while another tenant published successfully. Both completed the next round on the same worker. The [drill](linux_neighbors.py) at `fdd2b5d` on `feat/linux-tenant-budgets` ran in the same [Ubuntu arm64 VM](linux-toolchains.md#measurements) as the single-guest experiment.

## Setup and results

The parent scope covered the driver, owner, replicas when present, worker, two guests and their charged file cache. It allowed two CPUs, 768 MiB of memory, zero swap and 128 tasks. One worker had two execution slots and grants for both tenants. Each guest had a one-CPU quota, 200 MiB limit, no swap and 32 tasks. The 200 MiB value made the pressure case reproducible on this machine. It is specific to this Bun fixture.

Each tenant had a separate credential, a copy of the same dependency in its tenant pool and an agent named `demo`. Both agents started at the same digest on a shared SQLite artifact database. Before each round the harness queued both requests with discovery paused. It checked for concurrent guest processes with seccomp filter mode and no-new-privileges. Each command wrote a tenant-specific marker before running the [four Bun tests](durable-bun.md#checks).

1. Both control calls ran successfully. Each tenant read its own published marker.
2. The north command also requested 56 MiB of guest scratch space before the tests. The kernel reported an OOM kill in one guest leaf. North received exit 125 and retained its previous marker and workspace digest. South passed the tests and published its new marker. The parent recorded no OOM kills of its own.
3. Both tenants passed again with fresh guests. Every call completed on the first attempt, advanced the generation exactly once and replayed the same admission receipt. All six calls per backend used a single execution identity. Reads using the other tenant's published root returned HTTP 409 after each round.

| Owner | Parent peak (MiB) | Parent peak tasks | Peak sampled worker + guests RSS (MiB) | Overlap samples, control / pressure / recovery | South completion in pressure round (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 560.13 | 19 | 488.72 | 19 / 18 / 17 | 2,839 |
| Replicated log | 563.82 | 49 | 472.49 | 24 / 12 / 18 | 2,059 |

The kernel measured parent peaks across the whole drill including setup. Worker and guest RSS samples cover overlapping commands only, may miss short peaks and can count shared pages twice. The driver polls about every 75 ms. Wall times start before queuing the pair and end when the driver observes each result. These are individual samples. Guest slots can be assigned in either order. The report attributes results by tenant through the owner and records slot counters separately. Both leaves were empty after each round. The harness removed them between rounds to measure new peaks.

## Reproduce

Use the release binaries and prepared Bun profile from [the Linux instructions](linux-toolchains.md#reproduce). Run from the repository root under an unprivileged systemd user manager.

```sh
for backend in sqlite log; do
  systemd-run --user --scope -p Delegate=yes -p CPUQuota=200% -p TasksMax=128 \
    -p MemoryMax=768M -p MemorySwapMax=0 \
    python3 -B qualification/unkernel/linux_neighbors.py "$work/bun" --backend "$backend" \
    > "$work/linux-neighbors-$backend.json"
done
```

**Keep worker grants consistent.** In an exploratory run two workers had disjoint grants and shared a ready queue. One cancelled an ungranted call before claim. The [scheduler](../../crates/worker/src/schedule.rs) selects ready tenants before the [worker](../../crates/worker/src/main.rs) checks capability. Separating worker grants alone cannot route work to distinct profiles. The measured experiment uses a single worker for both tenants and exercises recovery without a worker restart.

A separate macOS control reproduced the cancellation on both SQLite and the log with only one worker running. To repeat with the [Bun fixture](durable_bun.py), import the project for tenant `fixture`, submit a fresh file-writing command with workers stopped and check for a pending call. Start the external-mode worker with `tenants` set to `["other"]`. Both runs cancelled the pending command without an offline claim or workspace change. Stop the worker, restore the `fixture` grant and submit a new test command. The four tests passed on both authorities. This documents the current grant semantics. The cancellation is a risk when operators try to partition a queue by changing grants.

The existing Linux worker checks for normal commands, memory and task denial, resumption and worker loss also passed. A separate native sandbox test intermittently applied the filter during a helper thread's startup. The [test](embedded/src/isolation.rs) at `c76d4f4` waits for the thread to enter Rust before applying the unchanged filter. The failure reproduced once in 30 repetitions before the fix. All four embedded tests and 200 consecutive repetitions of the Linux sandbox test passed afterward.

Discard the temporary fixtures to roll back. No worker defaults or production policies changed. A single overlap on a local VM cannot establish sustained capacity, fairness, cross-host recovery or isolation for untrusted users. Repeat at higher concurrency on deployment hardware before setting admission limits.
