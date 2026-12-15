# Disposable V8 guests and single-use preboot

**16 December 2026 · Local qualification.** Keep one V8 isolate in one disposable process for each Unkernel attempt. Do not host several attempts or tenants in a shared V8 process. Reduce the cost around that boundary instead. Wake the scheduler when work arrives, snapshot trusted JavaScript at build time and optionally keep one [single-use BusyBox guest](../../crates/worker/README.md#single-use-busybox-preboot) ready after a shell command.

## Why one process per isolate

An exploratory [direct-runner study](isolate-sharing.json) at `b7dc422` compared the release guest with a temporary probe of the same Rust/V8 host. The probe was a source rewrite outside the checkout and is not maintained. Each attempt sorted a two-line file in a 64 MiB BusyBox guest with arm64 JIT on. The runs used an 8 GiB Apple M2 without the optional sandbox. The study excluded the queue, worker supervision, mounted files and publication. Each cell is the median of 24 rounds.

| Mode | Baseline Wasm | Tiered Wasm |
| --- | ---: | ---: |
| New process per attempt (probe control) | 209.5 ms | 213.7 ms |
| Shared process, new isolate, recompiled kernel | 199.8 ms | 201.5 ms |
| Shared process, new isolate, reused compiled kernel | 158.6 ms | 156.2 ms |
| Prebooted single-use process, after ready | 16.9 ms | 15.7 ms |

Keeping the process saved about 5%. Reusing compiled kernel code saved 24% to 27%, but only inside a long-lived process that runs isolates for many attempts. A fatal V8 error or a process-wide out-of-memory abort in that process would end every attempt it hosts. The worker's RSS guard, CPU limit, cancellation, macOS sandbox and Linux cgroup and seccomp policy all apply per process. Between isolates a shared process held 72 MiB with baseline Wasm and 141 MiB with tiered Wasm.

The prebooted process took about 198 ms to become ready. While waiting it held 99.6 MiB with baseline Wasm and 163.8 MiB with tiered Wasm. A reanalysis of all 54 [Linux toolchain](linux-toolchains.md) calls found a median of 330 ms from admission to claim. Process spawn plus kernel compilation took 40 ms. The queue, which the scheduler then polled every 500 ms, cost more than the guest.

## What changed

- Discovery wakes on a completed turn, on a local SQLite WAL write and on a new ready generation from the HTTP owner. The 500 ms scan remains as reconciliation. See the [worker guide](../../crates/worker/README.md) and the [ready-changes route](../../crates/server/README.md#internal-worker-api).
- The supervisor wakes when the guest closes its result pipe instead of polling every 100 ms.
- The embedded guest snapshots trusted web globals and links the SDK at build time. This removed about 33 ms per guest in the [startup comparison](../../guests/embedded/README.md#startup-snapshot).
- `preboot_idle_ms` keeps at most one ready guest per worker within the existing slot budget. It defaults to baseline Wasm, which needs about 64 MiB less memory while waiting.

## Preboot drill

The [drill](preboot.py) ran at `7db7d91` with debug server and worker builds and the release embedded guest. It used macOS isolation with a 128 MiB RSS guard, baseline Wasm, one worker slot, a 4-second preboot window and an 8 GiB Apple M2 on macOS 26.0.1 in Low Power Mode. Two tenants alternated BusyBox edits on mounted workspaces. Each command checked that no earlier command had left a file in `/tmp`, read its tenant's input, wrote a marker and printed the Linux boot ID. Timing runs from submission until the run leaves the active state. Each mode took six samples after one untimed warm-up. [Raw results](preboot.json)

| Authority | Cold median | Cold p95 | Prebooted median | Prebooted p95 | Waiting spare RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| Local SQLite | 420.6 ms | 429.2 ms | 104.4 ms | 112.5 ms | 98.0 MiB |
| HTTP owner | 435.4 ms | 436.9 ms | 75.3 ms | 91.6 ms | 98.0 MiB |

Each preboot pass recorded a miss for its warm-up and a hit for every later command. All 14 commands on each authority reported distinct boot IDs and advanced the workspace generation by exactly one. Replaying each send returned the original receipt. RSS was read from the worker's only child after the greeting arrived.

After the timed commands, the harness started a warm command that writes a private file and then sleeps, and cancelled it. The workspace kept its digest. The next guest could not see the file. The last spare expired after its window and the idle worker did not start another.

## Limits

These were serial, single-slot loopback runs on one Mac. The scripted alternation produced a hit for every command after the first. Real demand will miss more often. A lone request after a quiet period still starts cold. The spare exists only while every slot is free, but its memory counts against the host while it waits. Linux cgroup isolation, parent memory budgets and concurrent load remain unqualified for preboot. Repeat this drill on the deployment OS before enabling it there.

## Reproduce

Run from the repository root on a trusted macOS or Linux host with Python 3.11 or later.

```sh
npm ci --ignore-scripts --prefix guest-shell
cargo +1.100.0 build --release --locked --manifest-path guests/embedded/Cargo.toml
cargo build --locked -p regional-server -p regional-worker
python3 -B qualification/unkernel/preboot.py > preboot.json
```
