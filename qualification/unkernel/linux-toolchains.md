# Linux budgets for offline developer tools

**13 December 2026 · Keep developer profiles opt-in.** One guest at a time passed the pinned Node, Python and Bun workloads in a 256 MiB cgroup on a local Ubuntu arm64 VM. At 128 MiB each profile hit the memory limit. Keep the [small shell measurements](embedded/README.md#linux-isolation) separate. This gives a starting point for the next controlled experiment. It gives no capacity guarantee for a production host or an arbitrary project.

## Workload and checks

The [drill](linux_toolchains.py) at `6508673` on `feat/linux-toolchain-limits` uses the same verified images, fixtures and prepared dependency layers as the [six Node tests](durable-node.md), [three Python tests](durable-python.md) and [four Bun tests](durable-bun.md). Each profile gets a separate authority and local SQLite artifact database. The [SQLite report](linux-toolchains-sqlite.json) and [three-replica log report](linux-toolchains-log.json) each include the source revision, binary and manifest hashes, execution identities and individual calls.

For each profile the drill starts two deliberately constrained workers, then three fresh workers under the regular test budget. Each regular worker runs the locked tests twice at the same project root and builds in a peer. Every command launches a new Linux guest. The second test and build reuse the worker's verified image index. Each build must reproduce the control's SHA-256. Only the first build may add a file. The Node build writes a version file, Python writes an executable zip archive and Bun writes a bundle.

Each command gets a new cgroup leaf under a dedicated delegated scope. The harness reads the actual CPU quota, task and memory limits, swap setting, group OOM setting, peak bytes, peak tasks, throttling and limit events. It checks for a live process with seccomp filter mode and no-new-privileges during each successful call. After publication the leaf must be empty. Removing the empty leaf resets peak counters between samples. Normal production workers reuse empty leaves.

- With a 128 MiB memory budget and 32 tasks, the kernel recorded an OOM kill for each profile. With a 256 MiB budget and a one-task limit, the task controller denied thread creation. Both cases returned exit 125 and left the original workspace digest unchanged. Each command included a private write before the tests. A limit can fire before the shell starts.
- The normal budget was 256 MiB, zero swap, 32 tasks and one CPU with a 100 ms period. Each of the three policies had a distinct execution fingerprint. All regular calls succeeded on their first attempt. The worker observed the existing 20-second guest deadline and 30-second supervisor deadline.

## Measurements

An Apple M2 with 8 GiB RAM ran a disposable Lima 2.3.1 VM in plain mode without host mounts. The VM had three vCPUs, 3 GiB RAM, Ubuntu 24.04.5 LTS arm64, kernel 6.8.0-147-generic and Python 3.12.3. The locked release builds used Rust 1.100.0 with tiered Wasm compilation, the arm64 JIT and mandatory Linux sandboxing. The pinned profiles give Node and Bun 192 MiB of emulated RAM and Python 128 MiB. The outer cgroup accounts for the execution process. The owner, worker, replicas and test driver run outside that leaf.

| Owner | Profile | Cold tests (ms) | Warm tests (ms) | Build (ms) | Peak cgroup (MiB) | Peak guest RSS (MiB) | Peak worker + guest RSS (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite | Node | 5,970 / 6,061 | 5,359 / 5,684 | 4,666 / 5,022 | 214.16 | 268.86 | 279.32 |
| SQLite | Python | 10,528 / 11,167 | 10,207 / 10,918 | 7,789 / 8,445 | 166.48 | 221.54 | 229.91 |
| SQLite | Bun | 2,453 / 2,533 | 2,032 / 2,566 | 1,874 / 2,091 | 182.62 | 236.57 | 244.63 |
| Replicated log | Node | 5,449 / 5,478 | 5,232 / 5,407 | 4,131 / 4,274 | 216.44 | 271.59 | 280.04 |
| Replicated log | Python | 10,417 / 10,950 | 9,597 / 9,786 | 8,653 / 8,996 | 161.93 | 217.36 | 225.47 |
| Replicated log | Bun | 2,183 / 2,189 | 1,900 / 1,964 | 1,888 / 1,955 | 177.70 | 231.88 | 239.92 |

Times show median / p95. Memory columns show maxima across nine successful calls per row. Each guest used at most two host tasks. Idle workers held 7.80–10.55 MiB RSS between successful calls and had zero guests. The longest guest command took 10,377 ms. Every regular command recorded CPU throttling. Test on the target CPU before choosing admission limits.

Both authorities matched on all 33 calls' roots, generations, changes, attempts, exits and available staging counters. The SQLite run came first. Each profile's nine successful calls had the following totals per backend. Initial imports and toolchain image reads are separate.

| Profile | Logical workspace bytes read | Artifact bytes fetched | New bytes stored | Cache hits |
| --- | ---: | ---: | ---: | ---: |
| Node | 5,065,668 | 5,050,795 | 515 | 15 |
| Python | 611,775 | 211,653 | 881 | 24 |
| Bun | 25,277 | 18,283 | 2,459 | 36 |

Wall times run from submission through observed completion, including discovery. Three observations per cell make the nearest-rank p95 the maximum. Cold means a new worker. The VM and OS page cache remain in place. The JSON separates admission, queue, claim, preparation, startup, compilation, boot, command and publication. The cgroup peak is the kernel's high-water mark for charged memory. Process RSS includes resident mappings, which can be charged elsewhere. RSS sampled every 75 ms may miss short peaks or count shared pages twice.

## Reproduce

Use an unprivileged Linux account with the [delegated scope prerequisites](embedded/README.md#linux-isolation), `memory.peak`, `pids.peak`, Git, Python 3.11+, Rust 1.100.0, `ar`, `curl` and `tar`. Run from a checkout with the pinned [guest SDK build inputs](embedded/README.md#build-and-exercise). Build the Linux binaries on the target platform. The first build and host-side preparation can download dependencies. Use `--offline` with each preparation command once the verified inputs are cached.

```sh
export RUSTUP_TOOLCHAIN=1.100.0
cargo build --release --locked --manifest-path qualification/unkernel/embedded/Cargo.toml \
  --features require-linux-sandbox
cargo build --release --locked --no-default-features --features regional-server/log,regional-worker/log \
  -p regional-server -p regional-worker -p regional-replica
work=$(mktemp -d)
for profile in node python bun; do
  python3 -B "qualification/unkernel/${profile}_toolchain.py" "$work/$profile"
done
for backend in sqlite log; do
  systemd-run --user --scope -p Delegate=yes python3 -B qualification/unkernel/linux_toolchains.py \
    "$work" --backend "$backend" > "$work/linux-toolchains-$backend.json"
done
```

Use `--count` for additional independent test pairs and `--memory-mib` to vary the regular budget above 128 MiB. A lower memory footprint on another host could make the expected failure probe succeed. The drill treats that as a changed result. Inspect the local counters before choosing a budget. To roll back, discard the temporary fixtures. The drill changes no worker defaults, grants or storage formats. Drain active claims before changing an execution budget.

The next experiment should run multiple tenants under a shared parent budget, measure worker and guest memory together and verify that one constrained tenant cannot prevent a peer from completing. Repeat on deployment hardware before admitting untrusted projects.
