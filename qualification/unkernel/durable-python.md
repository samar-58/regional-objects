# An offline Python build on a durable workspace

**13 December 2026 · Keep Python opt-in for local qualification.** The [drill](durable_python.py) runs CPython 3.13.5 in a disposable Debian arm64 guest. The [worker](../../crates/worker/src/guest.rs) and [embedded host](../../guests/embedded/src/toolchain.rs) at `a28adc7` on `feat/offline-python` use verified blocks for both Python and Node. BusyBox remains the default.

## Reproduce

Use a trusted Unix host with Rust 1.100.0, Python 3.11+, `ar`, `curl` and Node 24.6+ for the SDK build inputs. Run from the repository root. The npm lockfile pins the SDK. The first builds fetch dependencies including V8. The preparation command alone downloads the guest disk, three Debian packages and a wheel. Give it a new destination. Use `--offline` with an already populated cache.

```sh
export RUSTUP_TOOLCHAIN=1.100.0
npm ci --ignore-scripts --prefix guest-shell
cargo build --release --locked --manifest-path guests/embedded/Cargo.toml
cargo build --release --locked -p regional-server -p regional-worker -p regional-replica
work=$(mktemp -d)
python3 -B qualification/unkernel/python_toolchain.py "$work/tools"
python3 -B qualification/unkernel/durable_python.py "$work/tools" > "$work/sqlite.json"
python3 -B qualification/unkernel/durable_python.py "$work/tools" --backend log > "$work/log.json"
```

Allow about two minutes per drill, including a real claim expiry. The harness uses loopback services, temporary credentials and private copies of both images for fault injection. No workload runs on the host Python interpreter. To use the profile on a worker, follow the [deployment instructions](../../crates/worker/README.md#offline-guest-and-external-agents). Keep the wheel separate from the runtime files. The [guest packaging notes](../../guests/embedded/README.md#execution-boundary) apply when moving the executable.

## Inputs and limits

The [manifest](../../profiles/python/toolchain.json) pins the runtime, Debian disk, kernel, SDK core, package archives, lockfile, wheel, shared layer and guest memory. [Preparation](python_toolchain.py) reads the verified Debian packages without installing them or running their scripts. It selects the interpreter and regular files under `usr/lib/python3.13`. Two symlinks are omitted, the alternate sysconfig module name and `sitecustomize.py`. The resulting 655 files occupy 22,594,201 bytes including a 64 KiB JSON index. A fresh download and a separate cached build produced identical images.

The [worker](../../crates/worker/src/toolchain_image.rs) hashes each whole image, checks every requested 128 KiB block and transfers it over the guest pipe. The [mount](../../guests/embedded/src/runtime-mount.mjs) confines reads to one indexed file. Linux gets a read-only `/opt/tool`, writable `/work`, disposable scratch space and no guest network device. The worker and child agree on a manifest digest before boot. The fingerprint also covers the embedded binary and execution settings. The project root separately pins the actual files used in an attempt.

The [fixture](fixtures/python/catalog.py) checks the SHA-256 of a pure Python wheel against [requirements.lock](fixtures/python/requirements.lock) before importing it directly from the tenant layer. The probe exercises a relative workspace symlink, OpenSSL and an in-memory SQLite query as uid 1000. It checks that the tool mount rejects writes and the next guest has fresh scratch space. This qualifies one wheel and selected standard library modules. Third-party native extensions, arbitrary symlinks, build backends, install scripts, pip, virtual environments and complete distribution compatibility remain untested. No host source directory, package registry or provider credentials enter the guest.

## Recovery checks

- Three [tests](fixtures/python/check_catalog.py) cover numeric ordering, prerelease filtering and normalization. Removing the filter fails only the prerelease case. Repair restores the original file and root. Every instrumented call checks its receipt replay, generation, exit code, output and exact pinned diff.
- The build writes a timestamp-stable `dist/catalog.pyz`. Running it prints `release 1.10`. The harness reads the archive through the owner, checks the single entry and compares the file and root after restarting the owner and worker with a relocated toolchain. A private wheel edit stops the build. The peer still builds the same archive using its original dependency.
- A loopback relay holds a staged edit through cancellation. A corrupt staged blob and one-byte changes to either runtime image cause exit 125 with no file changes. After a worker and owner crash, the original Python append publishes once on attempt two. The original Python worker cancelled an interrupted BusyBox call. With [worker routing](worker-selection.md), the Python worker leaves that retry pending and the drill cancels it through the client API. Replaying the three late results changes no state. No child remains after the drill.

## Local measurements

The [SQLite report](durable-python-sqlite.json) and [three-replica log report](durable-python-log.json) match on all 17 instrumented calls' roots, diffs, exit codes and staging counters. Both produced archive SHA-256 `fa0a832b0c496e2844bc0049ce955be7512f4f3cd2c97c17199c95a3677ae39e`. Both used local SQLite artifacts on one 8 GiB Apple M2 running macOS 26.0.1. The log ran first. The release builds used Rust 1.100.0, tiered Wasm, arm64 JIT, 128 MiB guest RAM and the macOS sandbox with a 768 MiB sampled child RSS guard.

| Owner | Cold tests, median / p95 (ms) | Warm tests, median / p95 (ms) | Peak guest RSS (MiB) | Peak worker + guest RSS (MiB) | Idle worker RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 5,903 / 5,952 | 5,432 / 5,586 | 281.41 | 298.91 | 17.64 |
| Replicated log | 5,945.5 / 5,965 | 5,648 / 5,864 | 278.59 | 296.56 | 17.44 |

Each latency cell covers two successful three-test runs from submission to observed completion. Nearest-rank p95 is the larger sample. Each cold worker scanned 100,385,433 bytes to build indexes. Warm workers reused the indexes. Every test command got a new guest and requested 23,986,176 image bytes. The reports separate queue, claim, image preparation, spawn, startup, compilation, boot, command and publication. Workspace and image requests overlap execution. Memory samples every 75 ms can miss peaks and count shared pages twice. Totals exclude the owner, replicas and harness.

For each backend the recorded staging counters total 546,459 logical bytes read, 3,950 new bytes stored and 38 cache hits. The repair stored zero new bytes. These totals exclude imports, interrupted calls and recovery. The logs demonstrate recovery on one physical machine. They give no cross-host durability or throughput guarantee.

The existing [Node recovery drill](durable_node.py) also passed again on SQLite with these binaries, including its verified-block and eager-mode retry checks.

## Rollout

Keep the 20-second command and 30-second supervisor limits. Qualify Linux isolation, peak concurrency and deployment memory before offering this profile to untrusted users. Drain claims before changing the guest, profile or execution settings. To roll back, deploy the previous matching worker and guest and remove `python_toolchain`. The project files and storage format remain unchanged. Use a matching Python worker to run the project again.
