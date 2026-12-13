# One-byte edits in a mounted workspace

**13 December 2026 · Adopt range reads and incremental staging.** Editing one byte of an 8 MiB file now loads one 256 KiB chunk. The worker reuses the other 31 chunk digests. Cold fetches and staging fell by 96.8%. Storage growth stayed the same because the previous store already deduplicated those chunks.

The [harness](workspace_chunks.py) runs an offline Linux shell through a real owner, worker and mounted `/work`. The [SQLite baseline](workspace-chunks-before.json) at `33c25b7` records the original behavior on branch `perf/workspace-chunks`. The [SQLite](workspace-chunks-sqlite.json) and [three-replica log](workspace-chunks-log.json) runs at `974c698` use the [new file implementation](../../crates/workspace/src/file.rs). Both authorities use local SQLite for artifacts. All runs share the same guest executable, execution fingerprint and initial workspace root.

## What changed

Each cell reports logical bytes **per edit**. All five observations for each worker state agreed. Both updated backends returned the same counts.

| Worker operation | Before, cold | After, cold | Before, warm | After, warm |
| --- | ---: | ---: | ---: | ---: |
| File data loaded into the attempt | 8,388,608 | 262,144 | 8,388,608 | 262,144 |
| Artifacts fetched on cache misses | 8,391,494 | 265,030 | 0 | 0 |
| Artifacts submitted for storage | 8,391,494 | 265,030 | 8,391,494 | 265,030 |
| Existing data reread to check duplicates | 8,126,464 | 0 | 8,126,464 | 0 |
| New data stored | 265,030 | 265,030 | 265,030 | 265,030 |

Each edit added three objects. One chunk accounts for 262,144 bytes. The ordered chunk manifest and root directory account for 2,886 bytes together. The warm worker had three cache hits, down from 34 because it never looked up the 31 untouched chunks. Cold workers had zero hits. The counters exclude image reads, the owner's independent verification reads, database pages, journals and filesystem caches. Fetched and staged bytes include manifest bodies. Stored bytes are a subset of staged bytes.

The fixture has 32 distinct chunks. The guest runs `dd` with `conv=notrunc` at offset 4,198,400 and reads the byte back. Each pair starts a new worker and runs the second call on that worker. Every call gets a new guest and writes a different letter. Between calls the owner restores the initial checkpoint and advances the generation. The owner stays up and the OS file cache remains intact. A full replacement or an editor that saves by renaming a fresh file can still stage the entire file.

## End-to-end results

Median / nearest-rank p95 in milliseconds. With five calls in each row the p95 is the largest observation. The baseline ran first. Scheduling and the 75 ms polling interval affect wall time. Execution spans the claim reply through the publication request. Workspace RPC time is part of guest execution and excludes final staging.

| Authority and worker | Queue | Execution | Workspace RPCs | Publication | Submission to observed completion |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite baseline, cold | 526 / 565 | 693 / 740 | 34.77 / 39.95 | 2 / 2 | 1,289 / 1,316 |
| SQLite updated, cold | 541 / 615 | 598 / 666 | 1.78 / 3.40 | 2 / 2 | 1,219 / 1,297 |
| SQLite baseline, warm | 255 / 288 | 477 / 493 | 1.56 / 1.82 | 2 / 2 | 740 / 825 |
| SQLite updated, warm | 305 / 381 | 428 / 439 | 0.31 / 0.32 | 2 / 2 | 813 / 833 |
| Log updated, cold | 548 / 584 | 604 / 716 | 1.66 / 4.74 | 2 / 3 | 1,210 / 1,373 |
| Log updated, warm | 321 / 392 | 468 / 637 | 0.35 / 0.40 | 2 / 2 | 820 / 1,012 |

SQLite execution fell by 95 ms cold and 49 ms warm at the median. Warm end-to-end time rose by 73 ms. Median warm queue time rose by 50 ms. The small sequential sample supports the reduction in artifact work. It does not establish a general end-to-end speedup.

On the updated SQLite worker, median cold / warm preparation took 187.4 / 2.2 ms, process launch 2.0 / 2.5 ms, compilation 12 / 12 ms, kernel creation 25 / 25 ms and the command 278 / 279 ms. The first workspace request arrived 554 / 379 ms after preparation began. Each successful call made 13 workspace requests. These intervals overlap. The raw reports include per-call admission, claim, startup, image and workspace timings.

### Sampled memory

Median / p95 in MiB on an Apple M2 with 8 GiB RAM running macOS 26.0.1. Each attempt had one guest and every idle sample had zero. Worker and guest peaks can occur at different times. Combined RSS can count shared pages twice. Samples exclude owners, replicas and the harness and can miss brief peaks.

| Authority and worker | Peak worker RSS | Peak guest RSS | Peak combined RSS | Idle worker RSS |
| --- | ---: | ---: | ---: | ---: |
| SQLite baseline, cold | 36.47 / 37.33 | 198.30 / 200.95 | 220.16 / 222.39 | 36.47 / 37.31 |
| SQLite updated, cold | 20.72 / 21.06 | 194.05 / 201.08 | 211.11 / 218.55 | 20.72 / 21.06 |
| SQLite baseline, warm | 36.70 / 37.56 | 195.12 / 197.53 | 231.20 / 234.19 | 36.70 / 37.56 |
| SQLite updated, warm | 20.83 / 21.25 | 193.98 / 196.92 | 213.73 / 217.73 | 20.09 / 21.25 |
| Log updated, cold | 20.89 / 21.08 | 191.81 / 194.75 | 209.02 / 212.08 | 20.89 / 21.08 |
| Log updated, warm | 20.95 / 21.16 | 194.47 / 197.22 | 213.64 / 217.86 | 19.16 / 20.61 |

## Correctness and limits

All 20 updated edits completed on attempt one. Each produced the same root, generation, single-path diff and full file hash as its baseline edit. The harness checked all 8 MiB after both publication and restore and replayed the admission receipt. A separate cold worker on each backend wrote a private file, then read a damaged chunk while the shell suppressed the error. Both calls returned exit 125 with an empty diff. The generation advanced once and the original root survived.

The worker verifies the manifest and each fetched part. It reuses untouched references from the pinned manifest without rereading their bodies. Damage in an untouched part can therefore surface on a later read or backup check. Duplicate checks still apply to submitted bytes. The [regression tests](../../crates/workspace/tests/chunks.rs) cover writes across boundaries, failed writes, sparse growth, truncation, renames, dependency layers and forks. Small files and older single blobs load whole. The 8 MiB file limit, 64 MiB resident data budget and 16 MiB artifact cache remain in force.

The full workspace suite passed 412 Rust tests with nine ignored. Formatting, Clippy, [snapshot tests](../../ops/test_workspace_snapshot.py) and the [upgrade drill](../../ops/upgrade/drill.py) passed. The [workspace restart drill](../../ops/demo/workspace.py) and [offline Node recovery drill](durable_node.py) passed with both authorities. After worker loss each backend published one append on attempt two and rejected four late results. The [loopback S3 drill](../../docs/workspace-s3.md#local-recovery-drill) passed with Moto 5.1.17, including an interrupted upload, a fork and corruption rejection.

**Rollback.** No storage or pipe format changed. Drain active calls and restore the previous worker to return to whole-file buffering. Keep the same guest and matching authority and artifacts. The older worker can consume the same roots at the earlier resource cost.

**Follow-up.** The [SQLite recovery drill](workspace-recovery.md) restored a private edit to a shared layer, a peer and a fork on a fresh Ubuntu VM with empty worker caches. Independent hardware remains untested. Keep online collection disabled pending a reachability proof.

## Reproduce

Use the [offline Node prerequisites](durable-node.md#reproduce) and Rust 1.100.0. The [pinned manifest](embedded/src/node-toolchain.json) fixes the Linux arm64 Node v25.9.0 profile, Debian, SDK, kernel and dependency integrity. The toolchain supplies the shell and `dd`. The command itself runs no Node tests. The guest uses 192 MiB of Linux RAM, tiered Wasm, arm64 JIT, the macOS sandbox and a sampled 768 MiB process guard. The fixture excludes the same oversized SDK Wasm file as the Node drill.

Run from the repository root. The preparation step can use `--offline` with a populated download cache. For a fresh baseline, run the build and SQLite measurement at `33c25b7` without `--baseline`. With the updated worker the optional comparison flag checks the same number of edits against a supplied report.

```sh
export RUSTUP_TOOLCHAIN=1.100.0
npm ci --ignore-scripts --prefix guest-shell
cargo build --release --locked --manifest-path qualification/unkernel/embedded/Cargo.toml
cargo build --release --locked -p regional-worker -p regional-server -p regional-replica
work=$(mktemp -d)
dir=qualification/unkernel
python3 -B "$dir/node_toolchain.py" "$work/images"
python3 -B "$dir/workspace_chunks.py" "$work/images" --baseline "$dir/workspace-chunks-before.json" > "$work/sqlite.json"
python3 -B "$dir/workspace_chunks.py" "$work/images" --backend log --baseline "$dir/workspace-chunks-before.json" > "$work/log.json"
python3 -B "$dir/durable_node.py" "$work/images" > "$work/recovery-sqlite.json"
python3 -B "$dir/durable_node.py" "$work/images" --backend log > "$work/recovery-log.json"
```
