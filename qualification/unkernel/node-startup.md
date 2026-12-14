# Offline Node startup and memory

**13 December 2026 · Adopt verified image blocks for the opt-in Node profile.** Keep BusyBox as the default. On a warm worker, the median time from preparation to the first workspace request fell from 972 to 375 ms. Median peak guest RSS fell from 496 to 296 MiB. Every call still starts a fresh process. No idle guest remains.

These are local measurements on an 8 GiB Apple M2 running macOS 26.0.1. Branch `perf/verified-node-images` contains the worker experiment at `407a43b` and the separate SDK comparison at `20c572d`. The worker used Rust 1.100.0 release builds, tiered Wasm, arm64 JIT, a 192 MiB Linux guest, the macOS pure-computation sandbox and a sampled 768 MiB RSS guard. The [manifest](../../profiles/node/toolchain.json) pins Debian, Linux arm64 Node v25.9.0, the SDK, kernel and dependency inputs. The [original qualification](durable-node.md) describes the fixture and its single oversized dependency exclusion.

## Matched worker comparison

The [harness](node_startup.py) alternated which mode ran first across six pairs on SQLite. Each mode started a new worker, ran all six protocol tests, then ran them again on that worker. Both modes used the same release binaries, separate owners and identical project roots. All 24 calls passed on attempt one, preserved the input bytes and root, published one generation and produced an empty diff. Each mode read 119,064 logical workspace bytes, stored zero new bytes and recorded 30 artifact cache hits.

Each cell gives the median and nearest-rank p95 of six calls. The p95 is the largest observation. Cold means empty worker caches. Owners stayed up and OS file caches were left intact. [Samples and summaries](node-startup.json)

| Mode | Profile loading (ms) | First workspace request (ms) | Execution (ms) | Submission to observed completion (ms) |
| --- | ---: | ---: | ---: | ---: |
| Eager, cold | 692 / 784 | 994 / 1,954 | 3,293 / 4,225 | 3,879 / 4,799 |
| Blocks, cold | 264 / 271 | 559 / 571 | 2,924 / 3,126 | 3,506 / 3,756 |
| Eager, warm | 670 / 747 | 972 / 1,048 | 3,297 / 3,378 | 3,604 / 3,937 |
| Blocks, warm | 73 / 78 | 375 / 388 | 2,718 / 2,798 | 2,869 / 3,117 |

- Profile loading sums worker preparation and guest initialization through SDK profile selection. It excludes process launch. The first workspace timer spans preparation, spawn, guest startup and Linux work through the first tree request. Shell completion comes later.
- Execution runs from claim acknowledgment to publication request. It shrank by 579 ms on warm workers. The wall-time difference also includes scheduling. Median warm queue time was 293 ms eager and 96 ms with blocks. Admission and publication each took 2 ms in both warm groups. The relay and 75 ms polling interval add measurement overhead. The first eager cold start was unusually slow and remains in the data.
- With warm blocks, spawn took 2.7 ms, compilation 11 ms and kernel creation 23.5 ms at the median. The first workspace request came 295 ms into the JS runner. The 2,572 ms command interval includes waiting for Linux, 69 ms of image requests and about 0.4 ms of workspace requests. The eager command interval was 2,516 ms. These intervals overlap.
- A cold worker scans 197.35 MiB to build the indexes, taking about 202 ms including preparation. The guest then receives a median 79.5 MiB during testing. This increases cold logical image reads. A warm worker skips the scan and supplies 79.4 MiB. The edit and repair each fetched 4.5 MiB. These counts include block rounding and repeated reads and do not measure physical disk traffic.

| Mode | Peak guest RSS (MiB) | Peak worker + guest RSS (MiB) | Peak combined footprint (MiB) | Idle worker RSS (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Eager, cold | 474.2 / 501.4 | 489.0 / 518.9 | 450.1 / 462.5 | 15.2 / 17.5 |
| Blocks, cold | 301.4 / 313.4 | 318.8 / 330.8 | 266.1 / 274.6 | 17.4 / 17.6 |
| Eager, warm | 495.8 / 500.2 | 511.4 / 514.6 | 456.9 / 461.2 | 14.1 / 17.0 |
| Blocks, warm | 296.0 / 303.5 | 313.6 / 320.9 | 257.2 / 264.5 | 17.5 / 17.6 |

Darwin samples cover one worker and its direct child. Sampling can miss peaks and RSS can count shared pages twice. The combined footprint uses macOS physical memory accounting. Median warm idle worker footprint was about 7.7 MiB for both modes. The totals exclude owners, replicas, system file caches and the harness. Qualify deployment hardware, Linux limits and concurrent admission separately.

## Integrity and recovery

The [worker](../../crates/worker/src/toolchain_image.rs) computes the full SHA-256 and 128 KiB block digests from the same streaming pass. A full manifest match admits each index. Together their digest payloads occupy 50,560 bytes. Each attempt opens fresh read handles. Unix device, inode, size and change and modification times invalidate the index. Other platforms rebuild. Every requested block is hashed again in a private buffer before delivery, including cache hits in the worker. An existing handle stays bound to the original file across a rename.

The [child](../../guests/embedded/src/toolchain.rs) checks the manifest identity, embedded kernel and SDK. The [pipe](../../crates/worker/src/tree.rs) accepts only an image selector, block number and exact length from a block-enabled guest. The 512 MiB transfer budget is separate from workspace traffic. A failed read aborts the exchange and discards the private edits even if the shell reports success. The [adapter](../../guests/embedded/src/sdk.mjs) caches at most 2 MiB of block data per image per child. No deployment path or image descriptor enters the guest in this mode.

Both [SQLite](node-blocks-sqlite.json) and the [three-replica log](node-blocks-log.json) passed the [recovery drill](durable_node.py) with local SQLite artifacts. It verified cross-block and end-of-file reads, write denial, dependency isolation, the deliberate failure and repair, cold restart and the second project's build. Each backend recorded 6,737,745 logical workspace bytes read, 9,351 new bytes stored and 58 cache hits across completed staging records. The private interruption and recovery calls are separate.

Both drills rejected a corrupt stage and a one-byte change in either image. After worker loss and the real 35 s lease, one retry published one append. BusyBox and eager attempts could not resume on a block worker. Four late publications changed no state. Unit tests also cover an image changed after opening and a false success after the failed read. The 20 s guest and 30 s supervisor deadlines remain in force. Preparation counts toward supervision.

**Rollback.** Drain attempts before changing the worker or guest. The loading mode and embedded executable affect the retry fingerprint. Keep matching deployments available for outstanding work. Set `"eager_node_images": true` alongside `node_toolchain` to restore full-buffer loading with the new binary. Omit both fields for BusyBox. This change adds no storage format.

## Single-use startup alternatives

A separate [SDK harness](node_lifecycle.py) rotated four modes across four rounds. Each [process](node_lifecycle.mjs) ran on host Node v25.9.0 with the pinned Debian guest, on-demand tools, a new in-memory project mount and one synthetic command. The command checked isolation, made a private edit and passed the same six protocol tests. Each mode recorded four distinct Linux boot IDs and four distinct kernel-generated UUIDs. The checks for a prior environment variable, open descriptor, scratch file and workspace marker passed. These probes cannot establish entropy quality or safety for untrusted tenants.

[Measurements](node-lifecycle.json) give median / maximum across four trials. Timers start at demand, include process launch for cold and restore, and exclude preparation for the two waiting processes. They omit the owner, worker, durable tree and publication. RSS is the host process high-water mark through the tests. Compare rows within this table only.

| Start | Ahead of demand (ms) | Waiting RSS (MiB) | First edit (ms) | Through exit (ms) | Peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cold | 0 | 0 | 412 / 429 | 2,769 / 3,422 | 291 / 304 |
| Compiled module waiting in a fresh process | 109 / 130 | 86 / 87 | 296 / 357 | 2,523 / 2,861 | 269 / 308 |
| Fresh process decoding a pristine template | Once, 731 | 0 | 202 / 218 | 2,250 / 2,443 | 353 / 354 |
| Booted single-use guest | 386 / 395 | 203 / 204 | 15 / 16 | 2,041 / 2,355 | 300 / 306 |

The template was captured after a no-op with an empty project. Reading and decoding the 25,627,506-byte local template took a median 14.75 ms, included in restore time. It raised peak memory. The compiled process moves startup and compilation ahead of demand. Embedded compilation alone took only 11 ms on a warm block worker.

For the preboot probe, one waiting slot had a one-second expiry and a 384 MiB readiness check. The harness let one guest expire unused, verified cold fallback and delivered work to four prebooted guests in separate trials. That scripted 4/5 hit rate does not predict real demand. Separate cancellation and SIGKILL trials stopped the guest after observing a private write. This is an SDK experiment without durable publication or a continuously enforced RSS cap.

**Decision.** Keep compiled processes, templates and waiting guests out of the worker. A ready guest consumed about 203 MiB before a project arrived. A deployment trial would need a measured arrival trace, aggregate resource enforcement and the worker recovery checks above. The next filesystem experiment should measure a one-byte edit across cold and warm workspace chunks. Tool image block loading does not change project file reads.

## Reproduce

Use the [build prerequisites](durable-node.md#reproduce) on macOS for memory accounting. The first preparation may download pinned files. Add `--offline` to the preparation command for a populated cache. Run each measurement separately on an otherwise idle host.

```sh
export RUSTUP_TOOLCHAIN=1.100.0
npm ci --ignore-scripts --prefix guest-shell
cargo build --release --locked --manifest-path guests/embedded/Cargo.toml
cargo build --release --locked -p regional-worker -p regional-server -p regional-replica
work=$(mktemp -d)
python3 -B qualification/unkernel/node_toolchain.py "$work/tools"
python3 -B qualification/unkernel/node_startup.py "$work/tools" --count 6 > "$work/paired.json"
python3 -B qualification/unkernel/durable_node.py "$work/tools" > "$work/sqlite.json"
python3 -B qualification/unkernel/durable_node.py "$work/tools" --backend log > "$work/log.json"
python3 -B qualification/unkernel/node_lifecycle.py "$work/tools" --count 4 > "$work/lifecycle.json"
```

The [roadmap suite](../../docs/computer-roadmap.md#local-verification-for-contributors) passed locally with 406 Rust workspace tests and 9 ignored, four embedded host tests and 23 shell tests on each host. Backup, tenant recovery, upgrade, workspace, both BusyBox recovery backends and both external MCP demos passed. One Node host request-rejection test initially hung during forced shutdown with a V8 compiler waiting for collection. At `6a878ae`, request rejections set exit code 2 and allow normal shutdown. Twenty consecutive rejection runs passed, including oversized input. The embedded binary used for the worker comparison is unchanged by this Node host fix.
