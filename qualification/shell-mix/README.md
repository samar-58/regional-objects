# External agent shell usage on a single host

This drill submits 20 independent runs at each of three shell usage rates (0%, 5%, and 50%) to the real HTTP server and companion worker. Each run uses a fresh named agent, writes the same starting file, changes a literal, and reads back the resulting file. The middle call is either a host-side exact edit or a fixed sed command in the offline Unkernel guest. All other inputs and the number of calls are identical. The harness checks every committed call status and compares the final content, including the trailing newline.

## Reproduction

From the repository root, use prebuilt debug binaries in `target/debug/`, a local Node executable supported by the guest, and the installed `guest-shell/node_modules/`. The harness performs no installation or build.

```sh
python3 -B qualification/shell-mix/run.py > /tmp/regional-shell-mix.json
```

The three cases run in order on one worker and one local SQLite authority with one outstanding request batch at a time. Each case uses 20 fresh object names. Shell selections are deterministically spaced within each case. The harness starts private loopback services, uses temporary credentials and a disposable database, and checks available storage before each run and on each status poll. It stops below 21 GiB, allowing 1 GiB of headroom above the endurance fixture's 20 GiB reserve.

Latency starts just before the batch POST and ends when a 100 ms polling loop observes committed completion. This includes HTTP and worker scheduling. The p95 is the 19th sorted observation out of 20. A single slow shell run in the 5% case can fall outside p95. Individual observations are in the [measured results](measured.json). A failure, timeout, or unknown outcome aborts the drill.

## Local results

| Runs using shell | Completed | Host calls | Shell calls | Median ms | p95 ms | Max ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0% | 20 | 60 | 0 | 1,538 | 1,564 | 1,564 |
| 5% | 20 | 59 | 1 | 1,550 | 1,564 | 1,978 |
| 50% | 20 | 50 | 10 | 1,544 | 2,073 | 2,086 |

All 60 runs produced the expected file. There were zero failed shell calls and zero unknown outcomes.

## Bounded host-batch rerun

Worker revision `7f6b56c` used the same harness, host, 500 ms discovery cadence and 100 ms client polling interval. The existing endurance run was active. The committed-build pass ran without a concurrent build.

| Runs using shell | Samples | Median before → after (ms) | p95 before → after (ms) |
| --- | ---: | ---: | ---: |
| 0% | 20 per build | 1,538 → 469 | 1,564 → 583 |
| 5% | 20 per build | 1,550 → 472 | 1,564 → 587 |
| 50% | 20 per build | 1,544 → 1,024 | 2,073 → 1,589 |

All 60 runs produced the expected file. The worker yielded before external calls. A separate one-slot regression verified that a second tenant ran between admissions of a longer file batch, and killing and replacing the worker preserved the committed prefix and original receipt. [Raw rerun](bounded-batches.json) · [Process test](../../crates/worker/tests/process.rs)

## Measurement limits

The measurement host was an Apple M2 with 8 GiB of RAM on macOS 26.0.1. The local endurance fixture was running concurrently. The binaries, Node version and machine architecture are identified in the results. This measures a known one-file edit, without model calls or paid sandbox providers. Tail estimates have small samples. Production latency, cloud cost, and the fraction of real tasks that need a shell require separate measurements.
