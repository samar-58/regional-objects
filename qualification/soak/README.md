# M4 replicated-log soak

Run from the repository root on a Unix host with Python 3.10+, Cargo, Git and `ps`. The harness launches one server and three SQLite replicas on loopback, using generated credentials, a SQLite epoch authority and a fresh temporary directory. A run writes one JSON object to stdout and exits 0 for PASS or 1 for FAIL.

## Reproduce the short validation

```sh
df -h /
cargo build --offline --locked --release -p regional-server -p regional-replica --no-default-features --features regional-server/log
python3 qualification/soak/soak.py --duration 330 --sample-every 10 --restart-every 80 --rate 80 > qualification/soak/results/validation.json
```

The checked-in validation covers 5½ minutes. It exercises the workload, compaction, eviction, sampling, SIGKILL recovery and receipt comparisons. The M4 exit decision requires a long run of the final transport build. The intended command for that run is

```sh
python3 qualification/soak/soak.py --duration 28800 --sample-every 30 --restart-every 7200 --rate 80 > qualification/soak/results/eight-hours.json
```

The binary arguments default to the release paths under `target/`. Set `--server-bin` and `--replica-bin` for another Cargo target directory. Provide a file descriptor limit sufficient for 1,024 open WAL databases and their sidecars in the server. Leave room above 12 GB for both the build and run. The harness checks free bytes on the root and temp filesystems before startup and about once per second during workload dispatch. It stops at 12.512 decimal GB to leave headroom between checks. The temporary data is removed when the run exits.

## Workload and recovery

Each block of 20 scheduled HTTP calls contains 12 to the long-history set, one to the ordinary hot set, and seven to the cold set. Each set rotates in order. The defaults are two long-history keys, four hot keys and 1,056 cold keys. Adjust with `--long-keys`, `--hot-keys`, `--cold-keys` and `--rate`. A single paced client skips missed slots, including slots spent sampling or restarting. The server's tenant bucket allows 2,000 requests/s and 12 active calls so it can accept the simultaneous recovery probes.

Every long or hot call alternates an approval `Request` and `Approve` on its key, with a fresh event ID and a small payload. Requests expire after the run. The first cold access creates an approval. Subsequent cold calls read its original receipt and compare the canonical JSON digest with the acknowledged reply. Reusing a fixed population avoids conflating addition of new application objects with replication history. More than 1,024 distinct cold objects exceed the hot runtime's cache limit. Cycling past the entire cold population within one process forces eviction and reloading independently of process restarts.

On each restart the harness stops workload dispatch, SIGKILLs the server, waits for exit and keeps every replica alive. It reads each long key's persisted base sequence and tail entry count directly from each replica using read-only SQLite connections. It times the new server from just before process creation, polls readiness at 2 ms intervals, then submits one new write per long key concurrently. Each elapsed time ends after receipt of that key's valid committed response. The report also records readiness separately. This is end-to-end recovery latency, including startup, scheduling, recovery from replicas and a fresh quorum commit. Every worker starts in a new cache subdirectory. The harness preserves the cache root across kills so the next server must clean up the old worker directory. Since `08d6815`, the runtime checks worker ownership locks at startup and sweeps abandoned directories.

After timing the writes, each restart verifies the fingerprints of receipts selected **before** the kill. These include the latest receipts on the long and hot keys, up to three older receipts per long key (one saved every 256 commits), and up to three fixed cold receipts. The long-key samples stay within the runtime's 4,096-event receipt retention window. No probe retries or synthetic successes enter the results.

## Measurements and verdict

- Each sample records RSS in MiB for all four processes, using `ps -o pid=,rss= -p ...`. Replica DB totals include the SQLite main, WAL, SHM and any rollback journal, with WAL size also recorded separately. Local cache and whole-run directory totals sum logical file lengths. These are sampled footprints, so transient peaks and cumulative disk writes are outside the measurement.
- Each interval contains accepted and failed workload calls, skipped scheduled arrivals, status counts, accepted calls/s and p50, p95 and p99 latency upper bounds for validated replies. Restart probe calls and historical receipt checks appear only in the restart records. CPU seconds use POSIX process accounting after cleanup. Child CPU includes every server generation, all replicas and the short-lived measurement subprocesses. Average cores equals client plus child CPU seconds divided by total wall time.
- The resource, request and latency series discard the first quarter of requested wall time. Their summaries compare the means of the first and last quartiles of the remaining chronological samples (rounded up to a whole sample) and fit ordinary least squares against actual elapsed time, expressed per hour. The recovery series uses restarts with a compacted base on at least two replicas for that key. Every raw observation is retained, including failures and warm-up.
- Each process's RSS must stay within **64 MiB** of its first-quartile mean at the last quartile. Its fitted rise over the measured span must stay within **64 MiB + 4 MiB/h × measured hours**. The fixed allowance accommodates allocator, RSS accounting and eviction-cycle noise over short windows. To detect a leak hidden by killing the owner, each server generation with at least one measured hour also gets an independent RSS check after the first quarter of its configured lifetime.
- Each replica's DB total uses **32 MiB** quartile allowance and **32 MiB + 2 MiB/h × measured hours** fitted rise. This allows SQLite file reuse and WAL checkpoint variation. An independent absolute limit of **512 MiB + 0.25 MiB per configured cold object** per replica bounds the high-water mark across all samples, including warm-up.
- Per-key launch-to-commit time uses **75 ms** quartile allowance and **75 ms + 5 ms/h × measured hours** fitted rise, allowing process-launch and scheduler jitter. At least three timed restarts per key must have durable bases on a quorum. Each key must have advancing base sequences on two replicas and accumulate more than the 1,024-entry leader retain window within one server lifetime. Every fresh probe must commit and every sampled historical receipt must match.
- The workload must deliver at least 80% of the scheduled calls with zero failed requests. At least four steady-state samples and a within-process revisit of the cold population are required. A run of four hours or longer also requires two independently measured hour-long server generations and at least 4,096 prior commits per long key at each steady-state restart. A shorter run reports its verdict with scope `short validation`.
- The M4 resource gates cover server and replica memory, replica disk and recovery time. Cache-directory size, WAL components, request counts and interval latencies have separate trend summaries. In particular, the cache series includes directories abandoned by a killed owner and can expose a local-disk cleanup problem even when the replica-disk gate passes.

All thresholds are workload-specific regression budgets. The byte threshold for replica compaction (4 MiB by default) or its 256-entry threshold can fire before the owner's 1,024-entry retain window. The per-restart base sequences and prior commit counts show which history each recovery covered. Record the checkout and any concurrent builds beside the binary SHA-256 hashes when comparing runs.

## Recorded validation

The [validation report](results/validation.json) passed the short-run thresholds. The Apple M2 host had 8 GiB RAM and concurrent Rust compilation. The release build used checkout `f5ed4f4` with in-progress transport edits. Both executable hashes were verified at completion. The final summary, including the advancing-base and leader-window checks, was computed from the saved observations.

| Measurement | Result |
| --- | ---: |
| Scheduled / accepted / failed / skipped workload calls | 26,400 / 22,539 / 0 / 3,861 |
| Samples / server kills / historical receipts matched | 33 / 4 / 60 of 60 |
| Final committed writes per long key | 6,766 |
| Compacted base sequence, first → last restart, both keys on all replicas | 1,864 → 6,525 |
| Tail length across all restart observations | 2–85 entries |
| Launch to first commit on the two keys, by restart | 35.5–35.6 / 45.0–45.1 / 107.5–107.8 / 56.1–57.5 ms |
| Server RSS, first → last steady-state quartile mean | 61.4 → 97.5 MiB (176.0 MiB peak) |
| Replica RSS, range of quartile means across all three | 52.2–52.5 → 51.6–52.9 MiB |
| Each replica DB, first → last quartile mean, including sidecars | 76.1 → 79.7 MiB |
| Cache directory, first → last raw sample | 24.7 → 325.8 MiB |
| Peak sampled run directory / minimum observed free space | 569.0 MiB / 13.54 GB |
| CPU time, client / children / average cores over 333.7 s wall time | 25.4 s / 125.4 s / 0.452 |

The local cache accumulated files across server kills. Server RSS rose by 36.1 MiB between steady-state quartiles, each replica DB rose by 3.6 MiB, and recovery latency peaked at the third restart. The short-run allowances accommodate these observations. Sustained growth and owner RSS over hour-long lifetimes remain open for the long run.

## M4.5 results, 60 minutes

**PASS for the 60-minute run.** The [raw report](results/long-60m.json) contains 360 samples and six forced server restarts at nine-minute intervals. The server accepted 275,372 of 288,000 scheduled workload calls (95.62%), with zero failures and 12,628 skipped arrivals. All 12 recovery writes committed and all 90 historical receipts matched. Both long keys reached 82,618 commits. Their compacted base sequences advanced from 12,200 to 74,261 across the six restarts on all three replicas. Free space stayed above the 12 GB floor, with a sampled minimum of 13.03 GB.

The build used a clean `v2/replicated-log` checkout at `c8813b64d7c6adee330a3e3cd139ba73c635fa97`. From that checkout, run the following commands at the repository root.

```sh
df -h /
cargo build --offline --locked --release -p regional-server -p regional-replica --no-default-features --features regional-server/log
caffeinate -i python3 qualification/soak/soak.py --duration 3600 --sample-every 10 --restart-every 540 --rate 80 > qualification/soak/results/long-60m.json
```

| Release executable | SHA-256, verified before and after the soak |
| --- | --- |
| regional-server | `582dc9ddfb375b43b262b90a3bf84852e7d9611d542b6f8f9e6e22b30b4c38af` |
| regional-replica | `3c22a09cf44c4028ff154716339ddabcfee86ba648aa3d96ffc53dd7f135216d` |

Resource quartiles use 68 samples each from the 271 samples in minutes 15–60. Each recovery quartile averages two of the six launches. Slopes are fitted against elapsed time and expressed in row units per hour.

| Series | First quartile mean | Last quartile mean | Slope/h | Result |
| --- | ---: | ---: | ---: | --- |
| Server RSS (MiB) | 246.68 | 274.82 | +50.70 | PASS |
| Replica 0 RSS (MiB) | 58.15 | 59.50 | +2.11 | PASS |
| Replica 1 RSS (MiB) | 57.91 | 58.80 | +1.36 | PASS |
| Replica 2 RSS (MiB) | 58.36 | 59.72 | +2.74 | PASS |
| Replica 0 DB including sidecars (MiB) | 81.86 | 85.35 | +6.27 | PASS |
| Replica 1 DB including sidecars (MiB) | 80.72 | 83.59 | +5.15 | PASS |
| Replica 2 DB including sidecars (MiB) | 80.72 | 83.59 | +5.15 | PASS |
| Server cache directory (MiB) | 76.40 | 78.03 | +3.66 | PASS for abandoned-directory cleanup¹ |
| Launch to commit, long-0 (ms) | 630.29 | 264.38 | −690.78 | PASS |
| Launch to commit, long-1 (ms) | 549.29 | 264.45 | −536.38 | PASS |

¹ The cache has no numeric gate. After every kill, a separate directory listing showed a single replacement worker. The cache fell from 69.7–83.3 MiB immediately before the kills to 19.9–28.1 MiB at the first sample after each restart. The peak was 85.14 MiB over the hour, compared with 325.78 MiB by the end of the 5½-minute validation. The remaining +1.63 MiB quartile change reflects the live working set. Abandoned directories did not accumulate.

**Server memory.** The quartile rise was **28.14 MiB**, versus **36.07 MiB** in validation. The fitted slope fell from +892.77 to +50.70 MiB/h. Over the measured 45 minutes that slope corresponds to +38.03 MiB, within the 67 MiB fitted-rise allowance. Absolute RSS was higher, peaking at 329.67 MiB versus 175.98 MiB in validation. RSS fell to 92.8–117.2 MiB at the first sample after each kill and then rose as the new owner loaded objects and accumulated replicated history. Across the five complete post-restart lifetimes, peaks ranged from 320.4 to 329.7 MiB. RSS measures the whole process and cannot distinguish SQLite pages from log buffers or allocator retention. The different restart intervals (540 s here and 80 s in validation) also limit attribution to the 256 KiB page-cache change.

**Replica growth.** Each replica's RSS rose by 0.89–1.36 MiB between quartiles. DB totals rose by 2.87–3.49 MiB. The highest sampled DB total was 86.11 MiB against the 776 MiB limit. Read-only spot checks of replica 0 found that its ordinary hot-key base images grew from 2.19 MiB combined near minute 37 to 3.47 MiB near minute 59. Each held 2,080 then 3,382 receipt rows. Both long-key bases already held the 4,096-receipt limit and stayed near 1.10 MiB each. SQLite also retained reusable pages (5,064 free pages at 4 KiB in the last spot check), and replica 0's WAL rose from 6.32 to 6.99 MiB between quartiles. Growing hot-key history and SQLite file high-water marks account for part of the remaining disk trend.

**Recovery.** The first launch took 680 ms to become ready and 830–992 ms to commit. Subsequent launches committed both keys in 253–300 ms. The first restart strongly affects the negative fitted slopes. The PASS assesses growth, with no absolute latency ceiling.

**Scope.** One Apple M2 host with 8 GiB RAM ran the client, server and three replicas on loopback, alongside Neon's simulation tests. Those concurrent processes add CPU and scheduling noise. The observation covers 60 minutes of a 24-hour horizon, and the longest single owner lived nine minutes. The harness classifies this as `short validation` and enables its hour-long owner checks on runs of at least four hours. The checkout advanced during the soak to `de0520d`, including the subsequent dispatcher fix `07435df`. The measured binaries and verdict correspond to `c8813b6`.

## Round 5 short validation

**PASS for the 5½-minute validation ([validation-round5.json](results/validation-round5.json)).** Built with `--offline --locked --release -p regional-server -p regional-replica --no-default-features --features regional-server/log` (`regional-server` `ca17ee1b8d1a803975f31a8988362c1f0ebb58e8dad96b38b15fb1c1c03c1d33`, `regional-replica` `241e5b08d89b45530e44147bf892f55049664f9805cc34d5cb56b068bd0df787`) and run with `caffeinate -i python3 qualification/soak/soak.py --duration 330 --sample-every 10 --restart-every 80 --rate 80`. `soak.py` was updated to filter `entries` by `seq > base_seq` so format-4 lazy deletion does not inflate live tail counts.

| Measurement | Baseline validation | Round 5 validation |
| --- | ---: | ---: |
| Scheduled / accepted / failed / skipped calls | 26,400 / 22,539 / 0 / 3,861 | 26,400 / 26,004 / 0 / 396 |
| Samples / server kills / historical receipts matched | 33 / 4 / 60 of 60 | 33 / 4 / 60 of 60 |
| Final committed writes per long key | 6,766 | 7,574 / 7,573 |
| Compacted base sequence, first → last restart | 1,864 → 6,525 | 1,864 → 7,573 (tail 4–5 entries) |
| Server RSS, q1 → q4 steady-state mean (peak) | 61.4 → 97.5 MiB (176.0 MiB) | 95.60 → 97.19 MiB (136.58 MiB) |
| Replica RSS, q1 → q4 range across all three | 52.2–52.5 → 51.6–52.9 MiB | 59.53–60.96 → 62.38–64.05 MiB |
| Each replica DB, q1 → q4 mean (WAL) | 76.1 → 79.7 MiB | 76.37–76.46 → 79.37–79.43 MiB (WAL 4.63 → 5.07 MiB) |
| Cache directory, q1 → q4 mean (peak) | 24.7 → 325.8 MiB raw | 65.25 → 71.53 MiB (84.56 MiB) |
| Launch to commit, q1 → q4 (`long-0` / `long-1`) | 35.5–107.8 ms | 177.2 → 149.4 / 166.9 → 137.7 ms |
| Peak run directory / min free space | 569.0 MiB / 13.54 GB | 326.8 MiB / 15.56 GB |
| CPU time, client / children / avg cores | 25.4 s / 125.4 s / 0.452 | 18.3 s / 133.6 s / 0.460 |
