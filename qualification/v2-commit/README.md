# HTTP commit-path qualification

**Latest results: round 5** (hot owner statement cache + template DB, non-blocking replica compaction/checkpoints/format-4 lazy deletes, dropped retained images, in-place WAL reuse). Round 3 remains the cleanest idle-host baseline. Round 4 adds same-condition A/B evidence on a busy host.

The same release server ran with a local SQLite authority (v1) and with three durable HTTP log replicas plus a local SQLite epoch authority (v2). Each row covers the paced phase of a separate 60-second run, starting with empty databases. A synchronized burst preceded each soak. After the soak, the harness checked sampled receipts, killed and relaunched the server, then checked the receipts again. The replicas kept their processes and databases through the server restart.

**Current result (round 2).** At the historical 195+10 offer, v2 accepted 201.9–202.4 openings/s with p50 2.5–3.0 ms and p99 84.6–112.7 ms for tenant A. v1 accepted 203.3–204.5/s with p50 1.7 ms and p99 43.4–57.8 ms. With one of three replicas killed halfway through a 205+10 run, v2 accepted 213.3/s and passed the gate. Both backends failed the 590+10 saturation probe. Round 1 measured an earlier build that had two performance bugs; its rows are kept below as history.

## Workload and host

The historical five-minute report specifies **195 + 10 = 205** offered openings per second. The second series sets tenant A to **205** and leaves the peer at 10. The saturation probe offers **590 + 10 = 600**. All three use 1 KiB approval payloads, 100 hot and 900 cold keys per tenant, 10% hot selection, 48 outstanding requests for A and one for B. A successful opening triggers an additional closing command. The reported accepted rate counts openings across both tenants over the actual elapsed soak, including drain time. [Historical raw settings](../results/local-ingress-205-offered-300s.json)

Apple M2, 8,589,934,592 bytes (8 GiB) unified memory, macOS 26.0.1 build 25A362, rustc 1.92.0 (aarch64-apple-darwin), Python 3.14.2. Optimized Cargo release profile, base commit `e6a4cebaff32032c117ea59522e3d29232be6327` on `v2/replicated-log`, plus the uncommitted binary and harness changes accompanying these results. Both backends ran from the same server executable. The benchmark build enabled the server's `log` feature and used SQLite for epochs. Later working-tree changes in the log and runtime crates postdate these binaries.

Measured binary SHA-256 digests

```text
ba6b763cbcf4a47ec83d727e90f06f5c6328f7c1689a0688c7e80d94103c5738  regional-server
a384bb67a6109cbc7a41d70c2f872e517774b7d1f82c4f04dc4f12bd7b96c7e4  regional-replica
```

## Round 1 results (base commit `e6a4ceb`)

At the historical 195+10 offer, the two SQLite runs accepted 203.7–204.9 openings/s. The two log runs accepted 137.1–148.8/s. At 205+10, both healthy-topology log runs missed the proposed 200 accepted openings/s and 250 ms p99 targets. At 590+10, both backends encountered transport errors. All 11 runs recovered 32/32 sampled receipts. Six passed the full harness gate.

In the table, latency and gap pairs are tenant A/B. Latencies are for successful openings. Gaps are the harness-reported longest periods without a successful opening, including the start and end of the phase. The HTTP 429, skip and HTTP 422 columns total both tenants' openings. Transport errors count openings/closing follow-ups. The client opens a new connection per request and groups socket and HTTP-client exceptions under one code, so these results do not identify their cause.

| Run | Offered A+B/s | Accepted/s | p50 ms A/B | p95 ms A/B | p99 ms A/B | Max ms A/B | Longest gap s A/B | 429 | Skips | 422 | Transport errors open/close | Restart matches | Gate |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| [01 sqlite](results/01-sqlite-195.json) | 195+10 | 204.9 | 1.5/1.9 | 7.8/9.5 | 32.6/32.6 | 131.4/101.0 | 0.114/0.198 | 0 | 5 | 2 | 0/0 | 32/32 | pass |
| [02 log](results/02-log-195.json) | 195+10 | 137.1 | 102.4/9.5 | 517.7/689.0 | 757.9/1787.2 | 1981.4/1786.9 | 0.467/2.154 | 0 | 3963 | 93 | 0/0 | 32/32 | pass |
| [03 sqlite](results/03-sqlite-195.json) | 195+10 | 203.7 | 1.5/1.9 | 8.6/9.5 | 43.4/47.8 | 572.7/509.6 | 0.577/0.607 | 0 | 73 | 5 | 0/0 | 32/32 | pass |
| [04 log](results/04-log-195.json) | 195+10 | 148.8 | 93.1/8.6 | 353.6/757.9 | 689.0/833.7 | 1175.4/1011.4 | 1.182/1.369 | 0 | 2733 | 169 | 429/103 | 32/32 | fail |
| [05 sqlite](results/05-sqlite-205.json) | 205+10 | 214.4 | 1.7/1.9 | 12.6/18.4 | 52.6/47.8 | 335.7/272.1 | 0.176/0.371 | 0 | 33 | 5 | 0/0 | 32/32 | pass |
| [06 log](results/06-log-205.json) | 205+10 | 151.9 | 93.1/27.0 | 241.5/689.0 | 626.4/757.9 | 796.8/832.3 | 1.186/1.306 | 0 | 2346 | 305 | 1114/226 | 32/32 | fail |
| [07 sqlite](results/07-sqlite-205.json) | 205+10 | 213.4 | 1.7/1.9 | 13.8/20.3 | 47.8/43.4 | 603.5/506.3 | 0.582/0.604 | 0 | 89 | 4 | 0/0 | 32/32 | pass |
| [08 log](results/08-log-205.json) | 205+10 | 143.1 | 112.7/15.2 | 388.9/833.7 | 757.9/1008.8 | 1620.3/1336.2 | 0.990/1.742 | 0 | 3813 | 128 | 319/47 | 32/32 | fail |
| [09 sqlite](results/09-sqlite-590.json) | 590+10 | 261.2 | 24.5/24.5 | 150.0/241.5 | 219.5/321.4 | 456.0/373.2 | 1.696/1.805 | 0 | 6871 | 420 | 13004/288 | 32/32 | fail |
| [10 log](results/10-log-590.json) | 590+10 | 140.0 | 150.0/517.7 | 353.6/833.7 | 757.9/1342.7 | 1175.8/1223.3 | 1.041/1.648 | 0 | 24398 | 418 | 2755/177 | 32/32 | fail |
| [11 log](results/11-log-205-kill.json) (kill) | 205+10 | 168.4 | 93.1/32.6 | 353.6/626.4 | 569.4/1008.8 | 1123.4/1115.3 | 0.435/1.259 | 0 | 2498 | 165 | 0/0 | 32/32 | pass |

### Replica loss

In run 11 the harness confirmed SIGKILL of the third replica at 30.021 seconds. After the process exited, tenant A initiated and received 4,957 successful openings and B received 54, for **5,011 acknowledged new openings**. Their longest success gaps over the whole soak were 0.435 s and 1.259 s. The two survivors remained online through the server restart. All 32 recent receipt samples matched before and after restart. [Fault run](results/11-log-205-kill.json)

## Round 2: two bottlenecks fixed

The round 1 histograms showed v2 publication averaging 101.8 ms, against 0.55 ms for v1. A standalone load test of the replica layer stalled at 32 concurrent keys. Two causes were found and fixed:

1. **Leader resend growth.** An append returns once a majority has answered, so the slowest replica's reply was never recorded. Every later request to that replica resent all entries since its last recorded position, so request size grew with the log, making that replica slower still. Appends now send only the new entry. A replica that lacks the predecessor answers `Mismatch` with its last position, and the leader sends exactly the missing suffix. [Regression test](../../crates/log/src/leader.rs) (`a_replica_that_always_answers_last_gets_small_requests`). The replica-layer load test went from failing at 32 keys to 4,800 appends in 0.81 s at 48 keys, with no failures.
2. **Replica storage layout.** `entries` was a `WITHOUT ROWID` table keyed by `(key, seq)` with page images in the row. A sample of the replica writer showed about 85% of its time in B-tree seeks reading overflow pages to compare keys. Entries now live in a rowid table with a `UNIQUE (key, seq)` index, and each connection has a 32 MiB page cache. Replica database format 2 refuses format 1 files.

Round 2 also includes the review fixes committed before it (`3b4f409`): takeover reuses a live leader, and wake hints are resolved per key. Run 12 was measured after the leader fix only. The remaining runs include both fixes.

Release binaries built from the commit that adds this section, on the same host:

```text
0a699cacfb328a968bb1c761b993abb1202fcd79fa7999c795532170903e7795  regional-server
873bbc6e89ed60d7868257eba29e118d25fbd30b41803fa7fdd7dbc137e915a3  regional-replica
```

| Run | Offered A+B/s | Accepted/s | p50 ms A/B | p99 ms A/B | Longest gap s A/B | Skips | Transport errors | Gate |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| [12 log, leader fix only](results/12-log-195-leader-fix.json) | 195+10 | 143.1 | 102.4/15.2 | 569.4/1342.7 | 0.528/1.658 | 3567 | 0 | pass |
| [13 sqlite](results/13-sqlite-195.json) | 195+10 | 204.5 | 1.7/1.9 | 43.4/57.8 | 0.077/0.222 | 27 | 0 | pass |
| [14 log](results/14-log-195.json) | 195+10 | 202.4 | 2.5/4.9 | 84.6/102.4 | 0.717/0.826 | 147 | 0 | pass |
| [15 sqlite](results/15-sqlite-195.json) | 195+10 | 203.3 | 1.7/1.9 | 57.8/63.6 | 0.531/0.692 | 100 | 0 | pass |
| [16 log](results/16-log-195.json) | 195+10 | 201.9 | 3.0/5.9 | 112.7/136.3 | 0.594/0.790 | 173 | 0 | pass |
| [17 sqlite](results/17-sqlite-590.json) | 590+10 | 265.8 | 3.3/3.6 | 136.3/181.4 | 11.751/15.822 | 1535 | 17799 | fail |
| [18 log](results/18-log-590.json) | 590+10 | 245.0 | 35.9/63.6 | 470.6/689.0 | 4.028/12.754 | 6961 | 13882 | fail |
| [19 log, replica killed](results/19-log-205-kill.json) | 205+10 | 213.3 | 3.0/5.9 | 102.4/123.9 | 0.205/0.383 | 85 | 0 | pass |

Run 15 used the round 2 build before the replica storage fix; the v1 path does not use replicas. Mean v2 commit stages in run 14 were 1.54 ms for acquisition (n = 2,687) and 1.95 ms for publication (n = 24,383). In run 12 they were 20.03 ms and 98.66 ms. In run 19 the harness killed the third replica at 30.03 s, after which tenant A received 6,100 and B 288 successful openings. Every round 2 run that passed its gate recovered the sampled receipts after the server restart.

Neither backend reached the 250 ms p99 target together with 200 accepted openings/s at 590+10. Measured on a single host, v2 is still slower than v1 at the tail (p99 roughly 1.5–2× higher at 195+10). v1 needs one local fsync per commit. v2 needs a quorum of three replica fsyncs on the same SSD, over loopback HTTP, with one OS thread per replica call.

## Round 5: hot-owner, replica stall, and log/WAL optimizations

Measured on the same Apple M2 (8 GiB RAM, macOS 26.0.1) from the integrated Round 5 release build (`--no-default-features --features regional-server/log`):

```text
ca17ee1b8d1a803975f31a8988362c1f0ebb58e8dad96b38b15fb1c1c03c1d33  regional-server
241e5b08d89b45530e44147bf892f55049664f9805cc34d5cb56b068bd0df787  regional-replica
```

Runs `70`–`76` ran as host load cooled from `6.5` (15-min avg `20.8` after workspace tests) to `4.5`; `77`–`78` ran after a 5½-minute soak at load `2.7 → 4.1`. Every run captured `--commit-metrics`, passed its gate with zero transport errors, and matched 32/32 receipts after server restart.

| Run | Offered A+B/s | Accepted/s | p50 ms A/B | p95 ms A/B | p99 ms A/B | Max ms | Client skips | `local_stage` / `head` / `publish` ms | Gate |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| [70 sqlite](results/70-sqlite-195.json) | 195+10 | 204.6 | 1.4/1.9 | 12.6/18.4 | 70.0/84.6 | 227.2 | 13 | 1.655 / 0.152 / 0.951 | pass |
| [71 log](results/71-log-195.json) | 195+10 | 202.9 | 1.5/4.0 | 29.7/22.3 | 112.7/102.4 | 729.7 | 108 | 1.399 / 1.157 / 1.936 | pass |
| [72 sqlite](results/72-sqlite-195.json) | 195+10 | 201.1 | 1.5/1.9 | 18.4/10.4 | 164.9/136.3 | 744.4 | 222 | 2.446 / 0.313 / 2.394 | pass |
| [73 log](results/73-log-195.json) | 195+10 | 203.2 | 1.7/4.0 | 70.0/35.9 | 219.5/136.3 | 693.3 | 75 | 0.711 / 2.602 / 4.209 | pass |
| [74 sqlite](results/74-sqlite-195.json) | 195+10 | 204.8 | 1.4/1.7 | 4.9/6.5 | 22.3/20.3 | 121.2 | 7 | 1.025 / 0.054 / 0.369 | pass |
| [75 log](results/75-log-195.json) | 195+10 | 204.8 | 1.5/4.0 | 32.6/15.2 | 136.3/47.8 | 381.0 | 2 | 0.476 / 1.842 / 1.916 | pass |
| [76 log, replica killed](results/76-log-205-kill.json) | 205+10 | 209.7 | 1.5/4.0 | 47.8/16.7 | 265.7/292.2 | 606.1 | 287 | 0.307 / 0.917 / 6.110 | pass |
| [77 sqlite](results/77-sqlite-195.json) | 195+10 | 202.6 | 1.5/1.9 | 20.3/16.7 | 199.6/136.3 | 494.8 | 136 | 1.299 / 0.100 / 4.116 | pass |
| [78 log](results/78-log-195.json) | 195+10 | 203.0 | 1.5/3.6 | 39.5/24.5 | 164.9/136.3 | 506.3 | 105 | 1.110 / 0.759 / 3.603 | pass |

**Hot object (32 callers, 10 s, [raw](results/hot-object-round5.txt)):** v2 sustained **1,904 turns/s** (p50 `12.11 ms`, p95 `24.29 ms`, p99 `64.19 ms`, 16.1 turns/group) versus v1's **453 turns/s** (p50 `65.19 ms`, p95 `109.41 ms`, p99 `155.17 ms`).

**Reading.**
- **First-touch cost halved:** Tenant B p50 fell from `7.8–8.6 ms` (round 3) to `3.6–4.0 ms`, and mean `head` dropped from `5.19 ms` to `0.76–2.60 ms`.
- **Local turn work below 0.5 ms on calmer runs:** `local_stage` dropped to `0.476 ms` (`75-log-195`) and `0.307 ms` (`76-log-205-kill`), with `apply` at `0.028–0.032 ms` and `snapshot_read` at `0.059–0.096 ms`.
- **No 292–518 ms `195+10` stall runs:** `publish` averaged `1.92–4.21 ms` (down from `13.08 ms` in run 31). On the quietest pair (`77`/`78`), v2 beat v1 on Tenant A p99 (`164.9` vs `199.6 ms`) and matched Tenant B p99 (`136.3` vs `136.3 ms`).

## Round 4: lazy takeover, and a reverted checkpointer

Round 4 measured the pre-M5 changes on the same host as round 3. By then the host was busy with other applications (load average 3.5–4.5 against round 3's quiet host). **Absolute numbers from round 4 are not comparable with round 3.** The v1 control shows the shift: its tenant-A p99 rose from 39.5–77.0 ms to 265.7–427.8 ms, with p50 unchanged at 2.5 ms. Conclusions below come only from comparisons made under the same conditions.

**Lazy takeover (`6a1f492`, `81e39a1`, `4dd479a`).** Same-conditions A/B on the log backend at 195+10: three alternating runs each of the round 3 build (`1b26526`, before lazy takeover) and the current build (`b7b40a8`). [Raw reports](results/round4-ab/)

| Build | Accepted/s | Tenant A p50 ms | Tenant A p99 ms | Tenant B p50 ms | Mean acquire ms | Mean head ms |
| --- | --- | --- | --- | --- | --- | --- |
| before lazy takeover | 181.7–185.4 | 12.6–29.7 | 517.7–569.4 | 16.7–29.7 | 14.1–27.5 | 6.9–7.2 |
| lazy takeover | 183.9–185.1 | 18.4–22.3 | 470.6–569.4 | 18.4 | 11.6–22.9 | 4.7–5.5 |

Lazy takeover cuts mean acquisition by about 15–25% and mean head loading (cold objects) by about 25%. Latency percentiles overlap, because the busy host dominates them. It is not a regression.

**Background checkpointer, reverted.** `9879e5f` moved replica WAL checkpoints to a background thread, to test whether SQLite's inline auto-checkpoint caused round 3's two slow runs. On `hot_object` it cut v2 throughput from 776 to 517 turns/s with one caller, and from 1,300 to 824 with eight. Maximum latency rose from 27 to 376 ms. A variant that checkpointed only past 4 MiB of WAL was also worse (589 and 685 turns/s). `b7b40a8` reverts it. The cause of round 3's slow runs remains open.

**Hot object** (current build, busy host, [raw](results/hot-object-round4.txt)): v2 at 1,234 turns/s with 8 callers and 1,489 with 32; v1 at 334–349. These are in line with round 3, since a single object is far less sensitive to the background load.

The round 4 HTTP runs on the current build, runs 50–62, are kept for completeness. Read them only alongside their v1 controls.

## Round 3: the hot owner path (milestones 2–4)

Binaries built from `370c6e8` (hot owner path, pipelined commits, incremental WAL capture, compaction, bounded transport, eviction off the request path). Nothing else ran on the host during these runs. Release digests:

```text
81712227426f43654e1a899118835afac7d67cafce41d5373360008f488bffde  regional-server
ba5b75e5b1838c14b882dfed2303d939c0bbfc6a550a09270a5d9ade7847ee26  regional-replica
```

Runs alternate v1 and v2. Columns are as in round 2; maximum latency is the larger of the two tenants.

| Run | Offered A+B/s | Accepted/s | p50 ms A/B | p95 ms A/B | p99 ms A/B | Max ms | Skips | Transport errors | Gate |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| [30 sqlite](results/30-sqlite-195.json) | 195+10 | 204.8 | 2.3/2.7 | 9.5/10.4 | 77.0/57.8 | 209 | 7 | 0 | pass |
| [31 log](results/31-log-195.json) | 195+10 | 194.8 | 2.7/7.8 | 164.9/136.3 | 517.7/427.8 | 1419 | 560 | 0 | pass |
| [32 sqlite](results/32-sqlite-195.json) | 195+10 | 204.2 | 2.3/2.7 | 13.8/16.7 | 70.0/93.1 | 217 | 41 | 0 | pass |
| [33 log](results/33-log-195.json) | 195+10 | 200.5 | 2.3/8.6 | 63.6/39.5 | 292.2/219.5 | 715 | 200 | 0 | pass |
| [34 sqlite](results/34-sqlite-195.json) | 195+10 | 204.8 | 2.3/2.7 | 9.5/10.4 | 57.8/43.4 | 179 | 4 | 0 | pass |
| [35 log](results/35-log-195.json) | 195+10 | 204.5 | 2.1/7.8 | 29.7/39.5 | 84.6/112.7 | 462 | 15 | 0 | pass |
| [36 sqlite](results/36-sqlite-195.json) | 195+10 | 204.7 | 2.1/2.5 | 9.5/11.4 | 43.4/57.8 | 206 | 10 | 0 | pass |
| [37 log](results/37-log-195.json) | 195+10 | 204.4 | 2.1/7.8 | 29.7/22.3 | 112.7/136.3 | 445 | 19 | 0 | pass |
| [38 sqlite](results/38-sqlite-195.json) | 195+10 | 204.9 | 2.3/2.7 | 9.5/10.4 | 39.5/47.8 | 184 | 1 | 0 | pass |
| [39 log](results/39-log-195.json) | 195+10 | 204.6 | 2.1/7.8 | 24.5/16.7 | 57.8/39.5 | 394 | 20 | 0 | pass |
| [40 log, replica killed](results/40-log-205-kill.json) | 205+10 | 214.4 | 2.1/7.8 | 35.9/43.4 | 84.6/77.0 | 273 | 15 | 0 | pass |
| [41 sqlite](results/41-sqlite-590.json) | 590+10 | 269.5 | 47.8/77.0 | 102.4/181.4 | 150.0/219.5 | 290 | 5313 | 14044 | fail |
| [42 log](results/42-log-590.json) | 590+10 | 256.4 | 27.0/52.6 | 164.9/265.7 | 321.4/388.9 | 548 | 7007 | 13151 | fail |

**Reading.** At the historical offer, both backends accept about 204 openings/s, and v2's median for tenant A matches or beats v1's.
- **Tail latency is mixed.** Tenant A's p99 was 57.8–112.7 ms in three v2 runs and 292 and 518 ms in two, against 39.5–77.0 ms for v1. The two slow runs were the first log runs after the build. Their commit stages (run 31: mean publish 13 ms, mean head 5 ms) point to slow replica I/O rather than local work. They are kept as measured.
- **Tenant B pays v2's first-touch cost.** B's p50 is 7.8 ms against v1's 2.7 ms, because its requests mostly land on objects that are not in memory. On v2, bringing an object into memory takes a seal, a log read, an `EpochStart` append, a read barrier and creating a local database. v1 restores one snapshot.
- **One replica down works.** With one of three replicas killed halfway through, v2 accepted 214.4/s with p99 84.6/77.0 ms and 6,424 successes after the kill.
- **Saturation (590+10):** v1 accepted 269.5/s and v2 256.4/s. Both fail the gate.

Round 3 also fixed a tail regression. Before `370c6e8`, eviction closed up to 128 WAL-mode databases inline on one request, each checkpointing before deletion. Maximum latencies were 1.2–3.3 s, and about 400 publishes per minute exceeded 100 ms. After the fix, no publish exceeded 100 ms in the measured runs.

### One hot object

`cargo run --release -p regional-server --example hot_object`: one object, a 1 KiB write per turn, three in-process HTTP replicas (each a `SqliteReplica` with `synchronous = FULL`), 10 s per row, on the same quiet host. `HOT_BACKEND=sqlite` runs v1 on a local SQLite authority.

| Callers | v1 turns/s | v1 p50 / p99 ms | v2 turns/s | v2 p50 / p99 ms | v2 turns per commit group |
| ---: | ---: | --- | ---: | --- | ---: |
| 1 | 348 | 2.88 / 4.51 | 755 | 1.16 / 7.41 | 1.0 |
| 8 | 362 | 22.43 / 32.44 | 1,294 | 5.12 / 26.10 | 4.0 |
| 32 | 355 | 89.55 / 129.61 | 1,501 | 17.41 / 46.20 | 16.0 |

v1 publishes one whole-file snapshot at a time. v2 pipelines turns into commit groups, so one object sustains about four times the throughput with a lower tail at every concurrency.

## Commit-stage histograms (round 1)

The first historical-load run for each backend captured all 11 stage histograms, including bucket boundaries, cumulative counts and sums. Mean acquisition time was 0.904 ms over 2,735 observations for SQLite and 95.456 ms over 1,620 for the replicated log. Mean publication time was 0.551 ms over 24,673 observations for SQLite and 101.807 ms over 16,666 for the log. These timings include the opening burst, follow-ups and concurrent work. The observation counts differ because the runs accepted different numbers of requests. [SQLite histograms](results/01-sqlite-195.json) · [Log histograms](results/02-log-195.json)

## Reproduce

Run from the repository root with zsh or bash. The commands issue the runs in measurement order. Each failed gate exits with status 1. Run the full sequence with shell errexit disabled to retain those reports. The first run of each backend captures authenticated commit-stage histograms after the burst and soak and before the receipt probes or restart.

```sh
sysctl -n machdep.cpu.brand_string
sysctl -n hw.memsize
sw_vers
git rev-parse HEAD
df -h /
cargo build --offline --release -p regional-server -p regional-replica --no-default-features --features regional-server/log
mkdir -p qualification/v2-commit/results
export REGIONAL_LIMITS='{"global_slots":64,"tenant_slots":48,"tenant_rps":1000,"tenant_burst":1000}'
run() {
  local label="$1" backend="$2" rate="$3"
  shift 3
  if [[ "$backend" == log ]]; then
    set -- --replica-bin target/release/regional-replica "$@"
  fi
  python3 qualification/run.py --server-bin target/release/regional-server \
    --backend "$backend" --duration 60 --rate "$rate" --peer-rate 10 \
    --concurrency 48 --hot-keys 100 --cold-keys 900 --hot-percent 10 \
    --samples 16 "$@" > "qualification/v2-commit/results/$label.json"
}
run 01-sqlite-195 sqlite 195 --commit-metrics
run 02-log-195 log 195 --commit-metrics
run 03-sqlite-195 sqlite 195
run 04-log-195 log 195
run 05-sqlite-205 sqlite 205
run 06-log-205 log 205
run 07-sqlite-205 sqlite 205
run 08-log-205 log 205
run 09-sqlite-590 sqlite 590
run 10-log-590 log 590
run 11-log-205-kill log 205 --kill-replica-at 30
```

Round 2 used the same `run` function, with `--commit-metrics` on runs 12–14: `13-sqlite-195`, `14-log-195`, `15-sqlite-195`, `16-log-195` and `17`/`18` at rate 590, then `19-log-205-kill log 205 --kill-replica-at 30`.

## Scope

- All three replica processes and the load generator shared one host and SSD. Loopback has no inter-host network latency. A replica process kill exercises loss of one process while its two peers and the epoch authority are available. The server restart checks a bounded sample of the most recent receipts.
- The v1 authority is local SQLite. S3 service times and cross-host quorum latency were outside this measurement.
- These comparisons use one host. Separate replica hosts add network round trips to v2. A v1 deployment on S3 adds object-store requests to every commit; this run does not measure it.
- Milestone 1 retains the entire log in leader memory and reads it all on recovery. Every replica call uses an OS thread. A key permits one append at a time, while different keys can append concurrently and share replica group commits. The runtime also retains the image for each owned key. This implementation identifies changed pages by comparing complete images. History size, memory pressure and recovery time can grow with run duration. [Replicated log limits](../../crates/log/README.md)
- The 60-second duration bounds resource use on the shared 8 GiB machine. These observations cover fresh databases and short histories. Latencies cover successful opening replies from the HTTP client. The percentile values are histogram upper bounds. HTTP 422 conflicts, HTTP 429 responses, follow-ups and client-skipped arrivals are recorded separately in the raw results.
