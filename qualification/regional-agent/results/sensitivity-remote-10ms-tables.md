| Cell | Trials ok | Measured turns | Commit p50 / p99 ms (n) | History commit p99 ms (n) | Turns/s measured |
| --- | --- | --- | --- | --- | --- |
| a8-h0-disjoint | 4/4 | 512 | 72.49 / 166.76 (512) | – (0) | 50.0 |
| a8-h0-shared | 4/4 | 512 | 118.43 / 798.31 (512) | – (0) | 25.9 |
| a8-h24-disjoint | 4/4 | 512 | 75.05 / 168.34 (512) | 84.94 (4608) | 49.4 |
| a8-h24-shared | 4/4 | 512 | 115.44 / 780.76 (512) | 515.81 (4608) | 26.2 |

p99 commit latency (ms) by measured turn type; each type has n = agents × trials samples.

| Cell | n | start | claim_model | model_result | claim_tool | decide_approval | claim_sandbox | sandbox_plan | sandbox_submit_attempt | operator_mark_unknown | sandbox_handle | resolve_sandbox | sandbox_cleaned | inspect |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a8-h0-disjoint | 32 | 166.88 | 76.71 | 74.78 | 73.94 | 156.13 | 79.39 | 74.90 | 75.78 | 125.95 | 78.88 | 81.69 | 80.49 | 45.50 |
| a8-h0-shared | 32 | 933.40 | 815.31 | 745.96 | 225.43 | 711.46 | 347.27 | 486.87 | 221.32 | 1140.56 | 798.31 | 494.66 | 221.68 | 38.23 |
| a8-h24-disjoint | 32 | 78.14 | 79.89 | 79.70 | 83.04 | 168.59 | 80.43 | 87.97 | 83.00 | 134.08 | 83.45 | 87.03 | 82.97 | 50.09 |
| a8-h24-shared | 32 | 913.70 | 643.12 | 352.67 | 326.41 | 1006.46 | 675.36 | 273.59 | 364.58 | 825.02 | 920.41 | 460.08 | 379.66 | 44.46 |

| Cell | Final head KiB | PUT KiB/turn | GET KiB/turn | of which snapshot GET | Requests/turn | Shard CAS conflicts/turn (measured) | History conflicts/turn | Retained KiB/turn |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a8-h0-disjoint | 60.0 | 49.5 | 71.9 | 71.2 | 7.54 | 0.0 | – | 49.3 |
| a8-h0-shared | 60.0 | 50.9 | 80.9 | 71.2 | 14.04 | 3.3203 | – | 49.3 |
| a8-h24-disjoint | 172.0 | 170.5 | 244.7 | 244.0 | 7.46 | 0.0 | 0.0 | 110.1 |
| a8-h24-shared | 172.0 | 172.0 | 254.1 | 244.0 | 13.34 | 3.0039 | 2.5317 | 110.1 |

| Cell | Idle requests/min | LIST/min | GET shard/min | Objects listed/min | Discovery scan p99 ms |
| --- | --- | --- | --- | --- | --- |
| a8-h0-disjoint | 173.8 | 173.8 | 0 | 1390.7 | 16.81 |
| a8-h0-shared | 173.6 | 173.6 | 0 | 173.6 | 34.75 |
| a8-h24-disjoint | 173.7 | 173.7 | 0 | 1389.6 | 34.72 |
| a8-h24-shared | 173.6 | 173.6 | 0 | 173.6 | 33.23 |

Cold recovery, ms from replacement-worker start, per agent (p50 / p99 / max).

| Cell | n | Readable | Diagnosed | Reconciled | Run completed | All agents p99 | Unresolved | Duplicate submissions | Receipts match |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a8-h0-disjoint | 32 | 220.5 / 231.8 / 231.8 | 341.5 / 355.1 / 355.1 | 569.9 / 582.2 / 582.2 | 916.7 / 932.6 / 932.6 | 932.69 | 0 | 0 | 32/32 |
| a8-h0-shared | 32 | 213.5 / 222.3 / 222.3 | 579.2 / 1359.2 / 1359.2 | 981.2 / 1628.7 / 1628.7 | 1446.8 / 1956.1 / 1956.1 | 1956.18 | 0 | 0 | 32/32 |
| a8-h24-disjoint | 32 | 207.3 / 225.9 / 225.9 | 336.9 / 353.4 / 353.4 | 567.6 / 605.4 / 605.4 | 922.7 / 978.5 / 978.5 | 978.93 | 0 | 0 | 32/32 |
| a8-h24-shared | 32 | 224.2 / 226.7 / 226.7 | 548.6 / 1048.6 / 1048.6 | 1016.6 / 1606.0 / 1606.0 | 1460.7 / 1978.6 / 1978.6 | 1979.43 | 0 | 0 | 32/32 |
