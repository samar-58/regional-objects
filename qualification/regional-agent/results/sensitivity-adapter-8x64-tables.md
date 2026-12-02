| Cell | Trials ok | Measured turns | Commit p50 / p99 ms (n) | History commit p99 ms (n) | Turns/s measured |
| --- | --- | --- | --- | --- | --- |
| a32-h24-disjoint | 4/4 | 2048 | 19.11 / 58.80 (2048) | 37.61 (18432) | 732.5 |
| a32-h24-shared | 4/4 | 2048 | 20.52 / 60.23 (2048) | 43.82 (18432) | 666.0 |

p99 commit latency (ms) by measured turn type; each type has n = agents × trials samples.

| Cell | n | start | claim_model | model_result | claim_tool | decide_approval | claim_sandbox | sandbox_plan | sandbox_submit_attempt | operator_mark_unknown | sandbox_handle | resolve_sandbox | sandbox_cleaned | inspect |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a32-h24-disjoint | 128 | 45.77 | 120.30 | 42.22 | 42.22 | 38.19 | 52.31 | 36.08 | 38.56 | 56.13 | 55.96 | 37.10 | 36.52 | 39.66 |
| a32-h24-shared | 128 | 78.02 | 53.38 | 46.61 | 47.16 | 51.71 | 138.10 | 143.81 | 127.35 | 53.28 | 53.58 | 52.65 | 43.93 | 82.77 |

| Cell | Final head KiB | PUT KiB/turn | GET KiB/turn | of which snapshot GET | Requests/turn | Shard CAS conflicts/turn (measured) | History conflicts/turn | Retained KiB/turn |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a32-h24-disjoint | 172.0 | 170.5 | 244.7 | 244.0 | 7.19 | 0.0 | 0.0 | 110.1 |
| a32-h24-shared | 172.0 | 177.2 | 266.1 | 244.0 | 7.3 | 0.1455 | 0.0883 | 110.1 |

| Cell | Idle requests/min | LIST/min | GET shard/min | Objects listed/min | Discovery scan p99 ms |
| --- | --- | --- | --- | --- | --- |

Cold recovery, ms from replacement-worker start, per agent (p50 / p99 / max).

| Cell | n | Readable | Diagnosed | Reconciled | Run completed | All agents p99 | Unresolved | Duplicate submissions | Receipts match |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a32-h24-disjoint | 128 | 15.2 / 24.3 / 25.5 | 41.9 / 75.2 / 75.2 | 111.2 / 150.9 / 150.9 | 209.3 / 257.6 / 260.5 | 260.69 | 0 | 0 | 128/128 |
| a32-h24-shared | 128 | 14.7 / 30.9 / 32.4 | 42.9 / 75.2 / 86.9 | 113.7 / 165.9 / 176.9 | 215.6 / 259.0 / 259.5 | 259.72 | 0 | 0 | 128/128 |
