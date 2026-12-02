| Cell | Trials ok | Measured turns | Commit p50 / p99 ms (n) | History commit p99 ms (n) | Turns/s measured |
| --- | --- | --- | --- | --- | --- |
| a8-h24-disjoint | 13/13 | 1664 | 5.89 / 29.44 (1664) | 34.27 (14976) | 387.8 |

p99 commit latency (ms) by measured turn type; each type has n = agents × trials samples.

| Cell | n | start | claim_model | model_result | claim_tool | decide_approval | claim_sandbox | sandbox_plan | sandbox_submit_attempt | operator_mark_unknown | sandbox_handle | resolve_sandbox | sandbox_cleaned | inspect |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a8-h24-disjoint | 104 | 22.25 | 21.02 | 29.67 | 36.88 | 26.22 | 16.37 | 11.81 | 11.67 | 23.68 | 19.95 | 37.25 | 33.81 | 31.83 |

| Cell | Final head KiB | PUT KiB/turn | GET KiB/turn | of which snapshot GET | Requests/turn | Shard CAS conflicts/turn (measured) | History conflicts/turn | Retained KiB/turn |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a8-h24-disjoint | 172.0 | 170.5 | 21.9 | 21.2 | 5.9 | 0.0 | 0.0 | 110.1 |

| Cell | Idle requests/min | LIST/min | GET shard/min | Objects listed/min | Discovery scan p99 ms |
| --- | --- | --- | --- | --- | --- |
| a8-h24-disjoint | 179.0 | 179.0 | 0 | 1432.1 | 0.66 |

Cold recovery, ms from replacement-worker start, per agent (p50 / p99 / max).

| Cell | n | Readable | Diagnosed | Reconciled | Run completed | All agents p99 | Unresolved | Duplicate submissions | Receipts match |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a8-h24-disjoint | 104 | 5.1 / 14.1 / 14.5 | 11.5 / 39.7 / 41.3 | 30.3 / 115.5 / 117.3 | 80.3 / 177.7 / 178.2 | 178.39 | 0 | 0 | 104/104 |
