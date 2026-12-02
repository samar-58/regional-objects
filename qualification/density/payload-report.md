# Full-payload sleeping approval density (4 KiB, local SQLite authority)

Measured 2026-12-02 on macOS (8 cores, 8 GiB RAM, APFS). This was a local run against a disposable temporary fixture. It used no cloud services or provider budget.

## Command

From the repository root:

```sh
CARGO_TARGET_DIR="$PWD/target" cargo build --locked --release --manifest-path qualification/density/Cargo.toml
python3 qualification/density/run.py --release --payload 4096 --lanes 4 --target 100000 \
    --wall 1200 --log /tmp/regional-density-repro.jsonl
```

Running without flags still uses the payload-free, single-lane debug drill described in `REPORT.md`.

## What the payload mode does

- Each distinct key `approval/density/<id>` gets one fresh `Request` turn through `Runtime::send_fresh`. The request carries a deterministic per-key payload. Its serialized JSON is exactly 4,096 bytes: `{"kind":"density","i":<id>,"pad":<pseudo-random base64url text>}`.
- Four threads share one `Runtime::open_worker` handle. Each thread owns the indices congruent to its lane modulo 4, so the keys are independent and no two lanes touch the same key. Every send is checked: `fresh == true`, `status == "applied"` and the receipt key equals the requested key.
- Every request has the same future expiry, `4102444800`. Nothing expires during the run, so all approvals stay asleep until that time.
- After the seeding process exits, a second process opens the authority with an empty local cache. It asserts that `ready("approval")` is empty and that `tick(DUE-1)` fires 0 alarms. Then it checks 70 stratified keys: 32 evenly spaced keys including both endpoints, the first and last key of each lane, and 32 pseudo-random keys. For each key it verifies:
  - the request ID and generation 1
  - `pending` status
  - the exact expiry
  - the payload, byte-for-byte against the regenerated value
  - the applied revision-1 receipt for that key
  - `wake_state`: no pending work and `next_alarm == DUE`
- Separately from the runtime, Python opens the authority file read-only and counts `heads` rows under `approval/density/`. It counts all rows, rows with `rev = 1`, rows with `due = DUE` and rows with a non-null snapshot, and sums the snapshot bytes.
- Guards ran before every 512-key batch and once per second while a batch was running:
  - at least 20 GiB disk free
  - fixture under 9 GiB, counting the larger of logical and allocated bytes per file
  - the wall-clock budget

  Progress goes to a JSONL file that is fsynced on every line.

## Result

| Measure | Value |
|---|---|
| Published and checked | **100,000 / 100,000** (stop reason: target reached) |
| Independent authority count | heads 100,000, rev=1 100,000, due=DUE 100,000, snapshots 100,000 |
| Snapshot bytes in authority | 5,324,800,000 (53,248 B per object = 13 × 4 KiB pages) |
| Authority file after close | 5,382,578,176 B (WAL checkpointed away) |
| Fixture after close | 5,387,837,504 B (5.02 GiB) |
| Peak fixture footprint (sampled) | 5,447,676,064 B (5.07 GiB), including the 1,024-slot local cache and the WAL |
| Seed wall time, 4 lanes | 125.5 s (~797 commits/s) |
| Fresh-process recovery, 70 keys | 0.261 s |
| Independent authority count query | ~28.7 s (a full count of the published heads) |
| Total controller wall time | 154.5 s |
| Peak child-process RSS during seeding | 9,601,024 B (9.2 MiB, `getrusage` children maxrss). `ps` samples peaked at 9,248 KiB. |
| Minimum free disk observed | 30.7 GB (guard floor 21.5 GB = 20 GiB) |
| Temporary fixture | removed on exit |

Progress checkpoints (keys, seconds, fixture bytes):
- 10,368 keys: 7.6 s, 0.63 GB
- 30,848 keys: 34.1 s, 1.72 GB
- 51,328 keys: 68.1 s, 2.83 GB
- 71,808 keys: 102.0 s, 3.94 GB
- 92,288 keys: 118.0 s, 5.03 GB
- 100,000 keys: 125.4 s, 5.44 GB

Growth was linear at about 54.4 KB per sleeping 4 KiB approval. Throughput fell from about 1,360/s in the first 10k keys to about 600/s in the middle, then recovered toward the end. Another agent's endurance drill was running on the same host during this run, so timings are indicative, not isolated.

The [full payload-free run](REPORT.md) measured a 4.25 GiB authority with 100,000 objects after shutdown. A separate small payload-free control run of the default debug path at 1,152 keys took 45,056 B per head snapshot. The 4 KiB payload therefore adds about 8 KiB per object. The payload is stored twice: once in the approval row and once in the receipt body, which embeds the view.

## Artifacts

- `payload-progress.jsonl`: machine-readable progress and summary for this run.
- `payload-run.log`: the controller's stdout.
