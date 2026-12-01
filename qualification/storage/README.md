# Local short-object storage baseline

Run from the workspace root on macOS with Python 3 and Homebrew PostgreSQL 16. The Python harness uses standard-library SQLite and PostgreSQL's installed libpq.

```sh
python3 qualification/storage/run.py
cargo build --locked --release -p regional-runtime --example storage_baseline
python3 qualification/storage/run.py --runtime target/release/examples/storage_baseline
```

Set `PG16` to the PostgreSQL 16 installation prefix if it differs from `/opt/homebrew/opt/postgresql@16`. The measurement starts a fresh cluster inside a private temporary directory with TCP listening disabled and a private Unix socket that uses a randomly chosen port identifier. It shuts that cluster down with `pg_ctl stop -m fast`, then removes the fixtures. The workload has a 145-second alarm with bounded child commands. The Rust build is outside the timing budget.

## Direct SQL

Both engines run the same small counter command on 64 seeded logical objects in round-robin order. The transaction checks the unique `(object_id, event_id)` receipt, reads the object's profile, looks up the policy referenced by that profile, reads the latest value, and inserts a single row serving as both the new state and the receipt. The client validates each reply against its own expected value. A replay of the last command checks that the stored value is returned without executing an insert.

There is one persistent connection and one in-flight command per engine. The client waits for every statement before sending the next. SQLite uses the Python driver's statement cache. PostgreSQL uses server-side prepared statements via libpq over the private Unix socket. Each command uses seven statement calls including begin and commit. The PostgreSQL measurement includes local IPC and server scheduling. Both timings include client dispatch and result decoding. Setup and 1,024 warmup transactions are excluded. The next 4,096 fresh events contribute 64 measured turns per object. Engine and OS caches stay warm. Throughput covers the measured wall interval, and p50, p95, and p99 use nearest ranks.

Both direct engines acknowledge after synchronous local WAL commit, using PostgreSQL `fsync=on`, `synchronous_commit=on`, and `wal_sync_method=fsync_writethrough` and SQLite `journal_mode=WAL`, `synchronous=FULL`, and `fullfsync=ON`. These settings request a device-level flush on macOS. The measurement uses one fresh PostgreSQL cluster with no standby. It does not verify device behavior under power loss.

## SQLite runtime

The Rust release example runs the same logical turns with one warm `Runtime::open_worker` and a fixture handler on the same 64-object schedule. The handler reads the profile, policy and latest value and inserts the next value. `Runtime::send_fresh` looks up and records the receipt, updates runtime metadata, and publishes the resulting snapshot to the SQLite authority with a fenced, synchronous commit. The local object copy is disposable and uses `synchronous=OFF`. The authority uses WAL with `synchronous=FULL` and the default `fullfsync` setting. The example preserves this production configuration. Its timings characterize the Rust API and publication path with a different OS flush setting from the direct pair.

## Results

Apple M2, 8 CPU cores, 8 GiB RAM, internal APFS SSD, macOS 26.0.1 (25A362), Python 3.14.2. One foreground client per run and engine. Host load was uncontrolled. Each row includes 4,096 fresh committed commands.

| Run | Path | p50 (ms) | p95 (ms) | p99 (ms) | Commands/s |
|---|---|---:|---:|---:|---:|
| SQL only | PostgreSQL 16.14 | 6.412 | 19.613 | 34.143 | 113.7 |
| SQL only | SQLite 3.50.4 | 5.628 | 15.468 | 22.150 | 138.9 |
| Combined | PostgreSQL 16.14 | 5.067 | 12.981 | 22.846 | 150.6 |
| Combined | SQLite 3.50.4 | 5.018 | 13.048 | 21.525 | 159.7 |

The combined run took 80.33 seconds including setup and cleanup. The fixture contained 45,417,788 bytes after shutdown and before deletion. The direct SQL-only run finished with 41,383,228 bytes before deletion. These are end-of-run sizes.

The measured Rust runtime path in the combined run used SQLite 3.46.0 and reached **516.9 commands/s** with **1.307 ms p50**, **2.894 ms p95**, and **7.533 ms p99**. Its flush policy and workload mechanics are described above.

SQLite had higher single-client throughput in both direct passes. The pair differed by 22.2% in the first pass and 6.0% in the second. Direct p95 crossed between passes. The run-order and host-load effects were uncontrolled, and these two passes do not establish a stable performance margin. The measured history grows from 17 entries to 81 entries per object, including the seed.
