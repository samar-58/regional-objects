# Sleeping approval density on a local SQLite authority

From the repository root on macOS, run:

```sh
CARGO_TARGET_DIR="$PWD/target" cargo build --locked --manifest-path qualification/density/Cargo.toml
python3 qualification/density/run.py
```

The driver uses one synchronous default worker and one fresh `Request` turn per distinct `approval/density/<id>` key. Each send must publish an applied receipt bearing that key. All requests have the same future expiry. Busy-wake and pre-expiry alarm scans run once after host shutdown. A second process reopens the authority with an empty local cache and checks the request ID, pending approval status, revision-one receipt, and exact alarm for 32 evenly spaced keys including both endpoints.

The 128-object pilot is part of the measured population. The controller checks free space and temporary footprint before every batch and at one-second intervals while awaiting a batch. It reserves 20 GiB free, caps the drill directory at 9 GiB, and reserves time for shutdown and recovery within 20 minutes. The working footprint sums the larger of logical and allocated bytes per entry, including the authority, WAL and worker files. RSS samples cover the Rust seed process. All data is disposable.

The completed pilot occupied 15,638,688 bytes across the live directory. Straight-line extrapolation from 128 objects gave 12.22 GB and 784 seconds at 100,000, including the pilot WAL and a cache that grows only to 1,024 object slots. By 10,368 acknowledged objects the measured live footprint was 497,983,648 bytes, with 128 cached object files and 7,568 KiB seed-process RSS. Elapsed time at that checkpoint was 146.34 seconds.
