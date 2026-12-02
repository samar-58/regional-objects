# Sleeping approval density on a local SQLite authority

**100,000 distinct approvals published in 698.76 seconds (11m 39s).** After the seed worker exited, the file-backed SQLite authority occupied 4,562,259,968 logical bytes (4.25 GiB, about 44.55 KiB per approval including its snapshot, receipt and indexes). A fresh process recovered 32/32 sampled objects, found zero driver-ready approvals, and fired zero alarms at one second before expiry. The checks took 0.198 seconds including process startup.

| Point | Live directory bytes | Cached object files | Seed RSS (KiB) |
|---|---:|---:|---:|
| 128 published | 15,638,688 | 128 | 7,600 |
| 51,328 published | 2,360,254,624 | 128 | 7,664 |
| 100,000 published | 4,599,375,008 | 672 | 7,648 |
| Worker exited | 4,563,828,800 | 0 | — |

A separate seven-second sampler collected 71 observations during seeding with `ps -M -p <pid>`, `ps -o rss= -p <pid>`, and a count of `authority.objects/*/*.sqlite`. It saw one OS thread, 6,816–7,680 KiB RSS and 10–1,014 cached files. These are sampled ranges. The default worker evicts idle local copies when its 1,024-slot cache fills. Application task counts were unavailable. The temporary directory was removed after recovery. This exercise covers a local SQLite authority, one writer and graceful shutdown.

From the repository root on macOS, run:

```sh
CARGO_TARGET_DIR="$PWD/target" cargo build --locked --manifest-path qualification/density/Cargo.toml
python3 qualification/density/run.py
```

The driver uses one synchronous default worker and one fresh `Request` turn per distinct `approval/density/<id>` key. Each send must publish an applied receipt bearing that key. All requests have the same future expiry. Busy-wake and pre-expiry alarm scans run once after host shutdown. A second process reopens the authority with an empty local cache and checks the request ID, pending approval status, revision-one receipt, and exact alarm for 32 evenly spaced keys including both endpoints.

The 128-object pilot is part of the measured population. The controller checks free space and temporary footprint before every batch and at one-second intervals while awaiting a batch. It reserves 20 GiB free, caps the drill directory at 9 GiB, and reserves time for shutdown and recovery within 20 minutes. The working footprint sums the larger of logical and allocated bytes per entry, including the authority, WAL and worker files. RSS samples cover the Rust seed process. All data is disposable.

The completed pilot occupied 15,638,688 bytes across the live directory. Straight-line extrapolation from 128 objects gave 12.22 GB and 784 seconds at 100,000, including the pilot WAL and a cache that grows only to 1,024 object slots. By 10,368 acknowledged objects the measured live footprint was 497,983,648 bytes, with 128 cached object files and 7,568 KiB seed-process RSS. Elapsed time at that checkpoint was 146.34 seconds.
