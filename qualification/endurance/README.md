# Local regional-server endurance qualification

Run from the workspace root on macOS:

```sh
cargo build --locked --offline --package regional-server --release
python3 qualification/endurance/run_local.py target/release/regional-server
```

The runner pins the release binary and qualification harness in a private temporary directory. It gives each phase disposable SQLite storage and a clean environment. The harness generates fixture credentials and binds to localhost. The runner samples the storage guard every 30 seconds during the full phase and aborts if free space falls below 20 GiB or the fixture reaches 2 GiB. The run uses the host's existing sleep settings.

The pilot uses `--duration 5`. The full phase invokes the pinned copy of `qualification/run.py` with:

```sh
python3 qualification/run.py --server-bin <pinned-release-binary> --full --rate 0.2 --peer-rate 0.1 --concurrency 3 --hot-keys 128 --cold-keys 512 --hot-percent 10
```

The 24-hour soak schedules 17,280 tenant A requests and 8,640 tenant B requests. Use the soak's HTTP 200 counts for admitted primary requests. The harness separately reports approval follow-ups, the initial burst, and client skips. Successful request p99 values are histogram upper bounds in milliseconds. Compare the before and after restart receipt matches by tenant.

Use the timing JSON for start, end, wall and monotonic durations, and the maximum sampled fixture size. The gap log records host scheduling gaps over 65 seconds. Match those timestamps against the host's read-only `pmset -g log` sleep and wake records before attributing any omitted requests to OS sleep. The load generator drops ticks it missed during its deadline window.

The build used the local working tree. `source-head.txt` gives the base commit and `source-status.txt` lists local changes observed around build start. The tested binary digest in `environment.json` identifies the executable that actually ran. The worktree and its untracked files are not archived in this directory.

This fixture measures local SQLite longevity at low load. Separate tests measure 200 requests per second.
