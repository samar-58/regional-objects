# Generic jobs on SQLite and the replicated log

[The jobs drill](jobs.py) launches an HTTP owner and a worker that boots the embedded BusyBox guest. Each runs locally against synthetic data. It uses loopback listeners, a private temporary directory, generated credentials and a SQLite artifact store. The log variant also starts three local replica processes with SQLite epoch storage. There is no dependency on a model provider, remote execution service or an application.

## Reproduce

Build the release binaries as described in the [API guide](../../docs/jobs.md). Use Node 24 for the optional TypeScript step.

```sh
npm ci --ignore-scripts --prefix sdk/typescript
python3 -B qualification/unkernel/jobs.py --backend sqlite --sdk
python3 -B qualification/unkernel/jobs.py --backend log --sdk
```

The default `--bin-dir` is `target/release`. It must contain `regional-server` and `regional-worker`, plus `regional-replica` for the log backend. The default `--guest` is `guests/embedded/target/release/regional-embedded-guest`. Progress goes to stderr. The JSON report on stdout includes binary hashes, inputs, outputs, queue health samples, durations and test results.

## What the drill requires

1. The operator imports a fixture at `agent/fixture/project` and an empty scratch workspace at `agent/fixture/job.compute`. The drill deletes the source directory before running any jobs. An unauthenticated client receives 401. Ordinary workspace and object requests for the private queue receive 403.
2. The queue exposes its offline policy, time, memory and size limits. A mismatched profile or requested host network returns 422, leaves the source unchanged and creates no job record.
3. Before a worker starts, an identical submission returns the same job. A conflicting request under that ID returns 409. Repeated cancellation leaves the job cancelled with zero attempts.
4. The first execution checks `/work`, UID 1000, a non-writable password database and loopback as the only interface. It edits its input and writes an artifact. The source retains its original bytes. A separate job exits 7 and supplies failure logs.
5. The next job gets a clean fork. Its artifact differs from the first job's file at the same path. Both remain readable by ID and their root headers match. The worker heartbeat advertises the image that executed the jobs.
6. Both processes stop. The SQLite drill captures a verified [portable backup](../../docs/portable-storage.md) and opens a fresh database pair restored from its pin. The log drill reopens the existing replicas and artifact store. In each case a fresh owner cache must recover the reports, receipts and artifacts.
7. A source edit marks earlier reports stale. The next job sees the updated input, while an earlier artifact remains pinned. With `--sdk` the [TypeScript example](../../sdk/typescript/examples/smoke.ts) writes and reads a file, submits another real job, waits for its terminal report and reads the file from the job output after reconnecting by ID.

## Direct SQLite worker with multiple profiles

Supply a verified [Bun toolchain](durable-bun.md) directory to exercise local dispatch after the HTTP worker stops. This stage runs one worker with a BusyBox default, an exact Bun route for `job.js`, one slot and a 192 MiB guest reservation budget. The worker opens the restored authority directly and uses a heartbeat-only credential on loopback. The drill pins the observed Bun image, checks UID 1000, loopback and absence of the worker credential in the guest, then reads the runtime version from the published output and checks the source root.

```sh
python3 -B qualification/unkernel/jobs.py --backend sqlite --sdk --bun-tools "$work/tools"
```

## Local results on 15 December 2026

Both release runs passed on macOS arm64, including the SDK. Each backend produced three successful fixture jobs, one intentional nonzero exit and one pre-dispatch cancellation. Both preserved the original output across queue reuse and owner replacement. SQLite also preserved the jobs after moving to the recovered pair. The shared worker ran Bun 1.3.1 on the pinned image in one attempt. See [the separate crash drill](jobs-recovery.md) for the worker-loss, stale-attempt and single-replica-failure tests and binary digests.

These runs cover a single physical host. Separate storage hosts, independent epoch authority, sustained capacity, replica quorum loss and untrusted public multi-tenancy still require qualification.
