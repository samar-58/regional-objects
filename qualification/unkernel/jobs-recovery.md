# Jobs recovery after owner and worker loss

This drill checks whether a delayed worker can publish after its lease expires. It runs a real BusyBox job twice and requires exactly one committed output. It uses the same synthetic project, temporary credentials and process helpers as [the jobs drill](jobs.md).

## Reproduce locally

From the repository root, use a release build with the jobs API and embedded BusyBox guest. The log run also needs a log-enabled server and `regional-replica`.

```sh
python3 -B qualification/unkernel/jobs_recovery.py --backend sqlite
python3 -B qualification/unkernel/jobs_recovery.py --backend log
```

The default binaries are in `target/release`. The guest defaults to `guests/embedded/target/release/regional-embedded-guest`. Override these paths with `--bin-dir` and `--guest`. Allow about 40 seconds per backend for the real 35-second lease and alarm scan. Progress goes to stderr. The JSON report on stdout includes the binary and guest hashes, input and output roots, attempt count, elapsed time and publication checks.

All listeners bind to loopback. Each run creates a private temporary directory for its databases, caches, credentials and logs. It downloads no fixtures and uses no deployment configuration. On the log backend, the drill starts three replicas, kills one before the first owner starts and reserves its port without listening. Both surviving replicas must support admission, takeover, publication and replay. Epochs and workspace artifacts use local SQLite.

## Fault and assertions

1. Import the source and a private scratch tree, delete the host fixture, then submit the job through the public API. The guest checks the original source, appends its input to a new artifact and overwrites its private copy of the input.
2. Hold the real worker's first publication request on a loopback relay. Require a successful staged edit while the public job is still running and file reads return HTTP 409. Kill the worker and owner with SIGKILL before forwarding that request.
3. Open a fresh owner cache against the same durable storage. Check that the first result is still private. Advance the user's source to a different revision, then start a replacement worker. The normal expiry alarm must permit exactly attempt two, using the same image and the original fork.
4. Hold the replacement publication. Deliver the first worker's exact request while attempt two is active on the same generation. The owner must record a fresh rejection and leave the job unchanged. Release attempt two and require one successful publication, one call, one run and exactly one generation advance.
5. Restart the owner again. Replay both publication requests and the original job submission. The first decision must remain rejected, the second accepted and the completed job unchanged. Read the artifact with its output digest, verify the original input appears exactly once, and confirm that the user's newer source remains intact with no job artifact.

The test covers a crash after the guest stages its edit and before the owner receives it. It does not simulate losing a replica quorum, losing the artifact database or running hosts in different failure domains.

## Local result on 15 December 2026

Both runs passed on macOS arm64 against the working tree with the private `job.compute` object. Times run from submission acknowledgement to the recovered job's terminal response. Each row is one fault injection.

| Backend | Elapsed | Successful attempt | Committed outputs | Late first result |
| --- | ---: | ---: | ---: | --- |
| SQLite | 36.245 s | 2 | 1 | Rejected |
| Replicated log with 2 of 3 replicas online | 36.211 s | 2 | 1 | Rejected |

Both published generation 2 from the generation 1 fork. The 25-byte artifact contained the original input once. Both reported `source_current: false` and retained the edited source. The third owner replayed both decisions unchanged.

| Item | SHA-256 |
| --- | --- |
| Server | `e9599a1ccffed5ff67a1817b6b3ae48e14cff326fd2535553687b1d34c2698cc` |
| Worker | `eb1a1c3335f219de26e468e0f3d448787d74796c83f52a04491295a4f90e67f6` |
| Replica | `8c03e937dd2838bf56328485994d5cf28653bc9ef2e2dbab107928b864479bbc` |
| Embedded guest | `152b184f5728a47a6116f666ead39d483c5227cb289032306843a0726dd918ff` |
| Published artifact | `999954053dfe886088456a8ba2c1472e6d34d29a1fb932dfb1c35b83f4e5d734` |
