# Recovering a shared workspace on a fresh Linux VM

**13 December 2026 · Adopt verified restore for offline SQLite pairs.** A fresh Ubuntu VM recovered the edited project, its peer and a fork from a macOS backup. A second restore on macOS produced the same file hashes, receipts, staging counts and final heads. The VM had its own disk and no host mounts or checkout. Both systems ran on one physical Mac. Recovery after loss of that machine remains untested.

The [drill](../../ops/demo/workspace_recovery.py) and [restore command](../../ops/workspace_restore.py) were recorded at `61f891f` on `feat/workspace-pair-recovery`. Compare the [source report](workspace-recovery-source.json), [Ubuntu restore](workspace-recovery-linux.json) and [macOS control](workspace-recovery-local.json). Both restores matched manifest SHA-256 `8585415fa6ed5b18299ee91c137636f7d48eafaadb426c7d0a96dbd13e83eba6` and both database hashes. The repository contains the reports only. Each new run creates its own backup and report.

## What survived

1. Two projects mounted one tenant layer containing an 8 MiB file. The source saved a checkpoint, changed byte 4,198,400 from `Q` to `1`, forked the resulting root, then changed the project byte to `2`. A further 67 writes to a counter pushed the original and forked roots out of the project's 64-entry recent history. A lookup of the forked digest through the project returned HTTP 409.
2. The peer staged the first 256 KiB of a 262,148-byte upload. After the owner and workers stopped, [offline compaction](../../ops/workspace_snapshot.py) dropped five unreachable artifacts from the backup. The copy contained 32 full-size chunks in the shared layer and two in the project. Neither the fork nor the peer had a private copy of those chunks. Upload parts live in a separate table.
3. Each destination verified the transferred pair in a private directory before starting the owner. The three original states, heads and complete files matched. The fork receipt matched and replaying the first admission returned its original receipt without changing state. The peer's upload still had offset zero. Appending the four-byte tail and committing it recovered the expected file.
4. Fresh workers read `2` in the project, `Q` in the peer and `1` in the fork. Editing the fork to `3` left both other files intact. A restore against stale generation 69 returned HTTP 409. Restoring against generation 70 published the original checkpoint digest at generation 71. A final read advanced it to 72. Another owner restart verified all three full files, heads and the completed upload.

Each of the two source commands and five commands per destination completed on its first attempt. Every command used a new worker and disposable BusyBox guest with baseline Wasm compilation. Each read one 262,144-byte chunk, had zero worker cache hits and fetched 264,656–264,786 bytes including metadata. Read-only calls staged nothing. Each one-byte write stored 264,656 bytes across four objects. The drill separately read and checked the complete 8 MiB file through the owner API after each command. Cold here refers to the worker's artifact cache. The OS page cache could be warm.

The five verification calls took a median 1,039 ms on Ubuntu and 1,584 ms on macOS. Nearest-rank p95 was the largest sample on each, 1,044 and 1,592 ms respectively. These timings include submission, polling and worker teardown. The drill measures correctness. It collected no warm samples, phase timings or memory peaks. See the [mounted edit measurements](workspace-chunks.md) for those costs.

The separate [1 GiB import drill](../../docs/workspace-api.md#github-import-and-recovery) also [passed locally](workspace-recovery-import.json). It interrupted staging, retried from the old head, compacted the backup and ran the restore CLI with the recorded manifest hash. The restored owner served the expected range in the final chunk at generation 1. The reported import time excludes backup and restore.

## Runtime and scope

The source and control used an Apple M2 with 8 GiB RAM, macOS 26.0.1 arm64, Python 3.14.2 and SQLite 3.50.4. The destination used Lima 2.3.1 in plain mode with two vCPUs, 2 GiB RAM, a 6 GiB disk, Ubuntu 24.04.5 LTS arm64, kernel 6.8.0-147-generic, Python 3.12.3 and SQLite 3.45.1. SQLite versions here describe Python's verification library.

The macOS release binaries came from the [mounted edit run](workspace-chunks.md). A separate Ubuntu builder compiled the Linux releases with Rust 1.100.0, locked dependencies, stripped debug info and default features disabled for the server and worker. The builder was deleted before starting the recovery VM. The reports record each executable's SHA-256 under `binaries` and the platform-specific execution digest under `calls[].image`. All source commands had finished before transfer. The new image ran new commands. No active guest or claim migrated.

The [operator procedure](../../ops/README.md#restore-a-workspace-pair) requires an unused destination. Preserve the old pair and backup until verification succeeds. If a check fails, keep writers stopped and retry with a known-good pair in another directory. No storage format changed. This covers an offline SQLite authority and local SQLite artifacts. Replicated logs, S3, external effects and concurrent reclamation need separate qualification.

## Reproduce

Use Python 3.11+ with SQLite deserialization on both hosts. Build the [embedded guest](../../guests/embedded/README.md#build-and-exercise) and native binaries for each platform before preparing data. Run from the repository root on the build machines.

```sh
export RUSTUP_TOOLCHAIN=1.100.0
npm ci --ignore-scripts --prefix guest-shell
cargo build --release --locked --manifest-path guests/embedded/Cargo.toml
cargo build --release --locked -p regional-server -p regional-worker -p regional-replica
```

For the Linux builder, set `CARGO_PROFILE_RELEASE_STRIP=debuginfo` in the environment and use `cargo build --release --locked --no-default-features -p regional-server -p regional-worker` for the last command. Install the destination's server, worker and embedded guest in `$HOME/bin`. Preserve the pinned `deno_web` and `deno_webidl` JavaScript files at the absolute Cargo registry paths used by the builder, as described in the [guest packaging notes](../../guests/embedded/README.md#execution-boundary). The recovery machine needs no project checkout or build tools.

On the source, create an expendable fixture and package the five Python files. The last command runs the optional same-host control against a separate restore.

```sh
umask 077
run=$(mktemp -d)
python3 -B ops/demo/workspace_recovery.py prepare "$run/backup" > "$run/source.json"
tar -cf "$run/tools.tar" ops/local_snapshot.py ops/workspace_snapshot.py \
  ops/workspace_restore.py ops/demo/smoke.py ops/demo/workspace_recovery.py
python3 -B ops/demo/workspace_recovery.py verify "$run/backup" \
  --source-report "$run/source.json" > "$run/local.json"
```

Transfer the complete `backup/` directory, trusted `source.json` and `tools.tar` to an empty private directory on the destination. Authenticate the report and scripts independently of the backup. The report supplies the expected manifest digest. Run from that directory within the upload's [one-hour lifetime](../../docs/workspace-api.md). Keep both clocks synchronized.

```sh
umask 077
tar -xf tools.tar
python3 -B ops/demo/workspace_recovery.py verify backup --source-report source.json \
  --bin-dir "$HOME/bin" --embedded-v8 "$HOME/bin/regional-embedded-guest" > linux.json
```

Success returns exit zero with `originalStatesAndReceiptsMatched`, `staleRestoreRejected` and `restartVerified` all true. Each verification uses a fresh temporary restore and removes it on exit. Repeat on independent hardware with the source unavailable for a physical host recovery test. Keep online collection disabled until [Milestone 3's reachability checks](../../docs/computer-roadmap.md#milestone-3--workspace-files-and-recovery) cover concurrent publication.
