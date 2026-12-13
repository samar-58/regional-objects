# Offline Git in a durable project

**13 December 2026 · Local experiment only.** Git 2.47.3 can track files, stage a change and recover the index after a cold restart inside the [Python guest](durable-python.md). The [drill](durable_git.py) at `7be2c7d` on `experiment/offline-git` supplies a verified Git executable as a project dependency. It adds no worker setting, remote connection or automatic repository initialization.

## What persisted

1. The harness prepares the locked Python fixture, wheel and Linux arm64 Git binary. It streams five files (4,149,482 bytes, zero skips) through the [archive API](../../docs/workspace-api.md#github-import-and-recovery) with a synthetic PAX commit. It checks the complete diff against the empty tree. No host checkout or Git history enters the guest.
2. A disposable guest checks the binary hash, confirms `.git` is absent and initializes a new repository with an empty template, no remotes and a fixed fixture identity and date. It commits only the two Python sources and lockfile. The driver independently constructs the three blob IDs, tree ID and commit ID. It checks the ref and all 12 new metadata paths. The local commit is `09717ba74b9a9f04bb3836c262ad6cca8e560284`. The original archive commit and workspace origin digest remain unchanged.
3. The three tests pass. An equal-length edit disables prerelease filtering. Another guest sees an unstaged modification, and exactly the prerelease test fails. Staging changes only the index and one loose object. The harness checks its expected Git blob ID and saves the index bytes.
4. The owner and worker restart with cold caches. The exact ledger, index and modified source survive. A new guest runs `git fsck`, verifies HEAD and the staged blob and sees a staged change. `git restore --staged --worktree catalog.py` recovers the original bytes. Tests pass again. The executable archive matches the independent Python build. The final check finds no tracked changes and leaves the workspace root alone.

A clean Git diff and an unchanged workspace root are separate checks. In a preliminary run, plain `git diff --exit-code HEAD` succeeded and rewrote the 286-byte index even with `GIT_OPTIONAL_LOCKS=0`. For the final check, `git -c diff.autoRefreshIndex=false diff --exit-code HEAD` preserved the root. Restoring a tracked file also leaves the staged loose object in the object database. Use a workspace checkpoint if the entire directory, including metadata, must return to a prior state.

## Checks across runs

The [SQLite](durable-git-sqlite.json) and [three-replica log](durable-git-log.json) runs matched on the imported root, Git commit, staged blob, all 11 calls' changed paths and exit codes, original repository metadata and final archive SHA-256. Both used the same [Python image and host configuration](durable-python.md#local-measurements) and local SQLite artifacts on one Mac. The replicated log ran first.

**Expect byte stability on restart within a run.** The staged index and workspace digest survived each restart. Independent initializations had different workspace digests. A five-run SQLite control reproduced both post-init digests. Four had prefix `8629b773`, one had `82cf9fb1`. Reading the 12 added files back showed that only `.git/index` differed. The device numbers in its three stat records were 30 or 31 (offsets 31, 111 and 191). The trailing 20-byte checksum changed accordingly. Reproduce by repeating the initialization and comparing the pinned files listed under `calls[0].diff`. Keep the actual index bytes for recovery. Compare Git object IDs and build bytes when testing independent builds.

Each backend read 24,776,106 logical workspace bytes across the 11 calls, stored 13,334 new bytes after import and recorded 150 cache hits. Each call completed on the first attempt. The logs separate admission, discovery, claim, preparation, spawn, boot, command and publication. Samples use the same 75 ms polling and memory limitations as the Python drill. Both workers had zero idle guests. The two cold calls initialize or inspect a repository. The nine warm calls include tests and builds. These different commands describe the sequence and cannot isolate the cost of a cold cache. Each p95 is the largest observation.

| Owner | Cold median / p95 (ms) | Warm median / p95 (ms) | Peak guest RSS (MiB) | Peak worker + guest RSS (MiB) |
| --- | ---: | ---: | ---: | ---: |
| SQLite | 1,195 / 1,206 | 1,049 / 5,843 | 272.42 | 296.92 |
| Replicated log | 1,193 / 1,197 | 1,095 / 5,813 | 278.31 | 302.88 |

## Reproduce

Build the worker, server, replica and guest using the [Python instructions](durable-python.md#reproduce). From the repository root run

```sh
work=$(mktemp -d)
python3 -B qualification/unkernel/python_toolchain.py "$work/tools"
python3 -B qualification/unkernel/durable_git.py "$work/tools" > "$work/sqlite.json"
python3 -B qualification/unkernel/durable_git.py "$work/tools" --backend log --offline > "$work/log.json"
```

The host downloads and verifies one Debian Git package before starting the first drill. It extracts only the pinned executable, with no host installation. Use `--offline` on both preparation and drill commands once their caches are populated. The runtime image stays read-only. The 4,081,272-byte Git binary lives in the writable workspace under `vendor/` and the drill checks its SHA-256 before each Git command. Treat all project executables and configuration as tenant code. Only use synthetic or trusted inputs for this drill.

The experiment exercises built-in local commands in one small repository. It omits packfiles, credentials, remote transports, hooks, submodules, LFS and large repositories. The 8 MiB file limit applies to Git objects, packs and indexes. No change to the archive decoder or publication protocol is needed. To roll back, discard the temporary project. Before general use, test larger indexes and pack limits and decide whether to ship Git as part of an immutable toolchain.
