# Local Git with a larger index and split packs

**13 December 2026 · Check every output file before import.** The [packed repository drill](git_packs.py) at `cfb9192` on `feat/offline-git-packs` exercised 1,027 tracked files. Both [SQLite](git-packs-sqlite.json) and the [three-replica log](git-packs-log.json) recovered the staged index and original pack bytes after owner and worker replacement. Keep the 8 MiB file limit and existing deadlines. The earlier [Git drill](durable-git.md) covers an imported source archive with its own origin record. This experiment imports a synthetic directory containing local Git history explicitly.

## What fit

The host generated 1,024 short text files and three deterministic binary files. Apple Git 2.50.1 wrote one commit with fixed author and timestamps. The host used a private repository without templates or user configuration. Disabling delta search and compression made the file size boundary repeatable. The guest used the pinned Linux arm64 Git 2.47.3 executable in the [Python profile](durable-python.md).

- A pack containing only an 8,388,608-byte blob occupied 8,389,295 bytes even with `--max-pack-size=8m`. The worker rejected it with `EFBIG`. A single object can exceed the limit after encoding.
- The fixture commit occupied a 9,239,659-byte pack. Import also failed with `EFBIG`. Repacking the same history with `--max-pack-size=8m` produced 8,127,486-byte and 1,112,205-byte packs. The same destination accepted the split version at generation zero. Import stored 22,677,036 bytes including the working files, Git executable, packs, indexes and workspace manifests.
- The guest created its own index with `git read-tree HEAD`. SHA-256 of the complete NUL-separated `git ls-files --stage` output matched the host. Full Git object verification and an independent hash of a 3,968 KiB packed blob passed before and after restart. A same-length edit to `src/0999.txt` appeared as an unstaged change and then a staged change.
- The 82,215-byte staged index, edited file, agent state, both packs and all pack index files survived a cold restart byte for byte. The staged blob was `54fdf4ce3a8650d9d7432dd70a991c20ffe391fe`. Restoring the index and working file reproduced the original staging list and file contents. Git reported a clean tracked tree.

The two independent runs had identical roots through the second pack check. After `git restore`, the two workspace roots differed. Both reported the same changed paths, file contents and Git staging list. The [smaller experiment](durable-git.md#checks-across-runs) found variation in Git's recorded device numbers. This run did not isolate the differing bytes in the restored index. Check logical Git identity across independently created workspaces and require an exact byte match across restart of one workspace.

## Local cost

Both runs used the [same Mac, guest configuration and local artifact storage](durable-python.md#local-measurements). The replicated log ran first. All ten calls per backend succeeded on the first attempt. Each run read 96,785,173 logical bytes, fetched 55,514,913 artifact bytes, stored 497,285 more bytes after import and recorded 1,282 cache hits. The longest observed guest command took 1,022 ms.

| Owner | Cold median / p95 (ms) | Warm median / p95 (ms) | Peak guest RSS (MiB) | Peak worker + guest RSS (MiB) | Idle worker RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 1,485 / 1,787 | 1,272.5 / 1,620 | 246.11 | 283.67 | 37.55 |
| Replicated log | 1,529 / 1,792 | 1,359.5 / 1,600 | 248.14 | 283.98 | 37.64 |

Cold samples cover index creation and restart inspection. Eight warm samples cover different operations. These wall times include admission, discovery and publication. Nearest-rank p95 is the maximum. Memory samples every 75 ms can miss peaks and count shared pages twice. Totals exclude owner, replicas and harness. No idle guest remained.

## Reproduce

Follow the [Python build and preparation instructions](durable-python.md#reproduce) through creation of `$work/tools`. Use a host with Git, `ar` and `curl`. Run from the repository root.

```sh
python3 -B qualification/unkernel/git_packs.py "$work/tools" > "$work/git-packs-sqlite.json"
python3 -B qualification/unkernel/git_packs.py "$work/tools" --backend log --offline > "$work/git-packs-log.json"
```

The first command fetches and verifies the pinned Git package if needed. Use `--offline` on both commands with a populated cache. All generated history and binaries stay in disposable directories. No production changes or storage migration are needed. This fixture covers one commit and local Git built-ins. Deep histories, delta chains, submodules, hooks, remote operations, automatic repacking and a read-only Git runtime remain open.
