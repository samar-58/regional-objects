# Native verification on a pinned fork

**Local qualification, 13 December 2026.** The [public API](../../docs/project-verification.md) and [drill](verification.py) at `2d16ac9` on `feat/native-verification` used an embedded arm64 Bun 1.3.1 worker on macOS. [SQLite](verification-sqlite.json) and the [three-replica log](verification-log.json) agreed on all source and output digests, execution fingerprints, exit codes and freshness decisions. Both used local SQLite artifacts. This is a trusted synthetic workload.

## Evidence

The [preparation command](../../ops/prepare_bun_cache.py) verified a local `is-number@7.0.0` archive and created a tenant layer. The project had no cache or installed packages. Its manifest included a postinstall hook that would have created a marker. Each check required that marker and the previous bundle to be absent before running tests.

1. A clean installation passed four tests and built a bundle. The bundle matched the independent [prepared dependency control](bun-cache.md) with SHA-256 `30a9c777a0618f0e21e45335e7f1aedf9d3641bbc16d266432db88609beaea22`.
2. A second verification pinned the clean revision. Before worker startup, a source edit broke the zero boundary. The check still built the original bytes, but its report returned `source_current: false` and `ok: false`. After the scratch agent advanced, the earlier report returned no output root.
3. Checking the broken revision produced exactly one failing test and exit 1. No build artifact was present at that output root.
4. The repair was queued before restarting the owner. A fresh worker and owner reproduced the original tree and bundle. Each check completed on attempt one and left the source agent's entire inspection unchanged.
5. A cancelled check returned no output or pass. Existing `node_modules` and changed lockfile bytes each produced HTTP 422 before publication. Reposting each original request with the stale scratch generation produced HTTP 409.

Each backend ran four commands, each with a cold worker and a 192 MiB guest. The three successful executions per backend include the stale control. Worker startup through observed completion for those three had median / nearest-rank p95 of 1,824 / 1,831 ms on SQLite and 1,805 / 1,819 ms on the log. These timings exclude fork admission and include polling. The reports separate startup to claim, claim, execution and publication. The failure cases are recorded separately. There were no warm samples.

The maximum sampled guest RSS was 264.52 MiB and maximum combined worker and guest RSS was 279.27 MiB. Sampling at report polls can miss peaks and double-count shared pages. No guest remained after each publication. The first build stored 12,809 new artifact bytes on each backend. The repeated clean and repaired builds stored zero new bytes. The reports include image reads, workspace reads and cache counters.

## Reproduce

Follow the [Bun preparation guide](durable-bun.md#reproduce) through creation of the release binaries and `$work/tools`. Use `--offline` on toolchain preparation with a populated cache. From the repository root run

```sh
python3 -B ops/test_prepare_bun_cache.py
python3 -B qualification/unkernel/verification.py "$work/tools" --backend sqlite
python3 -B qualification/unkernel/verification.py "$work/tools" --backend log
```

The drill uses temporary databases, random credentials, loopback and an offline guest. Keep verification opt-in. Before deployment test larger dependency graphs, actual deployment resource budgets and sustained verifier reuse. The verification agent retains history and storage. To roll back, disable new admissions, drain the queue and remove the verifier configuration. No production data or deployment settings changed.

## Browser qualification · 14 December 2026

The [browser drill](browser_verification.py) ran on both the SQLite owner and three-replica log with local SQLite artifacts, release binaries, the [reviewed arm64 Chromium image](../../guests/embedded/README.md#local-browser-image) and a 1,100 MiB macOS RSS guard. The verification worker used a 25-second Chromium command budget, a 30-second supervisor deadline and a 35-second claim lease. Build commands used the offline BusyBox guest.

The build copied one HTML file into `dist`. The browser ran against a separate fork rooted at that directory. The first check returned exit 1 with 33 CSS pixels of overflow, the clipped sample and the expected console error at 375 px. The other two widths were clean. The second build repaired the layout on its fork and passed at all widths. The client compared the original project state after each check, retrieved the first report after scratch reuse and verified all six PNG checksums on each backend. Corresponding images matched across backends. All three changed after repair.

| Owner | Initial preview | Repaired preview |
|---|---:|---:|
| SQLite | 19.36 s | 18.09 s |
| Replicated log | 18.44 s | 18.55 s |

Each timing covers one cold worker from startup through observed completion and shutdown. These are local measurements for a small static page with CPU rendering and WebGL disabled. Run the [qualification commands](../../docs/project-verification.md#experimental-static-previews) on the target deployment before enabling the browser verifier.

## Client integration · 14 December 2026

A separate client application exercised Regional Objects `90ebd00` locally with the SQLite owner and separate build and Chromium pools. The client checked capabilities at the pinned revision, rejected a changed Bun lockfile, and verified PNG dimensions and SHA-256 at all three widths. A mobile layout failure produced overflow, clipped text and a console error. The client restarted after admitting the repaired preview, recovered the same run, and retained both sets of images and the original build artifact. An edit invalidated the pass.

In a separate test the Codex CLI used a scripted model endpoint. The model received the 375 px diagnostic through `check_project`, requested an edit, and the client built and captured the edited revision automatically. Both checks ran in isolated forks and only the requested edit changed the project.

For the next runtime qualification, exercise a frontend with scoped packages, multiple versions and native build dependencies. Clients still need a way to distinguish an offline worker from a busy queue when `worker_available` is null. The current 20-second build budget and 4 KiB of logs also limit larger projects. The client reports missing capabilities and has no alternative executor.
