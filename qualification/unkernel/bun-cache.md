# Frozen Bun installs from a tenant cache

**13 December 2026 · Keep the prepared layer for this project.** The [cache drill](bun_cache.py) at `d64f378` on `feat/offline-bun-cache` installs the same locked dependency as the [Bun control](durable-bun.md) inside a Linux guest. Both routes passed the four named tests and built identical bundles before and after an owner and worker restart. An install adds a command and another copy of the package to each agent's storage. This small fixture gives no reason to deploy a registry service.

## What the drill verifies

- [Preparation](bun_toolchain.py) verifies the pinned [lockfile](fixtures/bun/bun.lock), SHA-512 of the npm archive, Debian disk and Linux arm64 Bun 1.3.1 binary. The drill checks the exact dependency record and imports the extracted files as a tenant layer at `.bun-cache/is-number@7.0.0@@@1`. The layer digest pins the names, contents and modes for this version of Bun. The prepared control mounts the same files under `node_modules/is-number`.
- Each install receives the expected SHA-256 hashes of the lockfile, project manifest and four unpacked files in the command. The shell checks the cache shape, rejects links and verifies the bytes before starting Bun. An empty cache, a changed lock and a same-size change to the package each exited 42 without a workspace change. This preflight is specific to the fixture. The guest had only loopback and the registry override pointed at an unused loopback port.
- Bun ran with `--frozen-lockfile --ignore-scripts --backend=copyfile`. A separate project with preinstall, install and postinstall hooks produced no marker. Every first install added exactly the four expected files. Reading each back at the published root verified its bytes. A second install in a fresh guest on the same worker preserved the root.
- Importing the layer digest under another authorized tenant failed with `EIO`. After importing the identical package into that tenant's storage, the same command succeeded. Both projects started at the same root.
- Corrupting a backing blob in the disposable SQLite artifact database caused exit 125 and discarded a private write. This check needs a project with no previous install. The first exploratory run on an installed project succeeded because a verified copy with the same digest was already available in the agent's own store. A checkpoint restore can leave those objects behind. Each clean sample therefore uses a fresh agent and worker.

## Local results

The [SQLite report](bun-cache-sqlite.json) and [three-replica log report](bun-cache-log.json) matched across 21 calls on project, root, generation, diff, exit, attempt and available staging counters. All calls completed on attempt one. Both used local SQLite artifacts and the [same host, binaries and 192 MiB guest profile](durable-bun.md#local-results) as the prepared experiment. The bundle SHA-256 matched the previous control at `30a9c777a0618f0e21e45335e7f1aedf9d3641bbc16d266432db88609beaea22`.

| Owner | Install | Wall median / p95 (ms) | Guest command median / p95 (ms) | Peak guest RSS (MiB) | Peak worker + guest RSS (MiB) |
| --- | --- | ---: | ---: | ---: | ---: |
| SQLite | First | 1,358 / 1,366 | 487 / 490 | 237.72 | 255.00 |
| SQLite | Second | 853 / 858 | 472 / 473 | 241.09 | 258.48 |
| Replicated log | First | 1,358 / 1,372 | 489 / 490 | 233.34 | 250.52 |
| Replicated log | Second | 849 / 856 | 478 / 493 | 245.12 | 262.53 |

Each row covers three samples. Nearest-rank p95 is the maximum. Wall time includes discovery and publication. The first call also indexed 175,265,536 image bytes. The second reused that index and found an installed package. Guest command time includes the shell checks. The reports separate queue, claim, startup, image reads, command and publication. Sampling every 75 ms may miss peaks or count shared pages twice. Worker totals exclude the owner, replicas and harness. Idle workers held 17.34–17.77 MiB RSS and had zero guests after each install.

The 3,730-byte tarball expanded to 9,615 file bytes. The standalone cache stored 10,238 bytes including manifests. The prepared layer stored 10,228. With both in one tenant, adding the cache after the prepared layer cost 131 bytes because only the top directory differed. Each first install fetched 11,391 workspace bytes with zero cache hits and stored 11,084 new bytes in the agent. Each second install fetched 11,084 bytes, recorded five hits and staged and stored zero bytes. These counters exclude toolchain image reads.

## Reproduce

Use the [existing Bun build and preparation steps](durable-bun.md#reproduce) through creation of `$work/tools`. Run from the repository root with the matching release binaries.

```sh
python3 -B qualification/unkernel/bun_cache.py "$work/tools" > "$work/bun-cache-sqlite.json"
python3 -B qualification/unkernel/bun_cache.py "$work/tools" --backend log > "$work/bun-cache-log.json"
```

Use `--count` to vary the number of independent pairs. Only the host preparation step can fetch packages. The drill uses synthetic projects and temporary databases. Discard them to roll back. No production configuration, execution fingerprint or storage format changes. This covers one pure JavaScript dependency. A broader cache needs tests with transitive dependencies, scoped names, multiple versions and explicit policy for links, native extensions and install scripts.
