# Project status

Regional Objects is early software. Run it for yourself or a team you trust, and keep backups. Do not use it to host strangers' code.

## Tested

The [CI workflow](../.github/workflows/rust.yml) runs the Rust workspace, the Linux guest, the TypeScript SDK, the MCP bridge, backup and restore, and the upgrade drill on every push. These local drills go further.

| Behavior | Evidence |
| --- | --- |
| An interrupted offline command retries and saves one result | [Crash demo](../ops/demo/README.md#watch-a-command-survive-a-crash) and [recovery drill](../qualification/unkernel/jobs-recovery.md) |
| Receipts, approvals and files survive killing the server and worker | [Smoke test](../ops/demo/README.md) |
| The replicated log keeps accepting writes with two of three local replicas | [Commit-path results](../qualification/v2-commit/README.md) |
| 10,000 sleeping agents use 22 MiB, and one wakes in about 0.4 s | [Sleeping agents](../qualification/fleet/README.md) |
| The native Linux guest saves the same files as the embedded one, and a Bun repair uses less CPU than Docker | [Native builds](../qualification/native/README.md) |
| 100,000 sleeping objects need no running process | [Density report](../qualification/density/REPORT.md) |
| A command longer than its lease survives a server restart, and a lost worker is replaced in about 35 seconds | [Long command drill](../qualification/native/long.py) |
| Thirty agents share one npm install, and a worker lost during it is replaced | [Package drill](../qualification/native/README.md#installing-packages) |
| A backup restores onto a fresh disk | [Workspace recovery](../qualification/unkernel/workspace-recovery.md) |

Most measurements come from one Apple M2 laptop with other work running. Treat them as evidence for that setup.

## Known limits

- **A command can run twice.** Only one result is saved. Commands in the default sandbox have no network, so a repeat has no outside effect. A model or provider call with an uncertain outcome is marked unknown and waits for an operator.
- **Recovery takes about 35 seconds.** A dead worker's lease has to expire before the retry starts. A command gets two attempts.
- **Commands are offline.** They have no internet access. The native Linux guest can [download npm packages](../crates/native-guest/README.md#install-npm-packages) through a read-only gateway. Results are capped at 4 KiB of text. Each has a 20-second budget. The native Linux guest can [allow up to an hour](../crates/native-guest/README.md#allow-longer-commands).
- **One trusted operator.** The personal launcher uses a single token that can replace every workspace, with no memory limit per guest. Hostile tenants are out of scope.
- **Browser previews are experimental.** They are off by default, and a blank page can still pass.

## Not proven yet

- Failover across separate machines, or after losing a zone or a region.
- A 24-hour soak. Every attempt so far [stopped early](../qualification/endurance/README.md), usually because the test machine ran low on disk.
- Sustained throughput. The last [five-minute run](../qualification/results/README.md) accepted 191.6 openings/s with p99 up to 389 ms. The goal is 200/s under 250 ms.
- Isolation and fairness with many busy tenants.
- Running cost compared with a container or a hosted sandbox.

Prebuilt binaries and images are not published. Building from source is the supported path. [Third-party terms](../THIRD_PARTY.md) explains why.
