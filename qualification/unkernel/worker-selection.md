# Worker selection on a shared queue

**13 December 2026 · Local qualification.** Adopt explicit [worker pools](../../crates/worker/README.md#shared-queue-routing) for mixed execution profiles. Keep a compatible worker available for outstanding retries. The [SQLite](worker-selection-sqlite.json) and [three-replica log](worker-selection-log.json) reports agree on all scenarios, marker bytes, image identities and admission order.

The [drill](../../ops/demo/worker_selection.py) ran at `8b97f6b` on `fix/worker-selection` with Rust 1.100.0 release builds, Python 3.14.2, macOS 26.0.1 and an 8 GiB Apple M2. All processes ran on one machine using loopback and temporary SQLite artifacts. Each worker had one slot. The embedded guest used baseline Wasm, arm64 JIT and macOS isolation. The RSS guard was 256 MiB for BusyBox and 768 MiB for the developer profiles. The incompatible BusyBox control changed the Wasm compiler setting. The reports include binary hashes and execution fingerprints.

## Observations

The baseline at `e1eff31` captured seven cases. An ungranted worker could cancel another worker's job. Its delayed cancellation for call one could stop call two even after that call started. The sorted scheduler also let ten newly arriving names precede a continuously waiting name.

Each backend ran eleven cancellation and retry scenarios. A relay held real requests across worker termination and delivered them in a chosen order. The harness verified the ledger, current root, published marker, readiness and replay receipts.

- An unrouted worker missing a grant inspected the pending call without changing it. A worker in an excluded pool with a valid grant skipped inspection. An authorized replacement completed the job. An assigned worker with the grant revoked cancelled before claim.
- A denial for call one failed after claim, after publication, between two calls and after the second claim. Both two-call races published exactly two writes. A client cancellation after the first claim still stopped both calls and rejected the private result.
- After a real 35-second expiry, the wrong image with or without a grant, missing tree storage and a missing grant without assignment all left the retry ready. Attempt two used the original image and input, reproduced the private output and published once. A denial captured before the first claim and another captured before the retry both arrived too late to cancel it.
- In a separate expiry, revocation by the matching assigned worker recorded exit 125, stopped the next tool and left the generation at zero.

Two additional checks covered placement and admission.

1. Two workers had the same tenant grant. The tenant default ran Python 3.13.5. An exact route sent `web` to Bun 1.3.1. While only Python was up, `web` remained ready through three discovery passes. Each worker inspected only its assigned agent and published the expected version on its first attempt.
2. The harness queued `zzz` and inserted one name per discovery pass, from `m00` through `m09`. For both tenants and objects within one tenant, `zzz` ran immediately after `m00`. All eleven outputs were correct. First observation still breaks ties lexically.

These controlled deliveries check correctness. They do not measure the frequency of races, sustained capacity or fleet-wide fairness. Queue positions survive only while a single worker keeps seeing the key. Pool membership is trusted deployment configuration. An absent pool or image can leave a call waiting until a matching worker returns or the client cancels.

## Recovery and compatibility

The same release worker passed the four [mounted crash cases](../../ops/demo/README.md#offline-guest-recovery) on each backend. The [Node](durable_node.py), [Python](durable_python.py) and [Bun](durable_bun.py) drills each recovered a single append on attempt two on both backends. All six runs preserved the shared dependency. Each incompatible retry kept its pin and workspace through a rejected late result, then the client cancelled it. Eight invalid routing configurations failed before opening a local database.

The workspace suite passed 420 tests with nine ignored. The [local HTTPS model fixture](../../ops/model-drill/README.md) saw zero requests for the unconfigured tenant, both with and without assignment. The [MCP client](../../ops/demo/external_agent.py) passed against the Node SDK host and embedded guest, including client cancellation, receipt replay and a service restart.

## Reproduce

Run from the repository root on a trusted Unix host. The first builds and [Python](durable-python.md#reproduce) and [Bun](durable-bun.md#reproduce) preparation can fetch dependencies. Add `--offline` to both preparation commands with a populated cache. Each preparation needs a fresh destination.

```sh
export RUSTUP_TOOLCHAIN=1.100.0
npm ci --ignore-scripts --prefix guest-shell
cargo build --release --locked --manifest-path qualification/unkernel/embedded/Cargo.toml
cargo build --release --locked -p regional-server -p regional-worker -p regional-replica
work=$(mktemp -d)
python3 -B qualification/unkernel/python_toolchain.py "$work/python"
python3 -B qualification/unkernel/bun_toolchain.py "$work/bun"
for backend in sqlite log; do
  python3 -B ops/demo/worker_selection.py --backend "$backend" --toolchains "$work" \
    > "$work/worker-selection-$backend.json"
done
```

Omit `--toolchains` to skip only the Python and Bun pair.

**Rollout and rollback.** Drain old workers and upgrade the owner before starting routed pools. All workers on a mixed queue need the same policy. Keep grants and immutable images consistent within a pool. To disable routing, drain the pools and restore a homogeneous deployment that can finish any pinned retries. No storage format changed. Repeat the mixed-profile trial with a shared Linux parent budget, worker loss and a surviving peer before setting deployment limits.
