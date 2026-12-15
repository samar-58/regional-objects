# Worker admission budget

Use a guest RAM budget when a single worker serves [several execution profiles](../crates/worker/README.md#sharing-a-worker-across-guest-pools). Set these variables in the worker process along with its usual routes and grants.

```sh
export REGIONAL_WORKERS=4
export REGIONAL_GUEST_MEMORY_MIB=512
```

`REGIONAL_WORKERS` limits all concurrent turns to 1–64, with a default of four. Each tenant can have one active turn in the process. Leaving `REGIONAL_GUEST_MEMORY_MIB` unset preserves slot-only scheduling. Setting it adds a ceiling on the sum of reserved guest RAM across all local pools. Supply a positive decimal integer of at most 4,294,967,295 MiB. An invalid value or a ceiling smaller than the largest configured local guest fails startup before the worker opens the queue.

The worker reads each toolchain's RAM from the deployment profile. The current reservations are as follows.

| Turn | Guest MiB |
| --- | ---: |
| Host-only pool or tenant without a guest grant | 0 |
| Inline shell or BusyBox | 64 |
| Python | 128 |
| Node or Bun | 192 |
| Chromium | 512 |

In the example, two Bun guests and a Python guest fit together. A Chromium guest needs the entire guest budget. A host-only tenant can use a remaining slot in either case.

## How a turn gets a slot

1. The worker selects locally routed objects and rotates through waiting tenants and their objects. It checks the tenant's guest grant using the same deployment configuration as execution.
2. Before dispatch, the worker subtracts reservations for active turns, including objects that have left the ready index. It also charges every admission in the current batch. A guest-capable turn reserves its profile's RAM for the entire turn, even if it ultimately performs a host or model operation. The next operation can change between discovery and claim.
3. If the next eligible guest cannot fit, it keeps its place and later guests wait. This may leave some RAM idle until existing turns finish. It keeps frequent small requests from starving a larger guest. Host-only turns for other tenants can still use available slots. Waiting takes no execution lease and the caller's deadline continues to run.
4. The next scheduling pass releases both the slot and its reservation when it removes a finished thread. An error or cancellation needs no separate counter update.

When [worker health reporting](../crates/worker/README.md#worker-health) is enabled, each sample uses the same reservation calculation as admission. A free slot alone may still leave a profile waiting for RAM. The sample is advisory and grants no reservation.

## Sizing and isolation

Each process accounts for its own work. Split a machine's budget between workers or run one shared worker. Include capacity for the owner, runtime, image cache, guest process overhead, and other services. Measure simultaneous workloads on the target host before increasing concurrency. A 512 MiB guest budget alone gives no assurance that a 512 MiB machine can run Chromium.

This setting controls admission only. Configure [Linux cgroups](../crates/worker/README.md#linux-guest-isolation) or [macOS isolation](../crates/worker/README.md#macos-guest-isolation) separately for per-child limits. See the [Linux profile measurements](../qualification/unkernel/linux-toolchains.md) for the difference between guest RAM and host memory charges.

Restart the worker to change the budget. To test admission and fairness locally, run `cargo test --locked -p regional-worker --all-features --bin regional-worker schedule::tests`.
