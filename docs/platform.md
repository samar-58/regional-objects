# Regional Objects platform boundaries

A service can depend on a durable object without using an agent. A client can also run an offline job without a model, a repository integration or a particular cloud host. These entry points share storage and recovery primitives.

## Components

| Component | Responsibility | Boundary |
| --- | --- | --- |
| [Runtime](../crates/runtime/README.md) | Publish ordered SQLite turns, deduplicate event IDs, deliver alarms, expose committed state. | The default dependency tree excludes application handlers, job profiles, workers and network integrations. |
| [Named objects](../crates/agent/README.md) | The optional agent handler records workspace generations, execution intents, attempts and results. | Each object owns one transaction domain. File bytes and guest execution stay outside its turns. |
| [Job policy](../crates/jobs/src/lib.rs) and [HTTP owner](../crates/server/README.md) | Validate the request, both grants, deployment profile and input pin. Stage a private fork, then submit a durable intent. | The owner accepts an operator-defined queue. A client cannot supply host paths, mounts, secrets, a new image or a network policy. |
| [Workspace store](workspace-api.md) | Keep immutable chunks, manifests, dependency layers, roots and fork references. | Use a local database pair or separately qualified shared artifact storage. Changing the authority alone does not move workspace bytes. |
| [Worker](../crates/worker/README.md) | Match a route and image, schedule a tenant, acquire a lease and publish the result. | [Memory reservations](worker-budget.md) govern admission. OS controls and guest limits bound execution. Heartbeat observations grant no rights. |
| [Guest](../guests/embedded/README.md) | Run one command against a disposable Linux filesystem, with the input mounted at `/work`. | The worker validates file operations and serves verified toolchain blocks. The command has no external network or host credentials. |
| [Verification](project-verification.md) | Turn a typed check into install, test, build and preview stages. Validate browser evidence and freshness. | Each profile is explicitly provisioned. Chromium receives the static build output through a separate capture protocol. Applications own repair policy and UI. |

The [jobs API](jobs.md) uses the existing optional agent ledger internally. The [TypeScript client](../sdk/typescript/README.md) sees jobs and workspaces. Existing project verification keeps its own compatible HTTP contract and shares the atomic fork and execution machinery. Avoid introducing a second claim or recovery protocol for future clients.

## A command across failures

1. Read a named source's digest and generation. Write with both values as a precondition. A file retry reuses the same operation ID and body.
2. Submit a job ID with the selected digest. The owner authorizes both source and queue, stages reachable immutable data and publishes the fork, intent and queue alarm together. No guest runs during that transaction. A failed turn may leave unreachable staged data.
3. An eligible worker reserves a slot and guest memory. A fresh claim exchanges the queue deadline for an execution lease. The worker must observe its live attempt before launch. A replayed claim cannot launch another guest.
4. The worker stages the private output. The owner accepts a result only for the active run, attempt, base digest and generation. The result and new root become visible in one turn. A lease expiry permits one replacement attempt against the same image and original base. A delayed result loses authority even when its bytes match.
5. Read the report and its exact output root. Source edits affect the freshness flag. A later job cannot substitute its tree for an earlier output. Retention is bounded, so copy evidence out when durable retention is required.

## Operator choices

- **Small single host.** Use one SQLite authority and artifact pair, a local worker, conservative guest slots and the [portable backup procedure](portable-storage.md). The [Railway launcher](../ops/railway/README.md) is one personal configuration. It enables a narrowly scoped loopback health channel. Generic job provisioning uses the standard server and worker commands.
- **Independent compute.** Keep one fenced owner and use private authenticated HTTP workers with a [shared artifact store](workspace-s3.md). Separate browser capacity from build capacity. Apply memory and CPU limits to each worker on its actual host. The broad internal worker credential is a high-trust deployment secret.
- **Replicated authority.** The log backend can recover published turns from a surviving majority. The local qualification runs three replica processes on one machine with SQLite epochs. A production installation still needs an independent epoch authority, durable artifacts, independent failure domains, a tested ownership handoff and fencing during loss of quorum.
- **Dependencies.** Run the [package broker](package-broker.md) on a controlled preparation host. Approve public names and an exact lock digest before fetching. Import the verified cache as a tenant layer and bind the manifest and lock digests. The broker's registry access stays outside the guest.

## Remaining qualification and design work

| Area | Next acceptance test |
| --- | --- |
| Queue capacity | Persist a bounded waiting list and per-tenant quotas. Demonstrate fair progress under mixed load, backpressure, retry and cancellation. Today each queue admits one outstanding job and rotates at the ledger limits. |
| Isolation | Exercise Linux resource enforcement with mixed workloads on a dedicated host. Measure peak host memory, CPU saturation, process count and cancellation latency. Test worker credential scoping per pool before introducing lower-trust workers. |
| Dependencies | Expand reviewed lock metadata and platform-specific packages using real applications. Keep unsupported native binaries, scripts and registries closed until the corresponding policy and fixtures pass. |
| Storage | Restore from a separate physical host using an independently retained pin. Test a cold worker against shared storage, integrity failures, capacity exhaustion and safe garbage collection under concurrent fork publication. |
| Failover and placement | Demonstrate quorum loss and recovery across hosts, epoch fencing, and owner replacement with shared artifacts. Add explicit home-region routing, bounded transfer and residency tests before automated moves. |
| Operations | Run the protected long soak, collect queue delay, execution duration, memory, retry, artifact growth and recovery metrics. Set deployment limits using those observations. Validate a rollback with compatible readers. |

See the [jobs drill](../qualification/unkernel/jobs.md), [fault injection](../qualification/unkernel/jobs-recovery.md), [React verification](../qualification/unkernel/react-verification.md) and [project status](status.md). Local drills exercise failure handling within a single physical host. They give no production availability or tenant-isolation guarantee.
