# Regional object runtime

## Implemented contract

An installation serves one home region. The deployed key is `<kind>/<tenant>/<name>`. HTTP authentication supplies the tenant. Each accepted command executes one bounded SQLite transaction and returns its receipt after the authority publishes the new head. Retrying the same event ID returns its original receipt within the retention window of 4,096 events per object by default. Clients can resume reading history from a revision cursor.

The local authority stores the full published database image in SQLite. The regional backend uploads a SHA-256-addressed image and then conditionally publishes its head, owner epoch and wake hint in the shared bucket. A worker may cache or evict its local copy. The [replicated log](../crates/runtime/README.md) publishes changed SQLite pages through a fenced owner. Automatic geographic routing and direct cross-object sends remain design extensions. The current handler and client contracts are documented in the [runtime guide](../crates/runtime/README.md) and [HTTP API](../crates/server/README.md).

The agent worker claims a persisted effect before contacting a provider. A call with an uncertain outcome can park until reconciliation. The Daytona adapter records an exit code and bounded text. The offline Unkernel guest can also commit workspace edits with the command result. The [durable agent architecture](durable-agent-computer.md) defines automatic recovery for interrupted offline commands and the next milestone for repository-sized workspaces.

## Product and deployment boundary

Each object has a stable address, private durable state, an ordered inbox, durable alarms and a history of committed replies. Independent objects can progress concurrently. An operator can inspect what woke an object, which version ran, which external calls were attempted, and what happened after a restart.

Ship one region per beta installation. A namespace is bound to an immutable home when created. Requests received through another gateway are forwarded or fail explicitly if the home is unavailable. Location never changes because a client reconnects elsewhere. A regional deployment has Rust workers with disposable local SQLite copies and regional storage for durable commit records, recovery data and artifacts. Backups and logs follow the namespace residency policy. Operators must also choose permitted destinations for model and tool inputs.

The initial users are teams installing this in their own infrastructure, or design partners running operator-reviewed object types. Native handlers are trusted deployed application code. Tenants can invoke permitted methods with untrusted inputs. Hosting arbitrary customer-supplied native binaries requires a separate execution boundary before opening that offering.

## Programming model

A Rust object type declares versioned State, Command, Event and Reply types. Its bounded synchronous handler receives current state, one envelope and a turn context. It returns a batch containing updated state, reply, timers, sends and external call intents. Inputs for time and identifiers come from the envelope or stable turn context. Trusted handlers must defer network and filesystem I/O. CPU-heavy work goes to an executor. A waiting object occupies durable rows and can release all process memory.

For example, an approval object accepts Request, writes Pending and schedules Expire. Approve consumes the pending request and invalidates the timer generation. Either command can win a race, and only the first valid transition changes the outcome. An agent session uses the same interface to emit CallModel, handle ModelCompleted and optionally emit ExecuteCommand. A run ID and call ID identify which completion can advance the conversation. Cancellation records a new run state immediately on its turn and suppresses later dispatch where possible. Already dispatched work can finish, incur cost or require reconciliation.

Ingress derives tenant identity from authentication. The object key consists of tenant, namespace, type and caller-chosen name. A send returns a durable receipt after admission, with an optional wait for the committed reply. A receipt lookup and cursor-based event stream let a disconnected caller recover. Consistent reads resolve the authoritative head and serve that committed revision. Inspection of an absent object returns missing without creating a database, activating a writer or renewing a lease. Cross-object sends go through durable envelopes. Acknowledging a send to object A gives no atomicity across A and B.

## One turn on disk

The first distributed implementation will test a deliberately simple protocol. Use one SQLite database per object on its owning worker. Close idle connections and evict local copies after checkpoint verification. A fixed set of discoverable shards in regional storage holds object heads and pending wakes. The beta storage provider must support strongly consistent reads and atomic conditional replacement of a shard record. Bound shard sizes and measure contention and write amplification. The concrete encoding and checkpoint interval are open implementation decisions.

1. An owner acquires a new epoch by conditional update of the authoritative shard record. Every local mutation checks the lease and expected revision inside its SQLite write transaction. A failed renewal deposes the worker. Across hosts, each copy can still pass its own SQL check. The authority therefore validates the epoch, previous head and record version again at publication.
2. Stage an object transaction privately. Admission binds a caller event ID to its payload digest, inbox position and receipt. A handler consumes the next input and atomically stages state, reply, timers and effect intents. Produce an immutable, checksummed recovery delta or snapshot and upload it, plus any newly referenced artifacts, before publishing the new head. Readers and effect dispatchers see only published revisions.
3. Publish the head, epoch, next alarm and pending-work flag together by conditional replacement. This is the acknowledgment boundary for admission and turns. If another object updated the shard, reread and retry the conditional update only if this object's epoch and prior head still match. Resolve an ambiguous publication by looking for the exact receipt or turn ID in committed history. Discard speculative state on a lost race.
4. A scheduler scans shard wake summaries, with optional cached indexes and notifications. It can rediscover due work after losing every cache without opening sleeping databases. Consume an alarm generation and enqueue its unique event in the same published turn. Use per-tenant quotas, bounded batches and quarantine for a repeatedly failing handler.
5. On takeover, restore the latest published checkpoint and verify the delta chain through the head. Retain recovery data until all referenced generations are safe to collect. Test failover during checkpoint creation and during garbage collection. If the authority is unreachable, pause new acknowledgments and dispatch claims.

## Effects and workspaces

Each effect ID derives from object key, committed turn and ordinal. Claim and record dispatch intent before I/O. Write result and enqueue its completion in one transaction. A per-attempt token fences stale executor writes. Keep both the logical ID and attempt history. The worker handling a completion always rechecks the active run and workspace revision before applying it.

| Failure | Required outcome |
| --- | --- |
| Process dies after admission or before wake | Shard scan finds the pending object. |
| Handler dies before publication | Discard the staged revision and reprocess the same envelope. |
| Provider succeeds and the response is lost | Look up the logical call at the provider, or retry only under a verified idempotency contract. Otherwise record unknown and expose a reconciliation action. |
| Completion arrives twice or after cancellation | Keep an audit record. Apply at most one eligible transition. |
| Workspace upload succeeds and manifest commit fails | Restore the previous manifest. Retain the upload through the reconciliation window. |
| Regional authority becomes unreachable | Pause publishing and reconcile uncertain commits against the recovered authority. |
| Region is lost | Mark the namespace unavailable. Restore through a manual drill with old writers and dispatchers fenced. Reconcile external effects since the recovery point before enabling dispatch. |

Model calls can cost money twice and generate different answers. Persist the accepted model response before selecting any tool. Sandbox execution follows the same protocol. Use a scripted provider first and qualify Daytona as the first real adapter. Record its sandbox, session and command IDs. A provider-generated command ID in a lost response leaves uncertainty unless the adapter can find the command by a previously recorded identity. Test this boundary before advertising automatic recovery.

Only the executor receives scoped sandbox credentials. Cap CPU, memory, egress, wall time and output independently of model instructions. An agent can operate for its entire lifetime without this executor. A session may reuse a warm workspace. Publish an immutable output manifest before reporting durable file changes, using a compare-and-swap against the input manifest. Treat a stale result as a conflict and make both manifests inspectable.

## Storage decision and qualification

SQLite leads because warm handlers can use private SQL tables and perform dependent reads locally. Regional publication still costs network I/O. Compare a short non-agent turn with several dependent reads and one acknowledged write against PostgreSQL at equivalent durability. Measure hot-shard contention, storage request charges, idle footprint and cold restore as well as end-to-end latency. A PostgreSQL deployment is the comparison and fallback if the proposed protocol misses the beta goals. Peer replication is a subsequent optimization with its own failure proof.

The [prototype regression checklist](regressions.md) specifies the agent and workspace behavior that must survive a change of language or storage engine.
