# Regional object runtime

## Product and deployment boundary

Each object has a stable address, private durable state, an ordered inbox, durable alarms and a history of committed replies. Independent objects can progress concurrently. An operator can inspect what woke an object, which version ran, which external calls were attempted, and what happened after a restart.

Ship one region per beta installation. A namespace is bound to an immutable home when created. Requests received through another gateway are forwarded or fail explicitly if the home is unavailable. Location never changes because a client reconnects elsewhere. A regional deployment has two or more stateless Rust processes, a PostgreSQL primary and synchronous standby in distinct failure zones, and regional S3-compatible storage for large artifacts. Backups and logs follow the namespace residency policy. Operators must also choose permitted destinations for model and tool inputs.

The initial users are teams installing this in their own infrastructure, or design partners running operator-reviewed object types. Native handlers are trusted deployed application code. Tenants can invoke permitted methods with untrusted inputs. Hosting arbitrary customer-supplied native binaries requires a separate execution boundary before opening that offering.

## Programming model

A Rust object type declares versioned State, Command, Event and Reply types. Its bounded synchronous handler receives current state, one envelope and a turn context. It returns a batch containing updated state, reply, timers, sends and external call intents. Inputs for time and identifiers come from the envelope or stable turn context. Trusted handlers must defer network and filesystem I/O. CPU-heavy work goes to an executor. A waiting object occupies durable rows and can release all process memory.

For example, an approval object accepts Request, writes Pending and schedules Expire. Approve consumes the pending request and invalidates the timer generation. Either command can win a race, and only the first valid transition changes the outcome. An agent session uses the same interface to emit CallModel, handle ModelCompleted and optionally emit ExecuteCommand. A run ID and call ID identify which completion can advance the conversation. Cancellation records a new run state immediately on its turn and suppresses later dispatch where possible. Already dispatched work can finish, incur cost or require reconciliation.

Ingress derives tenant identity from authentication. The object key consists of tenant, namespace, type and caller-chosen name. A send returns a durable receipt after admission, with an optional wait for the committed reply. A receipt lookup and cursor-based event stream let a disconnected caller recover. State reads use the regional primary and return the committed revision. Cross-object sends go through durable envelopes. Acknowledging a send to object A gives no atomicity across A and B.

## One turn on disk

1. In one admission transaction, lock the object's sequencing row, validate the caller's message ID against a stored payload digest, assign the next inbox position and persist the receipt. Concurrent retries return the original receipt. ID reuse with a different payload is a conflict. Enforce the advertised deduplication window and expose receipt expiration.
2. A regional scheduler picks a ready object. In a short transaction, lock its row and take its first unconsumed envelope. Run the bounded handler and write the new revision, state, consumed position, reply, alarm changes and outbox records together. Commit before returning a reply or dispatching an effect. On ambiguous commit, query the specific receipt and revision on the primary. A newer revision alone cannot identify the winning turn.
3. Start with a row lock per turn. It serializes commits without a distributed actor directory or an expiring ownership lease. A cached activation is an optimization keyed by revision and code version. If later running computation outside the lock, require expected revision and an ownership epoch checked atomically at commit. A standby promotion still requires infrastructure fencing of the previous primary.
4. A wake notification accelerates discovery. Indexed polling recovers missed notifications and finds due alarms. Claim work across objects with fair tenant limits and bounded batches. Fire a timer by consuming its generation and enqueuing its unique envelope atomically. Redelivery and stale alarm generations become harmless. Quarantine a repeatedly failing handler with its receipt and an operator-visible reason.
5. Keep address, state revision and code version in objects, ordered inputs and receipts in inbox, due generations in timers, and stable effect IDs and attempt records in effects. Index pending work separately from history. Cap state and payload sizes. Upload large immutable outputs first, then reference their tenant-scoped manifest in the turn transaction. Garbage collect unreferenced blobs after a grace period.

## Effects and workspaces

Each effect ID derives from object key, committed turn and ordinal. Claim and record dispatch intent before I/O. Write result and enqueue its completion in one transaction. A per-attempt token fences stale executor writes. Keep both the logical ID and attempt history. The worker handling a completion always rechecks the active run and workspace revision before applying it.

| Failure | Required outcome |
| --- | --- |
| Process dies after admission or before wake | Poller finds the pending receipt. |
| Handler dies before commit | Transaction rolls back. Reprocess the same envelope. |
| Provider succeeds and the response is lost | Look up the logical call at the provider, or retry only under a verified idempotency contract. Otherwise record unknown and expose a reconciliation action. |
| Completion arrives twice or after cancellation | Keep an audit record. Apply at most one eligible transition. |
| Workspace upload succeeds and manifest commit fails | Restore the previous manifest. Retain the upload through the reconciliation window. |
| Primary becomes unreachable | Stop acknowledgments until a fenced primary meeting the durability policy accepts writes. |
| Region is lost | Mark the namespace unavailable. Restore through a manual drill with old writers and dispatchers fenced. Reconcile external effects since the recovery point before enabling dispatch. |

Model calls can cost money twice and generate different answers. Persist the accepted model response before selecting any tool. Sandbox execution follows the same protocol. Use a scripted provider first and qualify Daytona as the first real adapter. Record its sandbox, session and command IDs. A provider-generated command ID in a lost response leaves uncertainty unless the adapter can find the command by a previously recorded identity. Test this boundary before advertising automatic recovery.

Only the executor receives scoped sandbox credentials. Cap CPU, memory, egress, wall time and output independently of model instructions. An agent can operate for its entire lifetime without this executor. A session may reuse a warm workspace. Publish an immutable output manifest before reporting durable file changes, using a compare-and-swap against the input manifest. Treat a stale result as a conflict and make both manifests inspectable.

## Why PostgreSQL first

The engine we build is object admission, turn execution, scheduling, hibernation, effect recovery and the Rust SDK. PostgreSQL supplies the transaction and recovery boundary. This costs a regional database round trip and a write bottleneck at the primary. A single hot object also has a serialization ceiling independent of fleet size. Partition an application's key space when that is the limiting factor.

Local SQLite per object could reduce storage latency and enable object-local SQL. A durable implementation also needs routing, fenced handoff, replicated writes, recovery of partially shipped logs, restore and rebalancing. Reconsider after profiling shows storage coordination dominates the target workload. First benchmark a hash-sharded regional PostgreSQL deployment for independent objects. A candidate local engine must pass the same crash suite and beat it at equivalent durability, including standby cost. Preserve the turn contract and avoid promising Cloudflare API compatibility or object-local SQL in beta.

### Alternative raised in review

Gemini proposed making conditional bucket writes the ownership authority and replicating object-local SQLite changes to peers. This would remove the PostgreSQL service from a self-hosted installation. It also puts safe ownership transfer and recovery of acknowledged peer writes on the runtime's critical path. Keep PostgreSQL for beta. Reopen this decision if partner installation constraints rule it out or if matched-durability benchmarks show unacceptable wake latency or cost. Qualify the alternative by pausing the prior owner, transferring ownership, resuming the old process, and verifying both rejection of stale writes and recovery of every acknowledged receipt.
