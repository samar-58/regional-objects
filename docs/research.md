# Architecture research

**Cloudflare gives the clearest correctness model.** Its input gates control event delivery around storage operations. Its output gates delay observable network output until writes complete. Acknowledging a reply early would let a client act on state the service could subsequently lose. Our design realizes a narrower version of the same property with a transaction and durable outbox. Ordinary external calls are explicit turn boundaries. [Cloudflare engineering on input and output gates](https://blog.cloudflare.com/durable-objects-easy-fast-correct-choose-three/)

**Cloudflare's local SQL performance depends on the infrastructure behind it.** Its SQLite design puts queries next to compute and uses a storage relay with durability followers. Copying the SQLite file layout alone would leave replication and ownership unsolved. The SQLite design therefore includes a regional publication boundary. PostgreSQL provides the matched-durability comparison. [Cloudflare engineering on SQLite and replication](https://blog.cloudflare.com/sqlite-in-durable-objects/)

**Deno celld is a direct comparison.** It runs Wrangler bundles on self-hosted nodes and assigns ownership with a conditional write to a shared bucket. Its daemon captures SQLite changes in LTX format. A single-node commit waits for bucket persistence, while a fleet can use peer disks on the acknowledgment path. This gives us a concrete local-storage design and two distinct configurations to test. A new Rust implementation needs a reason to exist beyond deploying objects on your own machines. Include celld in a reproducible cold-wake and failure-recovery comparison and record the supported configuration and durability settings. [Deno celld](https://github.com/denoland/celld)

**Rivet spans both actors and agent infrastructure.** It already offers self-hostable actors, persistence and untrusted execution. An actor can be the center of a product without requiring every operation to live in a VM. Test the full developer journey against Rivet, especially identifying and resolving a tool call with an unknown outcome. [Rivet](https://rivet.dev/)

**Restate overlaps on the execution contract.** Its Virtual Objects expose single-writer state per key and durable execution. Include it in agent recovery trials. Ask a design partner to deploy an approval object and a tool-using agent on each system, interrupt both, and recover with only the documented operator interface. [Restate service types](https://docs.restate.dev/foundations/services)

**Unkernel is a likely match for the spoken product name.** The previous project explicitly uses it. Its Linux-to-WebAssembly work answers how a shell can run in a constrained environment. This beta can test the more basic economic premise before choosing a guest technology. The identification is tentative. [Unkernel](https://github.com/pithings/unkernel)

**Provider persistence and command deduplication are separate capabilities.** E2B documents pause/resume including memory and filesystem. Daytona documents sessions and command lookup. Neither fact establishes that resubmitting a command after a lost initial response is safe. Qualify that failure independently. [E2B sandbox persistence](https://docs.e2b.dev/sandbox/persistence) · [Daytona process and code execution](https://www.daytona.io/docs/en/process-code-execution/)

**Postgres has primitives suited to a durable mailbox.** Use SKIP LOCKED to distribute claims on ready objects. Within an object, assign order under the object lock. Skipping a locked earlier message to execute a later one would break ordering. [PostgreSQL locking clause](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE)

## Product hypothesis

A team running many sleeping agents may pay for predictable regional deployment, little idle compute and an answer to “did this tool actually run?” Rust is an implementation choice. Measure the operator time and total cost before treating any of these as a competitive advantage.
