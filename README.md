# Regional Objects

Regional Objects runs named, durable Rust objects. Each object owns a SQLite database, accepts idempotent commands, and can wake on an alarm. The included approval object runs entirely on the host. The [agent object](docs/durable-agent-computer.md) owns its files, transcript, approvals and tool history. A worker runs authorized offline commands in disposable Unkernel guests. An interrupted command can retry once without duplicating committed edits. An idle agent needs no running VM.

Read the [illustrated architecture guide](docs/field-guide.html) for the project’s goals, request flows, recovery model, and a map of the codebase.

## Run offline work from an application

The [platform guide](docs/platform.md) explains how the storage authority, workers and verification adapters fit together. Use the [jobs API](docs/jobs.md) or [TypeScript SDK](sdk/typescript/README.md) to run a command in a private fork, cancel it, reconnect by ID and download the exact output. The [end-to-end drill](qualification/unkernel/jobs.md) runs entirely on loopback.

Operators can [prepare reviewed dependency layers](docs/package-broker.md), [limit guest reservations](docs/worker-budget.md), [monitor worker availability](crates/worker/README.md#worker-health) and [rehearse incremental backup and recovery](docs/portable-storage.md).

## Try it locally

Install stable Rust and Python 3. Run the scripted demo from the repository root:

```sh
python3 ops/demo/smoke.py
```

The demo builds the HTTP server and companion worker, submits an approval, runs an agent that writes and reads a file, kills both processes, and checks the original receipts after restart. It uses loopback, temporary storage and generated tenant credentials. The scripted model requires no account.

```sh
cargo test --workspace --all-features --locked
```

See the [worker recovery drill](ops/demo/README.md#offline-guest-recovery) to kill the worker and owner during a command and verify recovery on SQLite or the replicated log.

## Connect an external agent

Use the [external agent guide](integrations/mcp/README.md) to connect an MCP or HTTP client, including Claude Code. Each tenant-authorized shell runs in a disposable offline Unkernel guest. File changes and the tool result publish together. The guide includes a local end-to-end demo with an optional live Claude Code run. Named agents can also read GitHub files and checks, commit changes to a run branch, and open or recover a pull request through the optional [native GitHub tools](crates/worker/README.md#native-github-tools). Those tools require no shell or VM.

## Run a service

For a trusted personal installation, use the [Railway launcher](ops/railway/README.md) or [run the same image on one Linux host](ops/single-host.md).

- **Ingress.** The [HTTP server](crates/server/README.md) authenticates each caller, routes commands to tenant-scoped objects, and exposes inspection, cursor-based history and receipt lookup. A separate operator credential can reconcile uncertain work.
- **Execution.** The [companion worker](crates/worker/README.md) discovers pending agents from published wake hints. The [agent contract](crates/agent/README.md) describes cancellation, host file tools and the durable tool-call ledger. To add an object type, implement the Rust handler trait and register it with the runtime. The [embedding guide](crates/runtime/README.md) includes the transaction contract, limits, and alarm example.
- **Storage.** Use the local SQLite authority for a single-machine deployment. The [regional backend](crates/regional-store/README.md) publishes checksummed object snapshots through conditional writes in S3-compatible storage. A client receives success only after publication. [Local backup and restore](ops/README.md) · [Regional backup and restore](ops/regional-backup/README.md)
- **Verification.** [Native project verification](docs/project-verification.md) pins a workspace revision and runs checks in an isolated fork using the configured offline guest profile.

The [architecture decision](docs/architecture.md) explains ownership and acknowledgment. The [research notes](docs/research.md) compare Cloudflare, celld, Rivet, and Restate. The [SQLite and PostgreSQL benchmark](qualification/storage/README.md) records the tradeoff on one host. The [qualification harness](qualification/README.md), [upgrade drill](ops/upgrade/README.md) and [beta gates](docs/beta.md) describe what is tested, under which workload, and which guarantees require deployment evidence.
