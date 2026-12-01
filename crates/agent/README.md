# regional-agent

The host opens a private SQLite database for each authenticated (tenant, object) pair. The agent stores its versioned state, workspace files and call ledger in that database. All file names are logical keys in the object's workspace. They never resolve against the machine running the agent. Runs share the object's files and each run has its own transcript.

## Rust ABI

```rust
pub fn apply(tx: &rusqlite::Transaction, cmd: &serde_json::Value) -> Result<serde_json::Value, String>;
pub fn inspect(tx: &rusqlite::Transaction) -> Result<serde_json::Value, String>;
pub fn is_internal(cmd: &serde_json::Value) -> bool;
```

Use rusqlite 0.32. The caller supplies a write transaction (prefer BEGIN IMMEDIATE), commits the runtime receipt with the effect record, and publishes the object before acting on the response. Roll back on Err. Inspect is read-only and returns response schema version 1, including for an empty object. The persisted format has its own version. The current agent reads storage versions 1 and 2 and writes version 2 with the body on the first successful apply, including a declined claim. Both entry points reject unknown stored versions. Older agents that only support storage version 1 reject the upgraded record before rewriting it.

## Commands and receipts

Each JSON line below is a complete command. All listed fields are required. Unexpected fields, unknown operations and type mismatches return Err. The HTTP host should bound request bodies before parsing. Public ingress authenticates and selects the object, then rejects commands for which is_internal returns true. Only start and cancel pass this gate. For operator operations the service must derive actor from authenticated operator credentials or disable the route.

```jsonl
{"op":"start","run_id":"r","prompt":"Read the report"}
{"op":"cancel","run_id":"r"}
{"op":"claim","call_id":"r:1"}
{"op":"model_result","call_id":"r:1","text":"Checking","tools":[{"op":"write_file","path":"docs/a","content":"hello"},{"op":"read_file","path":"docs/a"},{"op":"delete_file","path":"docs/a"},{"op":"exec","command":"job"}]}
{"op":"sandbox_result","call_id":"r:5","text":"finished","exit_code":0}
{"op":"mark_unknown","call_id":"r:1"}
{"op":"resolve","call_id":"r:1","actor":"ops","reason":"provider receipt 123","text":"confirmed","tools":[]}
{"op":"resolve_sandbox","call_id":"r:5","actor":"ops","reason":"provider receipt 456","text":"finished","exit_code":0}
```

Start admits one active run per object and enqueues the first model request. Start and cancel return `{"run_id":"r","status":"active"}` with the actual run status (active, completed or cancelled). Repeating start with an existing ID and identical prompt reports its current status. A changed prompt conflicts. Cancel changes pending calls to cancelled and started calls to unknown. The cancelled run stays terminal even after operator reconciliation.

Call IDs consist of the run ID, a colon and a decimal ordinal starting at 1. They are unique within this object for its lifetime. Include the tenant and object identity when mapping them to provider idempotency keys. Claim the earliest pending call on the active run. The response is one of the following shapes.

```jsonl
{"claimed":false}
{"claimed":true,"kind":"model","run_id":"r","call_id":"r:1","transcript":[{"role":"user","text":"Read the report"}]}
{"claimed":true,"kind":"tool","run_id":"r","call_id":"r:2","result":{"ok":true}}
{"claimed":true,"kind":"sandbox","run_id":"r","call_id":"r:5","command":"job"}
```

A missing call ID returns Err. A second claim, a claim on a cancelled run, or a claim that would skip an unfinished earlier effect returns claimed=false. Only a **fresh, durably published** model or sandbox claim authorizes dispatch. The runtime must distinguish fresh commits from replayed event receipts. A replay can contain the original claimed=true body. Check tenant sandbox capability before claiming or dispatching exec. Submit at most once per claim and supply provider limits, cancellation and credentials in the executor. This crate makes no provider calls.

Model result accepts a started model request. It atomically records the assistant text and ordered tool intents. An empty tools array completes the run. A host file claim executes the edit or read and records its result in the same transaction. Write returns `{"ok":true}`, read returns `{"ok":true,"content":"hello"}`, and delete returns `{"ok":true,"removed":true}` (false if absent). File quota and missing reads return `{"ok":false,"error":"file_limit"}` and `{"ok":false,"error":"missing_file"}`. A sandbox result records `{"ok":true,"text":"finished","exit_code":0}` with ok false for nonzero exit. Finishing the last tool enqueues the next model request.

Successful result and resolution receipts are `{"accepted":true,"status":"completed"}`. Duplicate, premature, late and superseded results for the correct call kind return `{"accepted":false,"status":"completed"}` with the actual call status. Mark unknown changes started to unknown and returns `{"status":"unknown"}` with the actual resulting status. After a lost claim reply or provider outcome, inspect the ledger. Resume pending calls. For a started call whose dispatch owner has stopped, mark unknown and reconcile with the provider using the scoped call identity. Resolve records the operator identity, reason and confirmed outcome. On an active run this has the same continuation as a successful result. On a cancelled run the ledger records the outcome alone and a model resolution requires empty tools. A second resolution cannot replace the first.

## Inspection and limits

```json
{
  "version":1,
  "runs":[{"run_id":"r","status":"active","transcript":[{"role":"user","text":"Read the report"}]}],
  "calls":[{"call_id":"r:1","run_id":"r","kind":"model","status":"pending","tool":null,"result":null,"resolution":null,"cleanup_pending":false}],
  "files":{}
}
```

Arrays are in admission order. Call kind is model, tool or sandbox. Call status is pending, started, completed, unknown or cancelled. Tool contains the typed tool arguments on file and sandbox calls. Result contains the accepted assistant message or tool result. For a model reconciled after cancellation it contains only the confirmed text. Resolution contains actor and reason after adjudication. Assistant transcript entries have role, call_id, text and tools (an array of objects with call_id and tool). Tool transcript entries have role, call_id and result.

Limits per object are 32 lifetime runs and 64 files. Each run admits at most 64 calls, including follow-up model requests. Each model result admits at most 8 tool intents. Prompts, model text, file content, sandbox commands and sandbox output are capped at 4096 UTF-8 bytes each. Operator reasons are capped at 1024 bytes. Exit codes are unsigned integers from 0 to 255. Run IDs, actor IDs and individual path segments accept 1 to 64 ASCII letters, digits, dots, underscores or hyphens. Relative file keys have at most 240 bytes with slash-separated segments. Empty segments and the path components dot and double dot are rejected. Workspace keys are flat strings with logical prefixes.

Run the standalone suite with `cargo test --manifest-path crates/agent/Cargo.toml` from the repository root.

## Durable sandbox dispatch

Each internal operation below takes a call_id. Only a fresh accepted plan authorizes allocation, and only a fresh accepted submit attempt authorizes submission. The worker must also have a fresh outer transaction receipt. An identical retry returns `{"accepted":false,"replayed":true}`. Replacing a recorded identity fails. An out-of-order operation returns `{"accepted":false}`.

| Operation | Additional fields | Effect |
| --- | --- | --- |
| sandbox_plan | execution containing tenant and name | Records immutable ownership and sets cleanup_pending on a started sandbox claim. |
| sandbox_submit_attempt | sandbox_id | Records the provider sandbox before submission on an active claim. |
| sandbox_handle | command_id | Records the command after an attempt. A late handle may be recorded on an unknown call before cleanup. |
| sandbox_cleaned | none | Clears cleanup_pending after the worker confirms absence for a completed, cancelled or unknown call. |

Inspect returns the recorded fields on each call. Provider identity segments allow 1–128 ASCII letters, digits, underscores or hyphens. The host binds tenant to the object's trusted tenant and generates the execution name. Provider credentials stay in deployment configuration.

Cleanup remains due even when allocation was ambiguous and no sandbox ID was recorded. The worker uses the plan to reconcile absence. A live started call holds its cleanup obligation while executing. The scheduler can probe `has_pending_cleanup(tx)` for terminal or unknown calls through the transactionally maintained readiness table. On provider failures the scheduler owns retry backoff. Version 1 objects without lifecycle fields load with no recorded obligations.

The internal `operator_mark_unknown` command takes call_id, actor and reason. The first transition from started to unknown stores immutable evidence in unknown_audit. A later operator resolution stores its own evidence in resolution.
