# regional-agent

The host opens a private SQLite database for each authenticated (tenant, object) pair. The agent stores its versioned state, workspace files and call ledger in that database. All file names are logical keys in the object's workspace. They never resolve against the machine running the agent. Runs share the object's files and each run has its own transcript.

## Rust ABI

```rust
pub fn apply(tx: &rusqlite::Transaction, cmd: &serde_json::Value) -> Result<serde_json::Value, String>;
pub fn inspect(tx: &rusqlite::Transaction) -> Result<serde_json::Value, String>;
pub fn is_internal(cmd: &serde_json::Value) -> bool;
```

Use rusqlite 0.43. The caller supplies a write transaction (prefer BEGIN IMMEDIATE), commits the runtime receipt with the effect record, and publishes the object before acting on the response. Roll back on Err. Inspect is read-only and returns response schema version 1, including for an empty object. The persisted format has its own version. The current agent reads storage versions 1 through 11. Workspace history raises the minimum to 10. The first accepted [job](../../docs/jobs.md) raises its scratch object to 11 and atomically records the fork, execution grant and queue alarm. The first successful offline claim raises the minimum to 8. A successful [workspace import](../worker/README.md#durable-workspaces) raises it to 9 and replaces inline files with a generation and root digest. Only internal workers can issue `import_tree` and `tree_result`. The latter atomically publishes the next generation and tool result against the exact base root and, for exec, the current offline attempt. It writes the body on every successful apply, including a declined claim. Admitting a `list_files` or `edit_file` intent raises the storage version to at least 7. The fence persists across later GitHub calls and archiving. For objects without either intent or an offline claim, the agent uses version 6 once it admits a GitHub intent, version 5 when it first archives a run, version 4 while it retains an external run, and version 3 while it retains an approval call. Other objects use version 2. Both entry points reject unknown stored versions, so older agents reject an upgraded record before rewriting it.

## Commands and receipts

Each JSON line below is a complete command. All listed fields are required. Unexpected fields, unknown operations and type mismatches return Err. The HTTP host should bound request bodies before parsing. Public ingress authenticates and selects the object, then rejects commands for which is_internal returns true. Start, cancel, decide_approval and run_tools pass this gate. The HTTP server additionally requires the external_tools credential capability for run_tools. For operator operations the service must derive actor from authenticated operator credentials or disable the route.

```jsonl
{"op":"start","run_id":"r","prompt":"Read the report"}
{"op":"cancel","run_id":"r"}
{"op":"decide_approval","call_id":"r:2","approved":true}
{"op":"claim","call_id":"r:1"}
{"op":"model_result","call_id":"r:1","text":"Checking","tools":[{"op":"write_file","path":"docs/a","content":"hello"},{"op":"read_file","path":"docs/a"},{"op":"delete_file","path":"docs/a"},{"op":"exec","command":"job"}]}
{"op":"sandbox_result","call_id":"r:5","text":"finished","exit_code":0}
{"op":"mark_unknown","call_id":"r:1"}
{"op":"resolve","call_id":"r:1","actor":"ops","reason":"provider receipt 123","text":"confirmed","tools":[]}
{"op":"resolve_sandbox","call_id":"r:5","actor":"ops","reason":"provider receipt 456","text":"finished","exit_code":0}
```

Start admits one active run per object and enqueues the first model request. Start and cancel return `{"run_id":"r","status":"active"}` with the actual run status (active, completed or cancelled). Repeating start with an existing ID and identical prompt reports its current status. A changed prompt conflicts. Cancel changes pending and started offline calls to cancelled. Started calls with possible external effects become unknown. The cancelled run stays terminal even after operator reconciliation.

Workers report an authorization or budget denial with the internal command `{"op":"cancel_pending","call_id":"r:1","previous_attempt":0}`. Use the observed offline attempt number or zero before the first claim. The owner cancels the run and returns `{"accepted":true}` only if the named call is still pending on the active run, all earlier calls completed and the attempt matches. A missing or archived call, a claim, a result or a newer attempt makes the denial inert with `{"accepted":false}`. Whole-run `cancel` remains available to the client.

## Externally driven runs

`run_tools` takes a run_id and one to eight ordered tool intents. The batch owns its calls and finishes after its final tool or approval decision. An identical repeated batch with the same run ID returns its current status. A changed batch conflicts. External runs use the same grants, per-object concurrency, ledger, cancellation and input validation as built-in runs. An internal `workspace_result` conditionally applies a shell patch and its result in one transaction. See the [external agent contract](../../integrations/mcp/README.md).

## Offline claims

The worker uses `offline_claim` for a guest with private writes and no external effects. Supply `call_id`, `previous_attempt` (initially 0), `image_digest` (SHA-256 hex) and trusted Unix seconds in `now`. The receipt and the call carry `offline` with `attempt`, `image_digest`, `base_digest` and `expires_at`. The runtime must provide its [alarm table](../runtime/src/alarms.rs) and restrict `offline_expire` to scheduler delivery. A failed or replayed claim never authorizes execution.

Submit `workspace_result` with `call_id`, `attempt`, `base_digest`, `text`, `exit_code` and `changes` mapping each changed path to text or null for deletion. The old form without an attempt works only for legacy claims. The first expiry requeues the same command. The retry requires the original image, workspace and authorization. A different image returns `{"claimed":false}` and leaves the original retry pending. An accepted `cancel_pending` on the retry, a changed base on a matching claim or a second expiry records exit 125, cancels the run and suppresses later tools. The local runtime still accepts a legacy null image as explicit retry revocation. Worker HTTP rejects new null-image requests. See [recovery and upgrades](../../docs/durable-agent-computer.md#implemented-recovery-protocol).

## Human approval

A model or resolution batch may end with `{"op":"request_approval","prompt":"Deploy v2?"}`. Earlier intents in the batch run first. An approval intent followed by any other intent, or a blank prompt, rejects the whole batch. The ledger records an `approval` call with status `awaiting`. It is never claimable, so the run produces no wake hint and dispatches no model or sandbox while parked.

Decide_approval applies once all earlier calls of the run have completed. The first decision returns `{"accepted":true,"status":"completed","approved":true}` and records `{"approved":true}` as the call result and as a tool transcript entry. Approval enqueues the next model request. Decline completes the run with no further calls. Repeating the same decision returns accepted false. The opposite decision, a decision before the call is parked, an unknown call or a non-approval call returns Err. Cancel changes an awaiting call to cancelled, and a later decision returns `{"accepted":false,"status":"cancelled"}`.

Call IDs consist of the run ID, a colon and a decimal ordinal starting at 1. They are unique within this object for its lifetime. Include the tenant and object identity when mapping them to provider idempotency keys. Claim the earliest pending call on the active run. The response is one of the following shapes.

```jsonl
{"claimed":false}
{"claimed":true,"kind":"model","run_id":"r","call_id":"r:1","transcript":[{"role":"user","text":"Read the report"}]}
{"claimed":true,"kind":"tool","run_id":"r","call_id":"r:2","result":{"ok":true}}
{"claimed":true,"kind":"sandbox","run_id":"r","call_id":"r:5","command":"job"}
```

A missing call ID returns Err. A second claim, a claim on a cancelled run, or a claim that would skip an unfinished earlier effect returns claimed=false. Only a **fresh, durably published** model, sandbox or GitHub claim authorizes dispatch. The runtime must distinguish fresh commits from replayed event receipts. A replay can contain the original claimed=true body. Check tenant sandbox capability before claiming or dispatching exec. Submit at most once per claim and supply provider limits, cancellation and credentials in the executor. This crate makes no provider calls.

Model result accepts a started model request. It atomically records the assistant text and ordered tool intents. An empty tools array completes the run. A host file claim executes the edit or read and records its result in the same transaction. Write returns `{"ok":true}`, read returns `{"ok":true,"content":"hello"}`, and delete returns `{"ok":true,"removed":true}` (false if absent). File quota and missing reads return `{"ok":false,"error":"file_limit"}` and `{"ok":false,"error":"missing_file"}`. A sandbox result records `{"ok":true,"text":"finished","exit_code":0}` with ok false for nonzero exit. Finishing the last tool enqueues the next model request.

Model and external batches can also list and edit the logical workspace directly. Both intents complete on claim with `kind:"tool"` and require no VM.

```jsonl
{"op":"list_files"}
{"op":"edit_file","path":"docs/a","old_text":"hello","new_text":"hello world"}
```

`list_files` takes no arguments and returns `{"ok":true,"paths":["docs/a","notes"]}`. The array contains every full workspace key in lexicographic order, up to the existing 64-file limit. An empty workspace returns an empty array.

`edit_file` requires a valid workspace path and two strings of at most 4,096 UTF-8 bytes each. Empty `old_text` rejects the batch. Empty `new_text` removes the matched text and retains the file. The claim replaces exactly one case-sensitive literal occurrence and returns `{"ok":true}`. A failed edit completes the call with `{"ok":false,"error":"<code>"}` and preserves the workspace.

| Error code | Condition |
| --- | --- |
| `missing_file` | The workspace has no file at the given path. |
| `match_not_found` | The file contains zero occurrences of `old_text`. |
| `ambiguous_match` | The file contains multiple occurrences, including overlaps. |
| `file_too_large` | The replacement would grow the file past 4,096 UTF-8 bytes. |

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

Arrays are in admission order. Call kind is model, tool, sandbox, approval or github. Call status is pending, awaiting, started, completed, unknown or cancelled. Tool contains the typed tool arguments on file, sandbox, approval and GitHub calls. Result contains the accepted assistant message or tool result. For a model reconciled after cancellation it contains only the confirmed text. Resolution contains actor and reason after adjudication. Assistant transcript entries have role, call_id, text and tools (an array of objects with call_id and tool). Tool transcript entries have role, call_id and result.

The object retains detailed history for up to 32 runs and stores up to 64 workspace files. When a new run needs space, the same transaction archives the oldest eligible terminal run. Active approvals, unsettled calls, cleanup obligations, and calls with an unknown-outcome or resolution audit keep their detailed records. Legacy cleanup confirmations have a separate audit table and survive archival. If all 32 runs require retention, a new run is rejected. The workspace persists independently of runs.

Each archived run keeps its ID, terminal status and SHA-256 digest of its original input in an indexed SQLite table. Previously used sandbox execution identities remain reserved. Archiving discards the transcript and detailed results for eligible runs. Whole-object inspection shows the detailed runs and, once archiving starts, an `archived_runs` count. A single-run lookup returns the archived status with `archived:true` and an empty calls array. Archive capacity is 4,096 summaries per object. A full archive rejects new work that would evict another run. The runtime's independent object-size and receipt limits still apply.

A retained event ID replays its original receipt. A new event ID for the same archived run and identical initial input returns its terminal status without creating work. Different input with that run ID conflicts. Cancel of an archived run returns its terminal status. Detailed call operations on an archived call ID generally return an unknown-call error. A late `cancel_pending` returns `{"accepted":false}`. Archiving requires format v5 or higher.

Each run admits at most 64 calls, including follow-up model requests. Each model result admits at most 8 tool intents. Prompts, approval prompts, model text, file content, sandbox commands and sandbox output are capped at 4096 UTF-8 bytes each. Operator reasons are capped at 1024 bytes. Exit codes are unsigned integers from 0 to 255. Run IDs, actor IDs and individual path segments accept 1 to 64 ASCII letters, digits, dots, underscores or hyphens. Relative file keys have at most 240 bytes with slash-separated segments. Empty segments and the path components dot and double dot are rejected. Workspace keys are flat strings with logical prefixes.

Run the standalone suite with `cargo test --manifest-path crates/agent/Cargo.toml` from the repository root.

## Handler and legacy dispatch records

The [agent adapter](src/handler.rs) implements the trusted handler interface. It marks an agent ready when the first unfinished call in an active run is pending. An uncertain call parks only its own run. Existing cleanup records remain available for inspection. The native adapter excludes them from the wake hint when it next publishes a turn. A previously published cleanup hint remains visible until that publication.

Older workspaces may contain the dispatch records below. The corresponding internal commands all take a `call_id`. Identical retries return `{"accepted":false,"replayed":true}`. Replacing a recorded identity fails.

| Operation | Additional fields | Effect |
| --- | --- | --- |
| sandbox_plan | execution containing tenant and name | Records immutable ownership and sets cleanup_pending on a started sandbox claim. |
| sandbox_submit_attempt | sandbox_id | Records the provider sandbox before submission on an active claim. |
| sandbox_handle | command_id | Records the command after an attempt. A late handle may be recorded on an unknown call before cleanup. |
| sandbox_cleaned | none | Historical trusted-embedder operation. Worker HTTP rejects new cleanup writes. |
| operator_confirm_cleanup | actor, reason | Clears cleanup_pending for a completed, cancelled or unknown legacy execution after the operator verifies removal. The call outcome is independent. |

The [operator API](../server/README.md#audited-reconciliation-mutations) supplies the authenticated actor. Inspect returns these fields and any confirmation as `cleanup_audit` on the call. Archived run lookup returns `cleanup_audits` keyed by call ID when applicable. `has_pending_cleanup(tx)` reads the transactional index of unresolved records on terminal or unknown calls. Version 1 objects load with no recorded obligations.

The internal `operator_mark_unknown` command takes call_id, actor and reason. The first transition from started to unknown stores immutable evidence in unknown_audit. A later operator resolution stores its own evidence in resolution.

## Durable GitHub dispatch

Both model tool batches and public `run_tools` batches accept these flat intents.

```jsonl
{"op":"github_read_file","path":"docs/a"}
{"op":"github_checks","sha":"0123456789abcdef0123456789abcdef01234567"}
{"op":"github_create_branch"}
{"op":"github_write_file","path":"docs/a","content":"replacement","message":"Update docs"}
{"op":"github_open_pr","title":"Update docs","body":""}
```

All fields shown are required. Extra fields are rejected. Paths follow the relative file key rules above. Checks require exactly 40 ASCII hexadecimal digits. Content and PR bodies allow empty strings and are capped at 4,096 UTF-8 bytes. Commit messages and PR titles must be nonblank, contain no NUL, and fit within 1,024 and 256 UTF-8 bytes respectively. The host supplies repository identity, authorization, and execution scope.

The call ledger records `kind:"github"`. Only a fresh, durably published claim receipt authorizes dispatch. A repeated claim returns `{"claimed":false}`. A replay of the outer transaction receipt can carry the original claim body and supplies no new dispatch authority.

```jsonl
{"claimed":true,"kind":"github","run_id":"r","call_id":"r:1","tool":{"op":"github_create_branch"}}
{"op":"github_result","call_id":"r:1","result":{"ok":true}}
{"op":"resolve_github","call_id":"r:1","actor":"ops","reason":"verified remotely","result":{"ok":true}}
```

Before the standard worker contacts GitHub, it commits an internal `github_bind` with the call ID and the configured repository and base. The ledger accepts one binding per started call and enforces the same target throughout the run. The two result commands are internal. Both accept any JSON value up to 16,384 bytes when serialized compactly, with at most 32 values along any path from the root. A normal result requires a started GitHub call on an active run. Resolution requires an unknown GitHub call and records actor and reason under the operator audit rules. A result for the wrong call kind returns an error. A result or resolution for an ineligible state returns `{"accepted":false,"status":"<current call status>"}`. An accepted result or resolution returns `{"accepted":true,"status":"completed"}`.

On an active run, either completion records a tool transcript entry and unblocks the next tool. The final tool completes an external run or enqueues the next model call for a model-driven run. An unknown call blocks later calls in the run until resolution or cancellation. Cancellation changes pending GitHub calls to cancelled and started calls to unknown. Reconciling an unknown call on a cancelled run records the outcome and audit on the call while the run stays cancelled. GitHub calls create no sandbox cleanup obligations and use the existing transcript, history, and audit retention rules. Each run can admit up to 16 GitHub calls within its overall 64-call limit. The storage format stays at v6 or higher after the first admitted GitHub intent, including after its run is archived.
