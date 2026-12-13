# Embedding agent-driver

Construct one driver on a synchronous worker thread for an object. Implement
`Runtime::inspect(&mut self) -> Result<Value, String>` to read the latest
committed agent inspection. Implement `Runtime::send(&mut self, event_id:
&str, command: Value) -> Result<Receipt, String>` to send a single command
and return the committed reply body as `Receipt::Fresh(body)` only when the
runtime confirms a new publication. Return `Replayed` for an old receipt and
an error for an ambiguous publication. Disable transport retries on sends.
`Local(inspect, send)` adapts closures with the same argument and return types.

Use `Driver::new(runtime, model, max_requests, timeout)` and call `step()`
once per dispatch opportunity. `with_sandbox_budget(limit)` (default 4) caps
sandbox executions the same way. Both budgets count ordered, completed,
persisted calls of that kind per run across driver restarts. Exhaustion
returns `Step::Blocked { call_id, reason }` before any claim and leaves the
pending call inspectable. The [worker](../worker/README.md#shared-queue-routing)
enforces budgets for granted capabilities and treats missing grants as
revocations only in an explicitly assigned pool. It reports a denial with
`cancel_pending` for the observed call and previous attempt. Use deployment-level concurrency limits, quotas, and
provider spending caps across objects and runs. Scripted models consume a
bounded response queue in memory. A recreated scripted model needs the
appropriate remaining script from its caller.

With feature `http-model`, construct `http::ChatModel::new(endpoint, token,
model, max_tokens)` using a full HTTPS chat-completions endpoint. It submits
one JSON-mode request with capped input and output, disables retries and
redirects, and checks cancellation while waiting. Cancelling a submitted
request can still incur charges. Custom `Model` implementations must poll
the stop callback and bound their own input/output and spending.

Use `driver.with_sandbox(adapter)` for an isolated execution service.
Implement `Sandbox::execute(&mut self, call_id, command, stop)` and bind
the tenant and object identity into the adapter. The adapter enforces its
own isolation and execution deadline and polls stop. Return at most 4096
UTF-8 bytes and an i32 exit code. File tools execute inside the committed
claim transaction.

Use `driver.with_workspace_shell(shell)` for disposable offline execution. Implement
`WorkspaceShell::image_digest` with the deployed SHA-256 fingerprint. Verify the
input files against the supplied base digest before dispatch. Return a bounded
`ShellResult` for a completed command and an error for an interrupted worker.
The driver polls the persisted attempt and leaves uncertain offline publication
to the alarm. An interrupted attempt can run again once. A stale worker cannot
publish its patch or redirect a pending retry to a remote executor.
A different shell fingerprint returns `Idle` before the budget check or any
claim. A missing offline shell returns `Blocked`. Leave the retry pending
unless the worker is authorized to deny that exact attempt.

For effects that can reach an external provider, ownership starts only with a fresh `claimed: true` receipt for the selected
call. A replayed claim returns `Idle`; a lost, malformed or mismatched claim
returns an error. In both cases another worker may hold the claim, so the
driver neither dispatches nor marks it unknown. Once this driver owns the
claim, it re-inspects before and after dispatch. If that inspection fails,
the deadline passes, the provider or sandbox fails, or result publication
errors, replays or is rejected, it sends one `operator_mark_unknown` with
actor `driver` and the reason. The runtime only transitions a still-started
call, so the driver returns the actual outcome: `Unknown`, `Stopped` for a
cancelled run, or `Idle` when the result had already committed. It never
re-dispatches an unknown call.

A crash or ambiguous publication can leave a started call. Inspect it and use
`mark_unknown(call_id)` after confirming the worker is gone. Use
`resolve(call_id, actor, reason, Reply)` or
`resolve_sandbox(call_id, actor, reason, text, exit_code)` to record a
reconciled result. Expose only `start(run_id, prompt)` and `cancel(run_id)`
to public callers. The runtime must enforce the call-state guard when
applying results to handle cancellation racing with publication.

ChatModel advertises `list_files`, `read_file`, `write_file`, `edit_file` and
`delete_file` by default. `{"op":"list_files"}` returns `ok` and a sorted
`paths` array of full workspace-relative paths. `edit_file(path,old_text,new_text)`
replaces a nonempty literal that occurs exactly once in the file. An empty
`new_text` deletes that match. Each text and the edited file can contain up
to 4096 UTF-8 bytes. Set
`ChatModel::with_sandbox_tools(true)` and attach `Driver::with_sandbox`
only for tenants with that capability. If a model requests exec while the
driver has no sandbox, the driver finishes that run with an explanatory
message and an empty tool batch. A previously committed sandbox call whose
capability is now disabled returns `Step::Blocked { call_id, reason }`.
Pause that work until the policy changes or an operator cancels the run.

## GitHub adapter ABI

For a worker granted this capability, attach `Driver::with_github(adapter)`.
Implement `GithubTool::execute(&mut self, run_id: &str, call_id: &str,
tool: &Value) -> Result<Value, String>` on the adapter. Bind repository and
credential scope into the adapter. The tool object uses an `op` field and
named arguments:

| Operation | Arguments |
| --- | --- |
| `github_read_file` | `path` |
| `github_checks` | `sha` |
| `github_create_branch` | None |
| `github_write_file` | `path`, `content`, `message` |
| `github_open_pr` | `title`, `body` |

Enable `ChatModel::with_github_tools(true)` when granting GitHub access to
the model. `with_sandbox_tools(true)` controls `exec` independently. A
model request for GitHub without an attached adapter produces an explanatory
reply with an empty tool batch. A queued GitHub call without an adapter
returns `Step::Blocked`. Each run can dispatch up to 16 GitHub calls,
counted from the persisted call ledger across worker restarts.

Dispatch requires a newly published `{"claimed":true,"kind":"github",
"run_id":"…","call_id":"…","tool":{…}}` receipt matching the selected call
and an inspection confirming it is still started in an active run. A valid
adapter result is JSON with at most 16 KiB of serialized data and 32 levels
of nesting. The driver submits it via the internal
`{"op":"github_result","call_id":"…","result":…}` command and returns
`Step::Github` on confirmed acceptance. The runtime must apply the command
only to a started GitHub call in an active run.

The adapter executes synchronously and must put its own time limit on
blocking I/O. The driver checks cancellation and its deadline before and
after execution. Cancellation during a request can leave an external effect
to reconcile. Adapter errors, invalid results and ambiguous publications
use the same unknown-call handling as other external effects. Use the run
and call IDs to correlate reconciliation records. Disable retries that could
repeat an ambiguous external effect.
