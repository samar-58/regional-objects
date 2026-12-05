# Regional agent worker

Start this companion on the same local authority database as regional-server. The server publishes agent work. The worker reads the authority’s published ready-agent index and runs one driver step per admitted object. When that step completes a host file tool, it can immediately execute up to three more host file tools for the same active run. The worker checks shutdown and a 50 ms elapsed-time budget before each continuation. Each call still claims and commits separately. An in-progress commit can finish after the time budget. Provider dispatch, shell commands, and other runs require their own admission. Each batch rotates tenants and each tenant’s objects. The default limit is four concurrent tenants and one object per tenant. Set `REGIONAL_WORKERS` to an integer from 1 to 64. Limits apply per process.

```sh
REGIONAL_DB=/absolute/path/regional.sqlite REGIONAL_MODEL=scripted \
  REGIONAL_PAUSE_FILE=/absolute/path/worker.paused \
  cargo run --manifest-path crates/worker/Cargo.toml
```

Start a run through the server. In scripted mode, ordinary prompts receive a text response. The exact prompt `demo:file` writes and reads the logical file `demo.txt`. The exact prompt `demo:sandbox` requests a fixed remote command. The exact prompt `demo:approval` parks the run on a human approval. Send `{"op":"decide_approval","call_id":"<run>:2","approved":true}` through the server to continue it with a text reply, or false to end it. A tenant without a sandbox capability receives a terminal model reply explaining the disabled capability. The worker cancels a previously queued exec run before claim when its capability has been revoked. The scripted model derives each reply from the durable transcript so a process restart can continue between calls.

To select an HTTPS OpenAI-compatible endpoint, build with `--features http-model` and select `REGIONAL_MODEL=http`. Model capability is per tenant. A worker never dispatches a model call for a tenant it is not configured for. Two configurations are supported, and they are mutually exclusive. Startup fails if `REGIONAL_MODEL_CONFIG` is combined with any legacy variable, and scripted mode refuses `REGIONAL_MODEL_CONFIG`.

- Legacy single provider: set `REGIONAL_MODEL_ENDPOINT`, `REGIONAL_MODEL_TOKEN`, `REGIONAL_MODEL_NAME` and the required `REGIONAL_MODEL_TENANT`. Only that one tenant may use the provider. The limits are 16 model requests per run and 1,024 output tokens per request.
- Per-tenant capability file: set `REGIONAL_MODEL_CONFIG` to a deployment-owned JSON file that maps each tenant to its provider. The file names an environment variable for the token and never contains the token itself.

```json
{"acme":{"endpoint":"https://models.example/v1/chat/completions","token_env":"ACME_MODEL_TOKEN","model":"acme-model","max_requests":16,"max_tokens":1024}}
```

The worker validates every entry at startup:

- Tenant names follow the server's credential grammar: 1–64 ASCII alphanumerics, `-` or `_`.
- Endpoints must be plain HTTPS, with no userinfo, query or fragment.
- `max_requests` is the model request budget per run, from 1 to 64.
- `max_tokens` is the output token cap per request, from 1 to 4,096.
- An optional `max_sandbox_calls` (0–16) overrides the driver's default sandbox budget of four executions per run. Without it, the default of four applies, as it does in scripted and legacy mode.
- Unknown fields are rejected.
- A missing token variable fails startup.

Errors name the tenant and the variable but never the token value. Configuration parse errors report only a line number.

Before claiming any model work, the worker selects the provider by the object's tenant. A tenant missing from the configuration gets a zero model budget. Its next model call is reported blocked without a claim, and the worker explicitly cancels the run. The pending call ends `cancelled` rather than unknown. No provider request is made, the object leaves the ready index (no open wake, so no spinning), and other tenants are unaffected. Sandbox cleanup for that tenant's terminal calls still runs first, regardless of model capability. The driver also applies 90 seconds per external call. Model and sandbox timeouts can leave ambiguous outcomes.

Create the configured pause file to stop admitting turns. Delete it to resume. SIGINT and SIGTERM stop new admissions and drain admitted turns. On each 500 ms discovery tick, a free slot can accept another tenant while slower turns are still running. Individual synchronous provider requests can extend shutdown beyond a call deadline.

To use the regional object store, build the worker with the `s3` feature, set `REGIONAL_BACKEND=s3`, and supply the same `REGIONAL_S3_BUCKET`, `REGIONAL_S3_PREFIX` and provider credentials as the server. `REGIONAL_CACHE_DIR` selects the disposable local object cache. The SQLite default is `authority.sqlite`.

Build the worker with `--features log` for SQLite epochs or `--features log,s3` for S3 epochs. Select `REGIONAL_BACKEND=log` to commit turns to the replicated log. Set the following on every server and worker using it.

- `REGIONAL_REPLICAS` lists one or more comma-separated HTTP(S) base URLs, one per distinct durable replica. Use the same fixed membership on all processes. An odd count is recommended. Three replicas can continue writing with one offline.
- `REGIONAL_REPLICA_TOKEN` must match `REPLICA_TOKEN` on every replica.
- `REGIONAL_EPOCHS` defaults to `sqlite`. All owners must share the same persistent `REGIONAL_DB` (default `authority.sqlite`) for ownership epochs. With `REGIONAL_EPOCHS=s3`, use the `s3` feature and the same S3 bucket, prefix and provider settings on all owners. Keep the epoch authority for the lifetime of the replica data.
- `REGIONAL_CACHE_DIR` selects disposable local storage and defaults to `regional-cache`.

Log mode reads object history and receipts from the configured replicas. Switching a populated v1 deployment requires migrating its existing objects separately.

## Offline guest and external agents

Set `REGIONAL_GUEST_CONFIG` to a JSON file containing an absolute Node executable path (`node`), the deployed `guest-shell` directory (`package_dir`) and the authorized `tenants` array. This selects the offline workspace executor for those tenants. Overlapping Daytona and Unkernel grants fail at startup. `REGIONAL_MODEL=external` lets external clients drive the tools with their own model. The [external agent guide](../../integrations/mcp/README.md) includes the deployment commands and MCP configuration.

## Daytona

Set `REGIONAL_DAYTONA_CONFIG` to a deployment-owned JSON file. Each entry binds the authenticated object tenant to a trusted snapshot, target, two HTTPS URL prefixes and an environment variable holding the deployment token.

```json
{"acme":{"api":"https://daytona.example/api","toolbox":"https://toolbox.example/toolbox","snapshot":"qualified-base","target":"us","token_env":"ACME_DAYTONA_TOKEN"}}
```

Provider effects require a fresh durable claim. Before allocation the worker records the generated tenant and execution name. Before command submission it records the verified sandbox ID and submit attempt. After a lost submission reply, the worker looks up the single command in the execution’s dedicated session. It saves a recovered command ID, checks any saved ID for agreement, and records bounded logs and the exit code via an audited resolution before deleting the sandbox. Resolution preserves run cancellation. When the run was cancelled and the sandbox still exists, cleanup skips the command lookup and deletes it immediately, then records cleanup once absence is confirmed. A running or inconclusive lookup leaves the call unknown and eligible for another lookup, with up to six minutes from the first such observation before explicit reclamation. Provider TTL may expire sooner. A lookup or ledger write failure leaves cleanup pending. An unknown command is never resubmitted. Cleanup of terminal calls uses the saved identity. Failed cleanup backs off for 30 seconds per worker. After an ambiguous allocation, the first terminal-call lookup returning HTTP 404 starts a monotonic six-minute observation window (five-minute deployment TTL plus one minute for allocation visibility). A restart repeats the window. Clearing the marker requires fresh absence checks after the window, or verified deletion of a discovered sandbox. Qualify the absolute TTL and allocation visibility bound for each deployment.

Each exec captures the published agent inspection’s logical UTF-8 `files` map before allocation. The limit is 64 files and 1 MiB of total UTF-8 content. Relative paths are at most 240 bytes with components of at most 100 bytes. Components accept Unicode alphanumerics, underscores, hyphens and periods, and cannot be empty or start with a period. File/directory prefix collisions are rejected. The worker stages these values in a newly created private `/tmp/ro-<execution id>` on a trusted snapshot with an unmounted private /tmp and no background writer. The command starts in that directory. Host files, environment variables and credentials are excluded from workspace inputs. Remote filesystem edits are ephemeral. The only returned command data is up to 4096 UTF-8 bytes of logs and the exit code. Use logical file tools for durable edits.

## Abandoned calls

Inspect the call ledger and establish that its dispatcher has stopped. Coordinate all workers before intervening. For a stranded started call, run the following command with the same authority database. The operator and reason are recorded on the call.

```sh
REGIONAL_DB=/absolute/path/regional.sqlite regional-worker mark-unknown agent/acme/example run:1 ops 'Dispatcher stopped; provider outcome unconfirmed'
```

Inspect the saved provider identity, command handle and logs if available, then use the server’s authenticated operator resolution endpoint to record the verified outcome. A worker never converts another worker’s started call to unknown during discovery.

Run the local integration suite with `cargo test --manifest-path crates/worker/Cargo.toml --all-features`. The sandbox test fixture supplies a deterministic result in process. Actual provider deployment and network isolation require separate qualification.

## Native GitHub tools

A worker can read a small UTF-8 file on the configured base branch, inspect checks for a commit SHA, create a run branch, commit one text file to that branch, and open a pull request. It calls GitHub's REST API directly. Both model-driven agents and external tool batches can use these operations with the sandbox disabled.

Set `REGIONAL_GITHUB_CONFIG` to the path of a worker-owned JSON file and supply the named token through the worker environment.

```json
{"agent/acme/reviewer":{"owner":"acme","repo":"docs","base":"main","token_env":"ACME_DOCS_GITHUB_TOKEN"}}
```

Each grant binds one tenant and named agent to one repository and base. Provision a repository-scoped credential that can read checks and write contents and pull requests. Keep the token in the worker. A run can issue up to 16 GitHub calls, and the adapter returns less than 4 KiB of compact JSON per call. The file tool reads from the base, while writes go to the branch derived from the object key and run ID. Reserve `regional-objects/` branches for this worker fleet. Independent deployments sharing a repository need distinct object keys or run IDs.

The first dispatch records the repository and base in the ledger. If an abandoned call is still started, verify the original worker has stopped, then use the audited mark-unknown command. For an unknown pull request call, use the same authority and grant configuration as the worker:

```sh
target/debug/regional-worker recover-github-pr agent/acme/reviewer review:6
```

This looks up the run's branch against the configured head repository, base repository and base branch. A match publishes the PR number, URL and state. An inconclusive lookup leaves the call unknown. Other interrupted GitHub operations can be reconciled with independent evidence through the operator endpoint.

Run the worker workflow locally against a loopback GitHub fixture with Cargo. It exercises all five tools, loses the PR response, reopens the authority, and checks that recovery issues exactly one PR creation request across the entire run.

```sh
cargo test --locked -p regional-worker model_workflow_recovers_existing_pr_after_reopen_without_a_sandbox
```
