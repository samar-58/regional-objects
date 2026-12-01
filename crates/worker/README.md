# Regional agent worker

Start this companion on the same local authority database as regional-server. The server publishes agent work. The worker reads the authority’s published ready-agent index and runs one driver step per admitted object. Each batch rotates tenants and each tenant’s objects. The default limit is four concurrent tenants and one object per tenant. Set `REGIONAL_WORKERS` to an integer from 1 to 64. Limits apply per process.

```sh
REGIONAL_DB=/absolute/path/regional.sqlite REGIONAL_MODEL=scripted \
  REGIONAL_PAUSE_FILE=/absolute/path/worker.paused \
  cargo run --manifest-path crates/worker/Cargo.toml
```

Start a run through the server. In scripted mode, ordinary prompts receive a text response. The exact prompt `demo:file` writes and reads the logical file `demo.txt`. The exact prompt `demo:sandbox` requests a fixed remote command. The exact prompt `demo:approval` parks the run on a human approval. Send `{"op":"decide_approval","call_id":"<run>:2","approved":true}` through the server to continue it with a text reply, or false to end it. A tenant without a sandbox capability receives a terminal model reply explaining the disabled capability. The worker cancels a previously queued exec run before claim when its capability has been revoked. The scripted model derives each reply from the durable transcript so a process restart can continue between calls.

To select an HTTPS OpenAI-compatible endpoint, build with `--features http-model`, select `REGIONAL_MODEL=http`, and set `REGIONAL_MODEL_ENDPOINT`, `REGIONAL_MODEL_TOKEN` and `REGIONAL_MODEL_NAME`. Model selection is explicit. The driver allows 16 model requests per run, 1,024 output tokens per HTTP request, and 90 seconds per external call. Model and sandbox timeouts can leave ambiguous outcomes.

Create the configured pause file to stop admitting turns. Delete it to resume. SIGINT and SIGTERM stop new admissions and drain admitted turns. On each 500 ms discovery tick, a free slot can accept another tenant while slower turns are still running. Individual synchronous provider requests can extend shutdown beyond a call deadline.

To use the regional object store, build the worker with the `s3` feature, set `REGIONAL_BACKEND=s3`, and supply the same `REGIONAL_S3_BUCKET`, `REGIONAL_S3_PREFIX` and provider credentials as the server. `REGIONAL_CACHE_DIR` selects the disposable local object cache. The SQLite default is `authority.sqlite`.

## Daytona

Set `REGIONAL_DAYTONA_CONFIG` to a deployment-owned JSON file. Each entry binds the authenticated object tenant to a trusted snapshot, target, two HTTPS URL prefixes and an environment variable holding the deployment token.

```json
{"acme":{"api":"https://daytona.example/api","toolbox":"https://toolbox.example/toolbox","snapshot":"qualified-base","target":"us","token_env":"ACME_DAYTONA_TOKEN"}}
```

Provider effects require a fresh durable claim. Before allocation the worker records the generated tenant and execution name. Before command submission it records the verified sandbox ID and submit attempt. After a lost submission reply, the worker looks up the single command in the execution’s dedicated session. It saves a recovered command ID, checks any saved ID for agreement, and records bounded logs and the exit code via an audited resolution before deleting the sandbox. Resolution preserves run cancellation. A running or inconclusive lookup leaves the call unknown and eligible for another lookup, with up to six minutes from the first such observation before explicit reclamation. Provider TTL may expire sooner. A lookup or ledger write failure leaves cleanup pending. An unknown command is never resubmitted. Cleanup of terminal calls uses the saved identity. Failed cleanup backs off for 30 seconds per worker. After an ambiguous allocation, the first terminal-call lookup returning HTTP 404 starts a monotonic six-minute observation window (five-minute deployment TTL plus one minute for allocation visibility). A restart repeats the window. Clearing the marker requires fresh absence checks after the window, or verified deletion of a discovered sandbox. Qualify the absolute TTL and allocation visibility bound for each deployment.

Each exec captures the published agent inspection’s logical UTF-8 `files` map before allocation. The limit is 64 files and 1 MiB of total UTF-8 content. Relative paths are at most 240 bytes with components of at most 100 bytes. Components accept Unicode alphanumerics, underscores, hyphens and periods, and cannot be empty or start with a period. File/directory prefix collisions are rejected. The worker stages these values in a newly created private `/tmp/ro-<execution id>` on a trusted snapshot with an unmounted private /tmp and no background writer. The command starts in that directory. Host files, environment variables and credentials are excluded from workspace inputs. Remote filesystem edits are ephemeral. The only returned command data is up to 4096 UTF-8 bytes of logs and the exit code. Use logical file tools for durable edits.

## Abandoned calls

Inspect the call ledger and establish that its dispatcher has stopped. Coordinate all workers before intervening. For a stranded started call, run the following command with the same authority database. The operator and reason are recorded on the call.

```sh
REGIONAL_DB=/absolute/path/regional.sqlite regional-worker mark-unknown agent/acme/example run:1 ops 'Dispatcher stopped; provider outcome unconfirmed'
```

Inspect the saved provider identity, command handle and logs if available, then use the server’s authenticated operator resolution endpoint to record the verified outcome. A worker never converts another worker’s started call to unknown during discovery.

Run the local integration suite with `cargo test --manifest-path crates/worker/Cargo.toml --all-features`. The sandbox test fixture supplies a deterministic result in process. Actual provider deployment and network isolation require separate qualification.
