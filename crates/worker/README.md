# Regional agent worker

Start this companion on the same local authority database as regional-server. The server publishes agent work. The worker reads the authority’s published ready-agent index and runs one driver step per admitted object. Each batch rotates tenants and each tenant’s objects. The default limit is four tenants per batch and one object per tenant. Set `REGIONAL_WORKERS` to an integer from 1 to 64. Limits apply per process.

```sh
REGIONAL_DB=/absolute/path/regional.sqlite REGIONAL_MODEL=scripted \
  REGIONAL_PAUSE_FILE=/absolute/path/worker.paused \
  cargo run --manifest-path crates/worker/Cargo.toml
```

Start a run through the server. In scripted mode, ordinary prompts receive a text response. The exact prompt `demo:file` writes and reads the logical file `demo.txt`. The exact prompt `demo:sandbox` requests a fixed remote command. A tenant without a sandbox capability receives a tool result with exit code 126. The scripted model derives each reply from the durable transcript so a process restart can continue between calls.

To select an HTTPS OpenAI-compatible endpoint, build with `--features http-model`, select `REGIONAL_MODEL=http`, and set `REGIONAL_MODEL_ENDPOINT`, `REGIONAL_MODEL_TOKEN` and `REGIONAL_MODEL_NAME`. Model selection is explicit. The driver allows 16 model requests per run, 1,024 output tokens per HTTP request, and 90 seconds per external call. Model and sandbox timeouts can leave ambiguous outcomes.

Create the configured pause file to stop accepting new batches. Delete it to resume. SIGINT and SIGTERM stop new admissions and drain the current batch. Individual synchronous provider requests can extend shutdown beyond a call deadline.

To use the regional object store, build the worker with the `s3` feature, set `REGIONAL_BACKEND=s3`, and supply the same `REGIONAL_S3_BUCKET`, `REGIONAL_S3_PREFIX` and provider credentials as the server. `REGIONAL_CACHE_DIR` selects the disposable local object cache. The SQLite default is `authority.sqlite`.

## Daytona

Set `REGIONAL_DAYTONA_CONFIG` to a deployment-owned JSON file. Each entry binds the authenticated object tenant to a trusted snapshot, target, two HTTPS URL prefixes and an environment variable holding the deployment token.

```json
{"acme":{"api":"https://daytona.example/api","toolbox":"https://toolbox.example/toolbox","snapshot":"qualified-base","target":"us","token_env":"ACME_DAYTONA_TOKEN"}}
```

Provider effects require a fresh durable claim. Before allocation the worker records the generated tenant and execution name. Before command submission it records the verified sandbox ID and submit attempt. A lost submission response leaves an unknown outcome and never triggers resubmission. Cleanup of terminal calls uses the saved identity. Failed cleanup backs off for 30 seconds per worker. If allocation was ambiguous and the sandbox never appeared, the worker retains the cleanup record. Operators can inspect the saved identity and provider state through the provider TTL. Each sandbox starts from its configured snapshot. Workspace transfer is unsupported.

## Abandoned calls

Inspect the call ledger and establish that its dispatcher has stopped. Coordinate all workers before intervening. For a stranded started call, run the following command with the same authority database. The operator and reason are recorded on the call.

```sh
REGIONAL_DB=/absolute/path/regional.sqlite regional-worker mark-unknown agent/acme/example run:1 ops 'Dispatcher stopped; provider outcome unconfirmed'
```

Inspect the saved provider identity, command handle and logs if available, then use the server’s authenticated operator resolution endpoint to record the verified outcome. A worker never converts another worker’s started call to unknown during discovery.

Run the local integration suite with `cargo test --manifest-path crates/worker/Cargo.toml --all-features`. The sandbox test fixture supplies a deterministic result in process. Actual provider deployment and network isolation require separate qualification.
