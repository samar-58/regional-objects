# Regional HTTP daemon

Start the service with a local SQLite authority file and a randomly generated tenant credential. Keep the bearer token available to the calling shell.

```sh
export REGIONAL_DB="$PWD/authority.sqlite"
export TOKEN="$(openssl rand -hex 32)"
export REGIONAL_CREDENTIALS="$(printf '[{"tenant":"demo","token":"%s"}]' "$TOKEN")"
cargo run --manifest-path crates/server/Cargo.toml
```

The default listener is `127.0.0.1:8080`. Set `REGIONAL_BIND` to a socket address to override it. Terminate TLS at a trusted reverse proxy when exposing this HTTP listener remotely. Provision credentials through the service's secret manager. The daemon reloads configuration on restart.

## Tenant API

Supply `Authorization: Bearer <token>`. The credential determines the tenant. The default daemon serves the built-in `approval` and `agent` kinds; custom binaries can serve any valid kind registered in their [`regional_runtime::Registry`](../runtime/README.md#handler-sdk) via `App::with_registry`, `App::new`, or `regional_server::run_from_env`. Public `POST /v1/{kind}/{name}/events` checks `Handler::admit_public` (which fails closed by default) and `Handler::admit_external`, returning `403` for internal-only and alarm-only commands. Kinds, names, tenant identifiers and client event IDs contain 1–64 ASCII letters, digits, hyphens or underscores. Use literal path segments. See the standalone [`scheduled-job`](../../examples/scheduled-job/README.md) example for a custom object with a durable alarm.

```sh
curl --fail-with-body http://127.0.0.1:8080/v1/agent/session/events \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"event_id":"e1","command":{"op":"start","run_id":"run1","prompt":"Review this change."}}'
curl --fail-with-body http://127.0.0.1:8080/v1/agent/session/receipts/e1 \
  -H "Authorization: Bearer $TOKEN"
curl --fail-with-body http://127.0.0.1:8080/v1/agent/session \
  -H "Authorization: Bearer $TOKEN"
```

Use `GET /v1/agent/{name}/runs/{run_id}` to read a single run from one published snapshot. The same tenant credentials and object grants apply as for object inspection. Run IDs are 1–64 characters from `[A-Za-z0-9._-]`. A missing object or run returns 404.

The response contains `run_id`, `status`, `archived`, and an ordered `calls` array. Each retained call contains `call_id`, `kind`, `status`, and `result` (null until a result is recorded). When a human decision can be accepted, the response includes `pending_approval` with the exact `prompt` and `call_id`. This field appears after earlier tools complete and disappears after decision or cancellation. Archived runs return their final status with `archived: true` and an empty `calls` array. The endpoint does not publish a revision or acquire ownership.

Page through committed revisions with `GET /v1/{kind}/{name}/events?after=0&limit=50`. The default limit is 50 and the maximum is 100. Use the returned `next_after` as the next exclusive cursor. History only exposes revisions and public event IDs.

A lost or timed-out response may follow a committed write. Retry with the original event ID and identical command. The agent handler accepts public start, cancellation and approval-decision commands. A client credential with `"external_tools":true` may also submit a [model-independent tool batch](../../integrations/mcp/README.md) with `run_tools`. To resume a parked run, send `{"op":"decide_approval","call_id":"run1:2","approved":true}` using the call ID from inspection and a new event ID. Running model and sandbox calls requires a separate driver.

## Workspace API

Configure [shared S3 artifact storage](../../docs/workspace-s3.md) or set `REGIONAL_WORKSPACE_DB` to the absolute path of the existing worker artifact database to enable `/v1/agent/{name}/workspace` for credentials with `external_tools` and the corresponding object grant. The [workspace API guide](../../docs/workspace-api.md) covers upgrade order, streaming imports, upload resume, range reads, pinned diffs, checkpoints, forks and publication receipts. To enable [native project verification](../../docs/project-verification.md), set `REGIONAL_VERIFIERS` to the list of dedicated scratch agents and optional verified Bun caches. The list defaults to empty.

## Offline jobs

[Provision a private job queue](../../docs/jobs.md) using `REGIONAL_JOB_QUEUES` and an empty workspace named `job.<queue>`. The public `/v1/jobs/{queue}` API accepts external-tool credentials with the physical queue grant. Each submission, inspection, cancellation and artifact read also checks the source workspace grant. The `job.` namespace remains unavailable through public agent, workspace and operator recovery routes, even after configuration changes. Job names and regular workspace names can coexist.

## Internal worker API

Set `REGIONAL_WORKER_TOKEN` on the server to enable these routes. Use a distinct secret of at least 32 printable, non-space ASCII bytes and send it as `Authorization: Bearer <token>`. An unset worker token leaves object RPCs unregistered (404). Setting a separate `REGIONAL_HEARTBEAT_TOKEN` enables just the [heartbeat endpoint](../worker/README.md#worker-health) for that credential. The server rejects a token reused in `REGIONAL_CREDENTIALS`. Tenant and operator credentials receive 401 on worker routes. The worker credential receives 401 on tenant and operator routes.

The worker credential can operate on objects across tenants, independently of tenant object grants. Use the same literal object kinds, names, tenant identifiers and event ID grammar as tenant ingress.

[Worker routes](../worker/README.md#shared-queue-routing) filter discovery results in each worker. The token still has access to every pool. For a policy denial, send `{"op":"cancel_pending","call_id":"r:1","previous_attempt":0}` with the observed attempt, or zero for an unclaimed call. New agent `cancel` and null-image `offline_claim` commands on worker HTTP receive 403. Previously committed worker receipts remain replayable. The tenant API still accepts whole-run cancellation and rejects `cancel_pending`.

| Method and route | Successful response |
| --- | --- |
| `POST /internal/v1/objects/{kind}/{tenant}/{name}/send` | Accepts `{"event_id":"id","command":{...}}`, including agent claims and effect results. Returns `{"fresh":true,"receipt":{...}}` for a fresh commit. An identical replay returns the stored receipt with `"fresh":false`. |
| `GET /internal/v1/objects/{kind}/{tenant}/{name}` | The committed object inspection, or 404 for an unpublished object. |
| `GET /internal/v1/ready-agents?now=<i64>` | A JSON array of ready agent keys at the supplied Unix time in seconds. |
| `GET /internal/v1/limits` | A JSON object with the runtime's `max_command_bytes`, `heartbeat` support flag and current `ready_generation`. |
| `GET /internal/v1/ready-changes?after=<u64>` | The current ready generation as a JSON number. Waits up to 2 seconds while it still equals `after`. |
| `POST /internal/v1/heartbeat` | Advisory worker observation. Returns HTTP 204. Permits the worker token or a dedicated reporting token. |

The ready generation is an advisory wake cursor local to the owner process. Successful tenant and operator `POST` requests under the agent and job routes advance it, as do fired alarms. It restarts at zero with the process, so a worker rescans on any different value. A waiting request holds a slot from a separate pool sized like the global concurrency limit and returns 429 when that pool is full. Draining releases waiting requests immediately.

Internal send preserves the event ID and uses the public send error mapping, including 409 `event_conflict`, 422 `rejected` with a receipt, and 503 `unconfirmed` with `retryable:true`. After a lost or unconfirmed response, resend the same event ID and command. Only a confirmed fresh claim authorizes dispatch. Internal requests share the daemon's global concurrency slots, drain behavior and 30-second request timeout. The send body limit is the runtime command limit plus 1 KiB for the JSON envelope.

## Operations

Provision a separate credential with `"operator":true` and a stable `"actor":"support1"` for each operator and tenant. The authenticated configuration derives both the tenant and the actor; non-operator tokens receive 403 on `/operator/...`, and operator tokens receive 403 on `/v1/...`. All operator recovery `GET` endpoints are strictly read-only, never create storage or acquire ownership, never replay calls automatically, and stay separate from the dispatch wake queue.

### Operator recovery contract

#### List interrupted calls (`GET /operator/v1/interrupted-calls`)

Discovery includes started or unknown calls and legacy executions with pending cleanup, scoped to the operator’s tenant and grants. Query parameters reject unknown fields with 400:

- `after`: optional exclusive lexicographical cursor over the tenant's sorted granted `agent` names (1–64 ASCII letters, digits, hyphens or underscores when non-empty; otherwise 400).
- `limit`: optional integer bounding how many granted `agent` objects are scanned per request (default `25`, range `1..=50`; otherwise 400).

When `REGIONAL_OBJECT_GRANTS` is configured (`discovery_mode: "fixed_grants"`), the server scans up to `limit` granted `agent` objects for the authenticated tenant only, skips unpublished objects without creating them, never inspects `approval` objects or other tenants, and returns `200 OK`:

```json
{
  "tenant": "demo",
  "discovery_mode": "fixed_grants",
  "scanned_agents": 2,
  "total_granted_agents": 3,
  "has_more": true,
  "next_after": "session-2",
  "items": [
    {
      "agent": "session-1",
      "revision": 4,
      "call_id": "run1:1",
      "run_id": "run1",
      "run_status": "active",
      "kind": "model",
      "status": "started",
      "tool_op": null,
      "last_confirmed_stage": "claimed",
      "execution": null,
      "sandbox_id": null,
      "command_id": null,
      "cleanup_pending": false,
      "unknown_audit": null,
      "allowed_actions": ["mark_unknown"]
    }
  ]
}
```

A page may return an empty `items` array with `has_more: true` when the scanned slice has no interrupted calls; continue paging with `?after=<next_after>&limit=<limit>` until `has_more` is `false` (`next_after: null`).

When `REGIONAL_OBJECT_GRANTS` is unset (unbounded development configuration), tenant-wide enumeration is explicitly disabled rather than scanning storage across tenants. `GET /operator/v1/interrupted-calls` returns `501 Not Implemented` without incrementing `regional_runtime_errors_total`:

```json
{
  "error": "discovery_requires_object_grants",
  "message": "Tenant-wide interrupted-call discovery requires REGIONAL_OBJECT_GRANTS; inspect a known agent directly at GET /operator/v1/agent/{name}/evidence.",
  "retryable": false
}
```

#### Read last confirmed evidence (`GET /operator/v1/agent/{name}/evidence`)

Read-only evidence view for one agent owned by the authenticated operator's tenant. Works in both fixed-grant mode (returning `403` for ungranted names) and unbounded mode (scoped to `agent/{tenant}/{name}`). Returns `404` if the agent has never been published. Optional query parameter `call_id` (`<run_id>:<positive_u64>`; otherwise `400`) focuses `call`, `calls`, and `interrupted_calls` on that single call and returns `404` (`call_not_found`) if absent. Unknown query parameters return `400`.

```json
{
  "tenant": "demo",
  "agent": "session",
  "revision": 4,
  "last_confirmed_transition": {
    "revision": 4,
    "source": "internal",
    "status": "applied",
    "summary": {"claimed": true, "kind": "model", "run_id": "run1", "call_id": "run1:1"}
  },
  "call": null,
  "interrupted_calls": [],
  "calls": [],
  "runs": [{"run_id": "run1", "status": "active", "transcript_entries": 1, "call_count": 1}],
  "wake": {"pending_dispatch": false, "next_alarm": null}
}
```

Redaction rules:

- Transcripts, user prompts, assistant text, workspace file paths/contents, tool arguments, sandbox commands/output, bearer tokens and provider secrets are never returned.
- `last_confirmed_transition.event_id` is included only for `public` and `operator` transitions (with its internal prefix stripped) and omitted for `internal` (driver) and `alarm` transitions.
- `last_confirmed_transition.summary` includes only allowlisted metadata fields (`run_id`, `call_id`, `kind`, `status`, `claimed`, `accepted`, `approved`, `replayed`).
- `calls[*]` includes `tool_op` (operation name only), `last_confirmed_stage` (`pending`, `awaiting_approval`, `claimed`, `marked_unknown`, `sandbox_planned`, `sandbox_submit_attempted`, `sandbox_handle_recorded`, `completed`, `resolved`, `cancelled`), confirmed sandbox provider IDs (`execution`, `sandbox_id`, `command_id`, `cleanup_pending`), `unknown_audit`, `resolution`, redacted `result_summary`, `allowed_actions` (`["mark_unknown"]` for `started`, `["resolve"]` for `unknown`, plus `confirm_cleanup` for eligible legacy records), and `reconciliation_guidance`.

A started offline guest is an exception. Its stage is `offline_claimed`, its `offline` summary contains only `attempt` and `expires_at`, and `allowed_actions` is empty. The scheduler owns recovery. Check alarm delivery for an overdue attempt. Only a scheduler turn can deliver `offline_expire`. Internal worker HTTP rejects new offline claims if the supplied time differs from the owner clock by more than four seconds.

#### Audited reconciliation mutations

The operator routes use the authenticated actor. Each action takes a distinct event ID. Retry an interrupted request with the same event ID and body.

1. After confirming a driver abandoned a `started` call, `POST /operator/v1/agent/{name}/mark-unknown` with `{"event_id":"lost1","call_id":"run1:1","reason":"Driver terminated during provider request"}`. The call records the authenticated `actor` and `reason`.
2. Inspect the external provider independently before resolving an `unknown` call (a timeout, crash, malformed reply or sandbox deletion does not prove non-execution). `POST /operator/v1/agent/{name}/resolve` with:

```json
{"event_id":"resolution1","call_id":"run1:1","reason":"Verified provider record 123","text":"Recovered provider response"}
```

This resolves an unknown model call with a text response. Include an integer `exit_code` (0–255) to resolve a sandbox call using its recovered output. For a GitHub call, supply a JSON object in `result` containing the verified provider outcome and omit `text` and `exit_code`. The evidence response includes the bound repository and base in `github_target`. For an interrupted pull request, the worker can look up the result directly. See the [worker guide](../worker/README.md#native-github-tools).

#### Retiring legacy execution records

Remove `REGIONAL_DAYTONA_CONFIG` before starting the native worker. The worker rejects this retired setting. Review the legacy ledger using the operator discovery and evidence endpoints. A started legacy call must first be marked unknown after its dispatcher has stopped.

When independent evidence confirms removal of an execution, use `POST /operator/v1/agent/{name}/confirm-cleanup` with an operator credential.

```json
{"event_id":"cleanup1","call_id":"run1:2","reason":"Verified removal of the recorded execution"}
```

The route records the authenticated actor, reason and execution identity in the same transaction that clears the cleanup flag. It makes no network calls. A completed or cancelled execution with pending cleanup offers `confirm_cleanup`. An unknown execution can offer both `resolve` and `confirm_cleanup`. Confirming removal leaves the original outcome and pending resolution intact. Evidence includes `cleanup_audit`. Archived run summaries retain `cleanup_audits` by call ID.

#### Error responses and metrics

Error responses return JSON `{"error":"<code>","message":"<text>","retryable":<bool>}`. Handler rejections (`422`) also include `"receipt"` carrying the caller's own durable rejection receipt with the internal `event_id` prefix stripped. Operator credentials also have access to process-wide aggregate counters at `GET /operator/metrics`.

The endpoint exports the `regional_commit_stage_nanoseconds` histogram for each fixed
[runtime stage](../runtime/README.md#commit-path-metrics). These cumulative
counters cover commands and alarms across the worker's tenants and object
types. Bucket boundaries (`le`) and sums are in nanoseconds. The only
application label is `stage`. Divide the change in `_sum` by the change in
`_count` to get mean elapsed nanoseconds per stage invocation over an interval.

- `regional_commit_restored_bytes_total` counts snapshot bytes restored locally during turns.
- `regional_cached_object_bytes` is the memory now held by warm object databases, bounded by `cached_mib` below.
- `regional_commit_snapshot_read_bytes_total` counts bytes read from committed local snapshots.
- `regional_commit_publish_attempt_bytes_total` counts logical snapshot bytes submitted to the backend, including repeat attempts.

`GET /health` checks process liveness. `GET /ready` returns 503 during drain or after a failed scheduler pass. The scheduler runs once per second on its own blocking task. Operator metrics include the number of alarms fired and the count of individual key failures reported by successful scans. Failed scans increment the runtime error counter. SIGTERM and Ctrl-C close admission, finish active work and stop the scheduler.

Each tenant shares a burst of 40 requests, replenished at 20 requests per second, across its credentials. Two requests per tenant and eight requests process-wide can hold admission slots concurrently. Excess demand receives 429 immediately. Tenant and operator JSON bodies are capped at 32 KiB. A 30-second request timeout includes body reading. A blocking SQLite operation keeps its slots until it finishes even if the client disconnects. Limits and metrics apply to one daemon process.


Override per-process admission with `REGIONAL_LIMITS`, a JSON object with optional integer fields. Global slots range from 2 to 128. Tenant slots start at 1 and must be smaller than the global limit. Tenant requests per second range from 1 to 2,000 and burst capacity from 1 to 4,000. For example, `{"global_slots":32,"tenant_slots":12,"tenant_rps":250,"tenant_burst":300}` permits a 200 RPS qualification attempt. Measure achieved throughput on the intended storage and tenant mix.

`cached_mib` in the same object sets the memory for warm object databases, from 8 to 65,536 MiB (default 128). Past it the least recently used idle objects are dropped and reload from the authority on their next use. It counts database images. SQLite adds up to a few hundred KiB for each open object, for at most 1,024 objects. Lower it on a small host. Raise it if `regional_commit_restored_bytes_total` climbs under steady traffic.

## Storage backends

`REGIONAL_BACKEND=sqlite` is the default. `REGIONAL_DB` selects the authority database file and defaults to `authority.sqlite`. For staging, use the default-feature binary with `REGIONAL_BACKEND=s3`, `REGIONAL_S3_BUCKET`, and a nonempty `REGIONAL_S3_PREFIX` shared by processes that open the authority. `REGIONAL_CACHE_DIR` selects local disposable storage and defaults to `regional-cache`. Supply the object store's AWS region, credentials and optional endpoint through its environment configuration. The S3 endpoint must support conditional writes. Readiness performs a scheduled storage scan before admitting the process into a ready endpoint pool.

The default server build includes the `log` and `s3` features. Select `REGIONAL_BACKEND=log` to commit turns to the replicated log. Configure the following on the owning server. Run effect workers in remote mode with `REGIONAL_RUNTIME_URL` pointing to that server and the matching `REGIONAL_WORKER_TOKEN`. Public and worker turns then use the same owner and epoch.

- `REGIONAL_REPLICAS` lists one or more comma-separated HTTP(S) base URLs, one per distinct durable replica. Use the same fixed membership on all processes. An odd count is recommended. Three replicas can continue writing with one offline.
- `REGIONAL_REPLICA_TOKEN` must match `REPLICA_TOKEN` on every replica.
- `REGIONAL_EPOCHS` defaults to `sqlite`. All owners must share the same persistent `REGIONAL_DB` (default `authority.sqlite`) for ownership epochs. With `REGIONAL_EPOCHS=s3`, use the `s3` feature and the same S3 bucket, prefix and provider settings on all owners. Keep the epoch authority for the lifetime of the replica data.
- `REGIONAL_CACHE_DIR` selects disposable local storage and defaults to `regional-cache`.

Log mode reads object history and receipts from the configured replicas. Switching a populated v1 deployment requires migrating its existing objects separately.

## Shared-tenant qualification

The historical development default leaves object names unbounded when `REGIONAL_OBJECT_GRANTS` is unset. For invite-only qualification, deploy the same fixed JSON policy to every HTTP server that serves the authority, including replacements after restart.

```sh
export REGIONAL_OBJECT_GRANTS='[{"tenant":"demo","objects":[{"kind":"agent","name":"session"},{"kind":"approval","name":"review"}]}]'
```

List every credentialed tenant exactly once. Each list contains 0–1,024 distinct, case-sensitive kind/name pairs. An empty list denies all object access for that tenant. The daemon rejects malformed policies, missing or extra tenants, duplicate grants, unsupported kinds and invalid names at startup. Every credential for a tenant shares its list, including operators. An authenticated request for a valid, unlisted object receives 403 before object dispatch on commands, object and run inspection, history, receipts, operator evidence and operator actions. Bounded interrupted-call discovery at `GET /operator/v1/interrupted-calls` scans only the authenticated tenant's granted `agent` names and returns `501` when `REGIONAL_OBJECT_GRANTS` is unset.

With a fresh authority and identical fixed grants on all ingress servers, each tenant can address at most the number of pairs on its list across replicas and restarts. This guarantee covers tenant and operator HTTP ingress. Trusted workers can address objects across grants through the internal API. Direct runtime and storage writers also require separate controls. Servers validate their own copy of the policy. Pin the same configuration revision across the deployment and drain servers with obsolete grants before enabling traffic. Removing or rotating grants leaves earlier objects and scheduled work in storage. Over time the cumulative set can include every previously granted pair.

The allowance counts object identities. Repeated commands on one identity can accumulate revisions, receipts, snapshots and old blob versions. Byte usage and retention require separate storage controls.
