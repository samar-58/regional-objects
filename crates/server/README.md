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

Supply `Authorization: Bearer <token>`. The credential determines the tenant. Object kinds are `approval` and `agent`. Names, tenant identifiers and client event IDs contain 1–64 ASCII letters, digits, hyphens or underscores. Use literal path segments.

```sh
curl --fail-with-body http://127.0.0.1:8080/v1/agent/session/events \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"event_id":"e1","command":{"op":"start","run_id":"run1","prompt":"Review this change."}}'
curl --fail-with-body http://127.0.0.1:8080/v1/agent/session/receipts/e1 \
  -H "Authorization: Bearer $TOKEN"
curl --fail-with-body http://127.0.0.1:8080/v1/agent/session \
  -H "Authorization: Bearer $TOKEN"
```

Page through committed revisions with `GET /v1/{kind}/{name}/events?after=0&limit=50`. The default limit is 50 and the maximum is 100. Use the returned `next_after` as the next exclusive cursor. History only exposes revisions and public event IDs.

A lost or timed-out response may follow a committed write. Retry with the original event ID and identical command. The agent handler accepts public start, cancellation and approval-decision commands. To resume a parked run, send `{"op":"decide_approval","call_id":"run1:2","approved":true}` using the call ID from inspection and a new event ID. Running model and sandbox calls requires a separate driver.

## Operations

Provision a separate credential with `"operator":true` and a stable `"actor":"support1"` for each operator and tenant. The authenticated configuration supplies the actor in the durable resolution. After confirming a driver abandoned a started operation, POST `{"event_id":"lost1","call_id":"run1:1","reason":"Driver terminated during provider request"}` to `/operator/v1/agent/{name}/mark-unknown`. The call records the authenticated actor and reason. Inspect the provider independently before resolving the unknown outcome. POST to `/operator/v1/agent/{name}/resolve` with a JSON object such as:

```json
{"event_id":"resolution1","call_id":"run1:1","reason":"Verified provider record 123","text":"Recovered provider response"}
```

This resolves an unknown model call with a text response. Include an integer `exit_code` (0–255) to resolve a sandbox call using its recovered output. The endpoint constructs one of these two handler commands. Operator credentials also have access to process-wide aggregate counters at `GET /operator/metrics`.

`GET /health` checks process liveness. `GET /ready` returns 503 during drain or after a failed scheduler pass. The scheduler runs once per second on its own blocking task. Operator metrics include the number of alarms fired and the count of individual key failures reported by successful scans. Failed scans increment the runtime error counter. SIGTERM and Ctrl-C close admission, finish active work and stop the scheduler.

Each tenant shares a burst of 40 requests, replenished at 20 requests per second, across its credentials. Two requests per tenant and eight requests process-wide can hold admission slots concurrently. Excess demand receives 429 immediately. JSON bodies are capped at 32 KiB. A 30-second request timeout includes body reading. A blocking SQLite operation keeps its slots until it finishes even if the client disconnects. Limits and metrics apply to one daemon process.


Override per-process admission with `REGIONAL_LIMITS`, a JSON object with optional integer fields. Global slots range from 2 to 128. Tenant slots start at 1 and must be smaller than the global limit. Tenant requests per second range from 1 to 2,000 and burst capacity from 1 to 4,000. For example, `{"global_slots":32,"tenant_slots":12,"tenant_rps":250,"tenant_burst":300}` permits a 200 RPS qualification attempt. Measure achieved throughput on the intended storage and tenant mix.

## Storage backends

`REGIONAL_BACKEND=sqlite` is the default. `REGIONAL_DB` selects the authority database file and defaults to `authority.sqlite`. For staging, use the default-feature binary with `REGIONAL_BACKEND=s3`, `REGIONAL_S3_BUCKET`, and a nonempty `REGIONAL_S3_PREFIX` shared with the worker. `REGIONAL_CACHE_DIR` selects local disposable storage and defaults to `regional-cache`. Supply the object store's AWS region, credentials and optional endpoint through its environment configuration. The S3 endpoint must support conditional writes. Readiness performs a scheduled storage scan before admitting the process into a ready endpoint pool.

## Shared-tenant qualification

The historical development default leaves object names unbounded when `REGIONAL_OBJECT_GRANTS` is unset. For invite-only qualification, deploy the same fixed JSON policy to every HTTP server that serves the authority, including replacements after restart.

```sh
export REGIONAL_OBJECT_GRANTS='[{"tenant":"demo","objects":[{"kind":"agent","name":"session"},{"kind":"approval","name":"review"}]}]'
```

List every credentialed tenant exactly once. Each list contains 0–1,024 distinct, case-sensitive kind/name pairs. An empty list denies all object access for that tenant. The daemon rejects malformed policies, missing or extra tenants, duplicate grants, unsupported kinds and invalid names at startup. Every credential for a tenant shares its list, including operators. An authenticated request for a valid, unlisted object receives 403 before object dispatch on commands, inspection, history, receipts and operator actions.

With a fresh authority and identical fixed grants on all ingress servers, each tenant can address at most the number of pairs on its list across replicas and restarts. This guarantee covers HTTP ingress. Direct runtime or storage writers require separate controls. Servers validate their own copy of the policy. Pin the same configuration revision across the deployment and drain servers with obsolete grants before enabling traffic. Removing or rotating grants leaves earlier objects and scheduled work in storage. Over time the cumulative set can include every previously granted pair.

The allowance counts object identities. Repeated commands on one identity can accumulate revisions, receipts, snapshots and old blob versions. Byte usage and retention require separate storage controls.
