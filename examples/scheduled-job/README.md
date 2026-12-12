# Scheduled job example

Standalone crate showing how a partner registers a custom Rust object (`job/<tenant>/<name>`) and serves it through `regional-server` with durable alarms, tenant object grants, and an explicit public-command boundary — without allocating a sandbox or running a separate worker.

## Public vs internal command boundary

`ScheduledJob` implements `regional_runtime::Handler`:

- **Public (`admit_public` allowlist):** `schedule` and `cancel`.
- **Internal-only (denied on public HTTP with `403`, accepted on `/internal/v1/.../send`):** `record_note`.
- **Alarm-only (denied on both public HTTP and internal `send`, delivered only by the alarm scheduler):** `run`.

## Run locally

```sh
export REGIONAL_DB="$PWD/job-authority.sqlite"
export TOKEN="$(openssl rand -hex 32)"
export REGIONAL_CREDENTIALS="$(printf '[{"tenant":"demo","token":"%s"}]' "$TOKEN")"
export REGIONAL_OBJECT_GRANTS='[{"tenant":"demo","objects":[{"kind":"job","name":"nightly"}]}]'
cargo run -p scheduled-job
```

Submit a job over HTTP, inspect it, and recover its receipt:

```sh
RUN_AT=$(( $(date +%s) + 5 ))
curl --fail-with-body http://127.0.0.1:8080/v1/job/nightly/events \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d "{\"event_id\":\"sched-1\",\"command\":{\"op\":\"schedule\",\"job_id\":\"cleanup-1\",\"run_at\":${RUN_AT},\"payload\":{\"bucket\":\"logs\"}}}"

curl --fail-with-body http://127.0.0.1:8080/v1/job/nightly/receipts/sched-1 \
  -H "Authorization: Bearer $TOKEN"

curl --fail-with-body http://127.0.0.1:8080/v1/job/nightly \
  -H "Authorization: Bearer $TOKEN"
```

## Run the integration tests

```sh
cargo test -p scheduled-job
```
