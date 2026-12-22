# HTTP qualification

Reports in this directory cite commit IDs and branches from private development before the first public release. They record which version was measured and are not in this repository.

Run from the repository root with Python 3.10 or later. Each invocation writes one JSON object to stdout. An exit code of 0 means both tenants obtained valid replies in both phases, tenant B stayed within the soak progress limit, the authentication and isolation checks passed, and every sampled receipt matched before and after restart. The smoke gate permits HTTP 429 and client-side skipped arrivals. The built-in approval workload also permits HTTP 422 from racing requests and their follow-ups. Use the recorded accepted rates, latency percentiles and longest success gaps to evaluate a stricter capacity target.

## Local mock

```sh
python3 qualification/run.py --mock
```

The mock exercises authenticated HTTP, concurrent requests, tenant partitioning and process restart against a temporary SQLite fixture. It adds a small delay and enforces two concurrent requests per tenant to exercise 429 handling. Its output has `"target": "mock"` and is fixture evidence only.

## Regional server

Build and run a disposable local instance managed by the harness.

```sh
cargo build --locked -p regional-server --no-default-features
python3 qualification/run.py --server-bin target/debug/regional-server
```

The harness starts the executable on loopback with two generated non-operator credentials and a fresh temporary SQLite authority, with the backend forced to `sqlite`. It waits on `/ready`, sends a synchronized hot-key burst, runs the paced workload, checks receipts, kills the process, and relaunches against the same database. It then repeats the receipt reads. The managed database is deleted on exit. If your Cargo target directory differs from the example, pass the actual executable path.

For a disposable external deployment, supply two distinct non-operator credentials for **different tenants** through the environment as `REGIONAL_QUAL_TOKEN_A` and `REGIONAL_QUAL_TOKEN_B`. The executable hook must complete a restart of the target with the same durable storage and return success. Its implementation determines the failure mode exercised. Use an HTTPS origin for an external host.

```sh
python3 qualification/run.py --url https://qualification.example.org \
  --restart-hook /path/to/restart-qualification-instance
```

The harness writes fresh object names and receipts. External deployments retain those records, so provision storage and clean up through the deployment's normal process. Use a restart hook and target dedicated to this run.

## Load and results

- A default run includes a four-request burst for tenant A, a simultaneous request for tenant B, then a three-second soak at 8 and 4 offered requests per second respectively. Tenant A has up to `--concurrency` requests outstanding. Tenant B has one reserved slot. Its longest success gap in the soak must stay at or below five seconds or three scheduled request intervals, whichever is longer. Override with `--max-peer-gap`.
- Use `--rate`, `--peer-rate`, `--concurrency` and `--duration` to vary pressure. For example, add `--rate 80 --peer-rate 8 --concurrency 8 --duration 10`. A saturated lane skips new arrivals and records `client_skipped`. Requests are sent once, with no client-side retries for writes.
- The burst uses the hot set. The soak defaults to 80% hot selection across one hot key and a pool of 15 cold keys per tenant. Change these with `--hot-percent`, `--hot-keys` and `--cold-keys`. Both tenants share the generated object names while the server scopes them to the authenticated tenant.
- The default workload sends an approval `Request` with 1 KiB of synthetic payload, then sends `Approve` after a successful reply to free the key. A missed follow-up leaves a five-second expiry for the scheduler. Offered rates, primary outcomes, percentiles and receipt samples count the initial `Request` only. The `approval_followups` counters show the additional traffic, which consumes the same ingress budget. Same-key races can reject a request with 422 while another approval is pending. Use `--command-file` to supply a JSON command object appropriate for repeated writes to the deployment's handler. Each request wraps it in an event envelope with a fresh event ID. `--kind agent` requires an explicit command file. A static command with a semantic run limit or a one-time transition can produce conflicts under repeated traffic.
- Each phase reports outcomes and accepted replies per second for each tenant, peak outstanding requests, successful round-trip p50, p95 and p99 upper bounds, maximum latency, and the longest observed time without a successful reply. Successful round-trip time includes connecting and receiving the committed reply. Separate server-side admission and queue measurements require instrumentation from the deployment.
- By default the harness retains up to eight acknowledged receipts per tenant for re-read, configurable up to 64 with `--samples`. It checks an unauthenticated request returns 401 and a cross-tenant read in each direction returns 404. It compares canonical JSON fingerprints from the original acknowledged reply, the pre-restart read and the post-restart read. Receipt probes retry 429 at most three times. The sample retains the most recently collected successes from the burst and soak. The current runtime defaults to retaining the latest 4,096 receipts per object, so older receipts can age out during a hot-key soak.
- Memory used by the client is bounded by the configured concurrency, fixed latency histograms, response size cap of 64 KiB, and receipt sample count. The server and fixture can accumulate persistent data as requests succeed. The client supports at most 128 outstanding requests for tenant A and one for tenant B. Each request uses a fresh connection with a five-second default socket timeout.
- At the default ingress limits, both credentialed reads and writes use a per-tenant bucket of 20 requests/second with 40 initial tokens, two active slots per tenant, and eight active slots globally. The HTTP body limit is 32 KiB. With just two tenants the aggregate refill rate is 40 requests/second, below the 200 accepted commands/second proposed in the beta envelope. A managed real instance inherits `REGIONAL_LIMITS` if supplied. The daemon accepts up to 128 global slots, fewer tenant slots than global slots, up to 2,000 requests/second per tenant, and burst capacity up to 4,000. The runtime also defaults to 64 in-flight calls per worker and 32 calls in flight or waiting per key. Report the service revision, deployment layout, hardware, retention and command size alongside measured results.
- `--full` explicitly requests a 24-hour soak against a real server and requires a successful burst preflight. It is independent of the rate and key settings. It does not provision 100,000 sleeping objects or demonstrate regional failover, all-receipt recovery, queue-age targets, or deployment SLOs. Run a short integration first.

Reports omit origins, credentials, paths, request and response bodies, and raw exception or subprocess output. Output contains numeric HTTP statuses and fixed client error codes. Managed credentials go to the child process environment. The external hook receives no harness token variables.
