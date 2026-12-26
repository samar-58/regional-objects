# Regional agent worker

This companion runs agent effects for regional-server. By default it opens the same local authority database as the server. The server publishes agent work. The worker reads the authority’s published ready-agent index and runs one driver step per admitted object. When that step completes a host file tool, it can immediately execute up to three more host file tools for the same active run. The worker checks shutdown and a 50 ms elapsed-time budget before each continuation. Each call still claims and commits separately. An in-progress commit can finish after the time budget. Provider dispatch, shell commands, and other runs require their own admission. Each batch rotates tenants and each tenant’s objects. The default limit is four concurrent tenants and one object per tenant. Set `REGIONAL_WORKERS` to an integer from 1 to 64. Limits apply per process.

```sh
REGIONAL_DB=/absolute/path/regional.sqlite REGIONAL_MODEL=scripted \
  REGIONAL_PAUSE_FILE=/absolute/path/worker.paused \
  cargo run --manifest-path crates/worker/Cargo.toml --features scripted-model
```

For the replicated-log backend, run the worker in remote mode against the server that owns the objects. Set `REGIONAL_WORKER_TOKEN` on that server, then give the worker the same token and the owner's HTTP(S) base URL. Use TLS when accessing the server across a network. For example, with the matching secret already exported:

```sh
REGIONAL_RUNTIME_URL=http://127.0.0.1:8080 REGIONAL_MODEL=scripted \
  cargo run --manifest-path crates/worker/Cargo.toml --features scripted-model
```

Set both `REGIONAL_RUNTIME_URL` and `REGIONAL_WORKER_TOKEN` for remote mode, or leave both unset for local mode. Supplying only one fails startup. Remote mode fetches the owner's command limit at startup and sends discovery, inspection and all turns to the owner, including enabled recovery subcommands. The worker opens no database, cache or replica connections and needs no storage features or replica credentials. HTTP calls use a 3-second connection timeout and a 35-second total timeout per attempt. A send retries once on a transport failure, an unconfirmed publication, or a server request timeout, with the original event ID and command. A replayed claim never dispatches an effect.

## Worker health

A workspace worker reports its execution profiles, deployment fingerprints and scheduler occupancy every five seconds. Remote workers negotiate heartbeat support with the owner's existing authenticated limits endpoint. An older owner or worker can continue executing jobs without sending these observations.

For a standalone worker that opens the database directly, health reporting is optional. Generate a separate random `REGIONAL_HEARTBEAT_TOKEN` (32–256 printable ASCII characters without spaces) and supply it to both processes. Set `REGIONAL_HEARTBEAT_URL=http://127.0.0.1:8080` on the worker, using the local owner port. The local client disables proxies and redirects. The dedicated token only authorizes `POST /internal/v1/heartbeat`. It cannot list objects, read files or issue commands. Omit both settings to keep standalone operation independent of HTTP.

The owner matches the requested object and profile against the worker's grants and routing policy. An exact assignment to a different pool takes precedence over a tenant default. Only workers with a mounted workspace store advertise a guest. The status is advisory. Scheduling and execution still require an authorized, fenced claim.

- `unknown` means no matching worker has reported since the owner started. `worker_available` is null.
- `unavailable` means all workers observed for this destination and profile are paused, last reported at least 15 seconds ago, or lack the pinned image. `worker_available` is false.
- `busy` means matching workers are alive but have no free slot, are occupied for this tenant, or lack sufficient remaining guest memory. `available` means at least one worker has a free slot for this tenant and can fit the guest within its configured memory budget. Both set `worker_available` to true. Admission remains subject to scheduling and changes since the sample.

`slots` counts shared capacity across matching live processes. Do not add slot counts across profiles. `running` counts active turns for this destination alone. `queued` is 1 when a sample showed this destination ready and no worker reported it running, 0 otherwise, or null if queue data is unavailable. The queue sample is omitted above 512 ready keys. `image_digest` is null unless all matching live workers agree. These samples cannot certify a particular execution.

The owner keeps up to 128 process identities in memory and evicts expired records when full. After eviction or an owner restart, a route returns to `unknown` until the next report. A worker with more than 512 advertised routes logs a warning and omits telemetry. A heartbeat failure leaves the work queue intact.

## Shared queue routing

For mixed deployments, give **every worker on the queue** the same deployment-owned JSON file. Set `REGIONAL_WORKER_ROUTES` to its path and `REGIONAL_WORKER_POOL` to this worker's pool. For example, the following policy sends `agent/acme/web` to Bun, other Acme agents to Python and Demo agents to BusyBox.

```json
[
  {"tenant":"acme","pool":"data","profile":"python"},
  {"tenant":"acme","agent":"web","pool":"frontend","profile":"bun"},
  {"tenant":"demo","pool":"shell","profile":"busybox"}
]
```

Start each pool with its own [guest configuration](#offline-guest-and-external-agents), grants and the usual owner settings. The data pool needs the `python` execution profile, workspace storage and a grant for `acme`.

```sh
REGIONAL_WORKER_ROUTES=/etc/regional/routes.json REGIONAL_WORKER_POOL=data \
  REGIONAL_GUEST_CONFIG=/etc/regional/python.json REGIONAL_MODEL=external regional-worker
```

- The [worker](src/routing.rs) reads the policy at startup and filters discovered keys before scheduling or inspection. An exact agent entry overrides the tenant default for the entire agent, including model calls, file tools and guest commands. Unmatched agents and agents whose pool is down stay queued. Only the selected pool may dispatch the work.
- Tenant, agent and pool names use 1–64 ASCII letters, digits, hyphens or underscores. Omit `agent` for a tenant default. Startup rejects a missing environment variable in the pair, duplicate routes, unknown fields, invalid names, mixed profiles in one pool, an absent pool or a profile mismatch.
- `host` means no guest configuration. `inline` means the Node SDK host. `busybox` selects embedded V8 without a toolchain. `node`, `python`, `bun` and `chromium` select a pinned embedded toolchain. The worker checks its configured profile. A retry also needs the exact original fingerprint and access to the workspace.
- Routing controls placement only. It grants no provider or guest access. The worker credential remains trusted across tenants, and the owner does not enforce the worker's route file. Keep execution settings, model and tool grants, and budgets consistent within a pool.

With **all routing variables unset**, a worker still considers the full queue. A missing local grant leaves a queued call pending for another worker. This can keep a key visible on every discovery pass. A worker with the relevant grant still enforces its run budget. Use identical configurations for workers sharing an unrouted queue. An unrouted worker can claim fresh work intended for another profile.

An explicitly assigned worker can enforce a revoked grant before dispatch. It sends `cancel_pending` for the exact pending call and previous attempt. The owner cancels the run only if that call is still next and unclaimed at the observed attempt. A delayed denial cannot cancel a later call or a replacement attempt. A client can still cancel the whole run.

The [scheduler](src/schedule.rs) keeps separate queues for tenants and for objects within a tenant. Names first seen together enter in lexical order. Later arrivals join behind waiting names. Each admitted tenant and object rotates to the back. Busy tenants keep their position. This protects continuously visible work within one live worker. Discovery gaps, restarts and other workers have independent scheduling state.

**Rollout.** Drain old workers, upgrade owners, then start the new workers with a consistent policy. Restart to change routes. Old workers can still claim the wrong profile and older local workers can cancel runs unconditionally. To remove routing, first drain the mixed pools and restore a single compatible configuration. See the [qualification results](../../qualification/unkernel/worker-selection.md).

### Sharing a worker across guest pools

To bound concurrent work on a small machine, run one process with `REGIONAL_WORKERS=1`, `REGIONAL_WORKER_ROUTES` as above and `REGIONAL_WORKER_POOLS` set to the path of a JSON file. Omit `REGIONAL_WORKER_POOL` and `REGIONAL_GUEST_CONFIG` for this process. The following bindings match the example routes.

```json
[
  {"pool":"data","guest_config":"/etc/regional/python.json"},
  {"pool":"frontend","guest_config":"/etc/regional/bun.json"},
  {"pool":"shell","guest_config":"/etc/regional/busybox.json"}
]
```

Provide one absolute guest configuration path per named pool. Each profile and tenant grant stays separate. All pools in this process must use the same workspace database or the same process-wide storage backend. They share a single scope-keyed artifact cache. Host-only pools still need a separate deployment. Administrative subcommands such as `import-workspace` continue to use a single `REGIONAL_GUEST_CONFIG`.

The shared scheduler selects an eligible object in the usual rotation before claiming its call. A queued call stays pending and cancellable without starting its attempt or alarm. The client’s deadline can still expire while queued. A slot also covers host tools and model calls. This limit applies to one process, so stop old pool workers first. Increasing `REGIONAL_WORKERS` allows multiple tenants to run in parallel. A single guest can still exceed the service memory limit.

## Model configuration

The default worker accepts external tool batches with `REGIONAL_MODEL=external`. Build the demo fixture with `--features scripted-model` and select `REGIONAL_MODEL=scripted`. Ordinary prompts receive a text response. The exact prompt `demo:file` writes and reads the logical file `demo.txt`. The exact prompt `demo:sandbox` requests a fixed offline guest command. The exact prompt `demo:approval` parks the run on a human approval. Send `{"op":"decide_approval","call_id":"<run>:2","approved":true}` through the server to continue it with a text reply, or false to end it. A tenant without a sandbox capability receives a terminal model reply explaining the disabled capability. The scripted model derives each reply from the durable transcript so a process restart can continue between calls.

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

Before claiming model work, the worker selects the provider by the object's tenant. A missing model grant blocks the call without a claim or provider request. Only an explicitly assigned worker can cancel for that missing grant. The driver also applies 90 seconds per external call. Model timeouts can leave ambiguous outcomes.

Create the configured pause file to stop admitting turns. Delete it to resume. SIGINT and SIGTERM stop new admissions and drain admitted turns. A free slot can accept another tenant while slower turns are still running. Individual synchronous provider requests can extend shutdown beyond a call deadline.

Discovery scans the owner's ready index when a turn releases its slot and at least every 500 ms. A local SQLite worker on Linux or macOS also scans shortly after the authority's WAL changes. A remote worker holds a 2-second [ready-changes](../server/README.md#internal-worker-api) request and scans when the owner's generation moves. Owners that predate this route leave the worker on periodic scans. Wakeups are hints only. Every admission still reads the ready index, and the periodic scan covers missed hints, local alarms and other workers' completions.

To use the regional object store, build the worker with the `s3` feature, set `REGIONAL_BACKEND=s3`, and supply the same `REGIONAL_S3_BUCKET`, `REGIONAL_S3_PREFIX` and provider credentials as the server. `REGIONAL_CACHE_DIR` selects the disposable local object cache. The SQLite default is `authority.sqlite`.

A local-mode worker can open a log backend directly with `--features log` for SQLite epochs or `--features log,s3` for S3 epochs. Each switch between independent runtime owners requires a new epoch and recovery. Use remote mode for a server and companion sharing log-backed agents. The [server storage guide](../server/README.md#storage-backends) lists the owning server's replica and epoch settings.

## Offline guest and external agents

For the Node SDK host, set `REGIONAL_GUEST_CONFIG` to a JSON file containing an absolute Node executable path (`node`), the deployed `guest-shell` directory (`package_dir`) and the authorized `tenants` array. This selects the offline workspace executor for those tenants. `REGIONAL_MODEL=external` lets external clients drive the tools with their own model. The [external agent guide](../../integrations/mcp/README.md) includes the deployment commands and MCP configuration.

Set `"disable_jit": true` in that file to pass `--no-jit` to the guest runner for all configured tenants. Deploy the updated runner before enabling this option. It reduces host memory for short commands at the cost of slower CPU-intensive guest programs. Omit the field or set it to `false` to keep the default JIT. [Memory measurements](../../qualification/unkernel/README.md#host-memory-per-guest)

An experimental alternative bundles V8, Unkernel and the runner in a single Rust executable. Supply `embedded_v8` instead of both `node` and `package_dir`. The worker rejects mixed or unknown settings. Both hosts support `disable_jit`.

```json
{"embedded_v8":"/opt/regional/bin/regional-embedded-guest","tenants":["demo"]}
```

Use a trusted, immutable absolute executable path. The [build and qualification guide](../../guests/embedded/README.md) describes the tested host and limitations. The worker still starts one killable process per command and clears its environment. The embedded option fingerprints the binary and JIT setting. Switching hosts changes the execution identity. Existing Node configurations continue to select Node.

For a mounted workspace, set one deployment-owned `execution_profile` in the guest configuration. The [shared profile definitions](../profiles/src/lib.rs) determine which image and entrypoints the guest can use. For example, a Bun worker uses the following settings with its configured artifact store.

```json
{
  "embedded_v8": "/opt/regional/bin/regional-embedded-guest",
  "tenants": ["demo"],
  "execution_profile": {"name": "bun", "directory": "/opt/regional/bun"}
}
```

Node, Python and Bun use built-in image pins. Chromium requires the operator to supply a trusted `runtime` pin with the image size and SHA-256 digest. See [preparing the browser profile](../../guests/embedded/README.md#chromium-profile) for the packaging and qualification steps. Existing installations can use the following equivalent settings.

For the [experimental offline Node project](../../qualification/unkernel/durable-node.md), add `"node_toolchain": "/opt/regional/node"` to an embedded worker with workspace storage. This selects the 192 MiB Debian guest for all its granted tenants and requires a mounted tree. Keep the pinned `node` and `debian.erofs` files in a trusted, immutable directory. Prepare project dependencies separately in the workspace.

For the [experimental offline Python project](../../qualification/unkernel/durable-python.md), set `"python_toolchain": "/opt/regional/python"` on an embedded worker with workspace storage. Install the verified `python.img` and `debian.erofs` together in that immutable directory. This profile runs `python3` inside a 128 MiB Debian guest. The fixture loads a locked wheel from the project's tenant layer. The guest has no online installer. Use `python3 -B` to avoid writing bytecode into the project.

For the [experimental offline Bun project](../../qualification/unkernel/durable-bun.md), use `"bun_toolchain": "/opt/regional/bun"` with embedded V8 and workspace storage. Supply the verified Linux arm64 `bun` and `debian.erofs` in that immutable directory. Bun runs inside a 192 MiB guest. Prepare locked dependencies as a separate project layer.

Choose one profile per guest configuration. Omit all toolchain options for BusyBox. The small BusyBox host memory budgets below are insufficient for these developer profiles.

Deploy a matching worker and guest together. The worker verifies both images before the first launch and retains their block digests. Each attempt opens its own files. The worker verifies each requested 128 KiB block before sending it over the private pipe. The guest keeps up to 2 MiB per image and exits after one command. A failed image read discards the private workspace changes. See the [measurements and limits](../../qualification/unkernel/node-startup.md). For the eager control or rollback, set `"eager_node_images": true` alongside `node_toolchain` to load and verify both full buffers in every child. Drain active attempts before changing mode or binary. Both affect retry identity.

On Unix the supervisor applies a 30-second CPU limit to each guest. CPU time includes compiler and helper threads, so it can run out before the 30-second wall deadline. An explicit `SIGXCPU` discards private writes and returns exit 125 with `guest CPU limit exceeded`. An ambiguous interruption such as `SIGKILL` keeps the attempt open for worker-loss recovery. Operator logs include the exit status or signal and elapsed time.

For memory-sensitive embedded deployments, set `"wasm_baseline_only": true`. The worker passes `--wasm-baseline-only` to the embedded binary. This selects V8’s Liftoff compiler, favors smaller allocations and limits the young generation’s semi-space to 1 MiB. Guest RAM stays at the profile's setting (64 MiB for BusyBox). Leave `disable_jit` off to keep the guest arm64 translator enabled. The default tiered compiler is faster on sustained CPU work. Both settings participate in the offline execution fingerprint, so drain active attempts before switching. See the [mounted measurements](../../guests/embedded/README.md#mounted-workspace-memory).

For the Node SDK host, the worker fingerprints the installed Node executable, guest modules, bundled kernel and JIT setting once at startup. Install the locked npm package and keep those paths immutable while the worker runs. Drain in-flight work before changing the guest deployment. Upgrade all object readers before starting these workers. An offline claim raises the object’s storage format to at least 8.

The first interrupted attempt becomes eligible for one retry when its 35-second alarm fires. A local worker delivers agent alarms during discovery. In remote mode the server runs the scheduler. Synchronize worker and server clocks within four seconds. The [recovery drill](../../ops/demo/README.md#offline-guest-recovery) tests both SQLite and replicated-log ownership.

Workers without the pinned image or required tree storage leave the retry pending. There is no timer on this wait. Restore a matching worker or cancel the run through the client API. A matching assigned worker can enforce grant revocation, and a matching authorized worker can enforce an exhausted budget. Either denial on a pending retry records exit 125 and cancels the remaining run. A second expiry has the same effect.

### macOS guest isolation

For local qualification, use the embedded runner with a macOS sandbox and a per-child resident memory budget. Example guest configuration for the low-memory profile

```json
{
  "embedded_v8": "/opt/regional/bin/regional-embedded-guest",
  "workspace_db": "/var/lib/regional/artifacts.sqlite",
  "tenants": ["demo"],
  "wasm_baseline_only": true,
  "macos_isolation": {"rss_limit_mib": 128}
}
```

The runner initializes its trusted runtime, enters the macOS `pure-computation` profile, then reads its first command. It exits on sandbox setup failure. The worker rejects this setting on other platforms. Node configurations reject the setting as well. Both the profile and its positive integer budget participate in the execution fingerprint. Drain active attempts before changing them.

The worker polls the child’s resident size about every 20 ms. A sample above budget terminates the child, discards the overlay and returns exit 125. A missing sample for a live child also fails closed. Scheduling and owner calls can delay checks, and brief spikes can escape observation. Budget separately for the worker, cache, owner and other children. The existing CPU and wall deadlines still apply.

Apple has deprecated this sandbox API. Treat this as a local development option. See the [isolation drill](../../guests/embedded/README.md#macos-isolation-and-concurrency) for tested operations and deployment limits.

### Linux guest isolation

See the [Node, Python and Bun budget tests](../../qualification/unkernel/linux-toolchains.md) and [concurrent tenant drill](../../qualification/unkernel/linux-neighbors.md) before choosing limits. The 128 MiB shell example below exhausted memory on all three developer fixtures in the Ubuntu arm64 experiment. Use [shared queue routing](#shared-queue-routing) for different profiles.

For an embedded worker on Linux, set `linux_isolation` in the file named by `REGIONAL_GUEST_CONFIG`. The following example budgets one CPU and 128 MiB per command.

```json
{
  "embedded_v8": "/opt/regional/bin/regional-embedded-guest",
  "workspace_db": "/var/lib/regional/artifacts.sqlite",
  "tenants": ["demo"],
  "wasm_baseline_only": true,
  "linux_isolation": {
    "cgroup_root": "/sys/fs/cgroup/regional",
    "memory_mib": 128,
    "pids_max": 32,
    "cpu_percent": 100
  }
}
```

Use a dedicated [cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html) subtree delegated to the unprivileged worker account. Place the worker in a child such as `supervisor`, leave the root empty and enable `cpu`, `memory` and `pids` in the root’s `cgroup.subtree_control`. The worker needs permission to create children, write their controls and move its child processes into them. Keep that delegation private to trusted supervisors. The [Linux drill](../../guests/embedded/README.md#linux-isolation) demonstrates setup in a disposable systemd scope.

Each command reserves one of 64 reusable guest cgroups before launch. The worker sets a hard memory budget, disables swap and counts threads toward the task limit. CPU quota uses a 100 ms period with 100 percent equal to one core. The kernel charges memory to cgroups, so these figures can differ from process RSS. Budget separately for the worker, cache, owner and concurrent guests.

The child joins its group before exec, drops inherited worker descriptors and receives SIGKILL if its worker thread dies. After trusted V8 initialization the runner applies a [seccomp filter](https://docs.kernel.org/userspace-api/seccomp_filter.html) across all threads before reading input. The host denies opening files, creating sockets and starting processes. Workspace I/O continues over the existing pipes.

Use an immutable, matching worker and runner. The policy and all three positive limits enter the execution fingerprint. The cgroup path can vary between machines. Drain active calls before changing limits. A missing controller or invalid root fails startup. A failed reservation, detected guest OOM kill or denied task creation returns exit 125 and discards private edits. Setup errors never trigger an unrestricted fallback. Omitting the setting retains the existing execution path.

### Native Linux guest

The [native guest](../native-guest/README.md) replaces the emulated machine with a kernel sandbox. It uses far less CPU per command and shares the host kernel. Set `native_linux` with either `busybox` or a `toolchain` root instead of `embedded_v8`. It supports `workspace_db` and `linux_isolation`, and rejects preboot and browser previews.

### One database writer

A worker given `REGIONAL_DB` writes to the same SQLite file as the server. Under load the two processes wait on each other's lock. Set `REGIONAL_RUNTIME_URL` and `REGIONAL_WORKER_TOKEN` instead, even on one machine, so the server commits everything and can group concurrent saves. On a 4-core VM with 16 busy tenants this raised throughput from 75 to 106 commands per second.

### Several agents for one tenant

A tenant has one running turn per worker process by default, so its agents take turns. Set `REGIONAL_TENANT_WORKERS`, up to `REGIONAL_WORKERS`, to let them run together. Every waiting tenant is still offered a slot before one tenant gets another. Long commands hold their slot until they finish, so leave room for other tenants. One agent still runs one command at a time.

### Single-use BusyBox preboot

Set `preboot_idle_ms` from 1 to 10,000 on an embedded BusyBox configuration to keep one booted guest ready after a command. The worker rejects it with the Node SDK host, a developer toolchain or a non-Unix host.

```json
{
  "embedded_v8": "/opt/regional/bin/regional-embedded-guest",
  "workspace_db": "/var/lib/regional/artifacts.sqlite",
  "tenants": ["demo"],
  "preboot_idle_ms": 2000,
  "macos_isolation": {"rss_limit_mib": 128}
}
```

A completed command with this configuration records demand. Once every slot is free, the scheduler starts one runner with `--preboot`. The runner enters its isolation, boots Linux, writes `{"ready":true}` and waits without workspace access. The next admitted turn takes the guest if it uses the same configuration and mount mode, then sends the ordinary request over the existing pipe. Any other admission reaps the spare before launching its own guest. A spare can serve any tenant in that configuration. Each guest still serves exactly one command and exits.

The window starts when the command completes and includes boot. The worker discards a spare that misses the window, takes more than five seconds to become ready, exits, writes anything besides the greeting or exceeds its RSS budget. Creating the pause file and shutdown also reap it. Expiry starts no replacement, so an idle worker holds no guest and the first request after a quiet period starts cold. If the spare is not ready at admission, the worker reaps it and launches cold.

Unless `wasm_baseline_only` is set explicitly, preboot selects baseline Wasm. A waiting spare holds memory with no request to serve. It held 98 MiB RSS in the [preboot drill](../../qualification/unkernel/preboot.md), which measured a median end-to-end edit of 104 ms against 421 ms cold through local SQLite. Budget it like an active guest. Turning preboot on or off changes the execution fingerprint, so drain active attempts first. With `REGIONAL_WORKSPACE_METRICS=1` the worker logs `workspace preboot` followed by `started`, `ready`, `hit`, `miss` or `discarded`. The drill used macOS isolation. Qualify Linux cgroup isolation and the deployment's memory budget before enabling it there.

### Durable workspaces

Use the [embedded build](../../guests/embedded/README.md#build-and-exercise). For independent machines follow the [shared S3 configuration and SQLite migration guide](../../docs/workspace-s3.md). For local storage add an absolute `workspace_db` path to the guest configuration. All workers serving these agents need access to the same artifact database. Store it outside the checkout, separately from the owner database.

```json
{"embedded_v8":"/opt/regional/bin/regional-embedded-guest","workspace_db":"/var/lib/regional/artifacts.sqlite","tenants":["demo"]}
```

With the same owner settings and `REGIONAL_GUEST_CONFIG` as the worker, choose one import per agent. The first example migrates the existing inline files. The second imports a trusted, quiescent directory into an empty agent. Both require an idle agent and permanently upgrade it to storage format 9. Other agents keep their inline files.

```sh
regional-worker import-workspace agent/demo/existing
regional-worker import-workspace agent/demo/new /srv/checkout
```

To share a dependency directory within a tenant, run `regional-worker import-layer demo /srv/dependencies`. Use the returned `digest` in place of `DIGEST` below. Each `--layer` adds one top-level directory. The checkout must leave that name free. A write under the mounted directory creates private artifacts for that agent.

```sh
regional-worker import-workspace agent/demo/one /srv/source --layer vendor DIGEST
regional-worker import-workspace agent/demo/two /srv/source --layer vendor DIGEST
```

Shell commands use the lazy mount at `/work`. Native tools use the same published tree with the existing text and path validation. Native reads and edits support 4 KiB UTF-8 files. Native listing returns at most 1,024 paths in a 32 KiB result. Use the shell for binary files and larger directories. The limit is 8 MiB per file and 64 MiB of resident file data per attempt. A read of a chunked file counts only the parts loaded into that attempt. Directories hold at most 4,096 entries. Imports and attempts have a 65,536-node limit. Paths are bounded to 512 bytes with UTF-8 names. Symlinks must be relative and exclude empty, dot and parent components.

#### Repository archives

Use the [authenticated workspace API](../../docs/workspace-api.md) for repository archives, file transfers, diffs, checkpoints and forks. Configure the owner and workers with the same artifact backend. The trusted client streams the archive to the owner. New bulk tools in agent runs are rejected. The worker still understands previously recorded calls and never fetches signed archive URLs.

New files larger than 256 KiB use an immutable chunk manifest. The mount, HTTP ranges and native binary reads load only the intersecting chunks. In-place writes detach touched chunks from the cache. Staging reuses the other digests, including parts shared with a dependency layer or fork. A full replacement writes a fresh file. Small files and legacy single blobs still load as a unit. Archive staging periodically releases file bodies so a repository can exceed the resident limit.

Set `REGIONAL_WORKSPACE_METRICS=1` to inspect a call. `bytes_read` counts file data loaded into the attempt, including cache hits. `bytes_fetched` counts verified artifact bodies loaded on cache misses, including manifests. `bytes_staged` counts data submitted for storage, `bytes_rechecked` counts existing bodies read back to verify duplicates and `bytes_stored` counts new logical artifact bytes. See the [mounted edit measurements](../../qualification/unkernel/workspace-chunks.md).

The worker checks SHA-256 digests on storage reads and caches up to 16 MiB or 4,096 immutable artifacts per process. Each agent and each tenant layer pool has a separate quota of 2 GiB and 250,000 artifacts, including old versions and unpublished stages. Allow space for history. [Offline compaction](../../ops/README.md#tree-workspaces) can reclaim unreachable artifacts in a new SQLite backup pair.

The owner persists the digest and generation. With local artifact storage the separate SQLite database holds the file data even with replicated-log ownership. For a cold move, stop writers, back up both stores, restore the matching artifact database and configure the replacement worker before resuming. An owner-only backup omits file contents. See the [workspace drill](../../ops/demo/README.md#durable-workspace-drill).

## Abandoned calls

Before upgrading from a worker that dispatched remote commands, drain outstanding commands and reconcile pending cleanup with the original deployment. The native worker preserves historical ledger evidence and executes commands exclusively in offline guests.

For an offline call with an `offline` record, check alarm delivery and allow automatic recovery. For other calls, inspect the call ledger and establish that its dispatcher has stopped. Coordinate all workers before intervening. For a stranded started call, run the following command with the same runtime configuration as the worker. This example uses a local authority. The operator and reason are recorded on the call.

```sh
REGIONAL_DB=/absolute/path/regional.sqlite regional-worker mark-unknown agent/acme/example run:1 ops 'Dispatcher stopped; provider outcome unconfirmed'
```

Inspect the saved provider identity, command handle and logs if available, then use the server’s authenticated operator resolution endpoint to record the verified outcome. A worker never converts another worker’s started call to unknown during discovery.

Run the local integration suite with `cargo test --manifest-path crates/worker/Cargo.toml --all-features`.

## Native GitHub tools

Build the worker with `--features github` to enable this integration. A worker can read a small UTF-8 file on the configured base branch, inspect checks for a commit SHA, create a run branch, commit one text file to that branch, and open a pull request. It calls GitHub's REST API directly. Both model-driven agents and external tool batches can use these operations with the sandbox disabled.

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
cargo test --locked -p regional-worker --features github model_workflow_recovers_existing_pr_after_reopen_without_a_sandbox
```
