# Run a job against a workspace revision

A client supplies the name and SHA-256 of a retained workspace revision, a command, a queue and a stable job ID. The owner authorizes both objects, prepares a private fork and records one offline execution. A worker boots a disposable Linux guest and publishes the result with the new root. The caller can disconnect, resume by ID and read artifacts without granting the worker access to a client machine.

Use this for an offline command on an operator-provisioned machine. Use [project verification](project-verification.md) for frozen installs, build evidence and static browser checks. Applications may combine both interfaces. The [TypeScript SDK](../sdk/typescript/README.md) works without a model, an application server or a hosting account.

## Exercise the complete path

Build the [embedded guest](../guests/embedded/README.md) first. From the repository root with Node 24 and Python 3.11 or later, run

```sh
cargo build --locked --release -p regional-worker -p regional-server -p regional-replica \
  --features regional-server/log,regional-worker/log
npm ci --ignore-scripts --prefix sdk/typescript
python3 -B qualification/unkernel/jobs.py --backend sqlite --sdk
python3 -B qualification/unkernel/jobs.py --backend log --sdk
```

The [local drill](../qualification/unkernel/jobs.md) creates a source tree, an owner and an HTTP worker in a temporary directory. It generates its own credentials and uses loopback. The [recovery drill](../qualification/unkernel/jobs-recovery.md) kills both processes during a job, advances the source and delivers a delayed result while the replacement attempt is running.

## Provision a queue

1. Configure a [worker](../crates/worker/README.md) with the embedded guest, tenant grant and [artifact store](workspace-s3.md). The owner and worker need the same authority and artifact contents. Use a local SQLite pair on one machine, or qualify shared artifact storage before separating hosts. Give the worker its own service identity. Keep the worker API on a trusted private network.
2. Use the worker's configured authority and guest configuration to initialize a source and an empty queue. In this example the tenant is `acme`. Review the source tree before importing. Every file in the selected revision will be readable by the command, including any secrets committed to it.
   ```sh
   regional-worker import-workspace agent/acme/project /srv/reviewed/project
   regional-worker import-workspace agent/acme/job.compute
   ```
3. Configure the owner with workspace storage and the queue definition. Each name is 1–60 ASCII letters, numbers, underscores or hyphens. Set a unique name for each execution slot. The default is no queues.
   ```sh
   export REGIONAL_JOB_QUEUES='[{"tenant":"acme","name":"compute","profile":"busybox","queue_timeout_seconds":60}]'
   ```
4. Give the client a tenant bearer credential with `external_tools: true`. If using fixed grants, include both `{"kind":"agent","name":"project"}` and `{"kind":"agent","name":"job.compute"}` for `acme`. Grants are tenant-wide. Use different tenants for mutually untrusted clients. Keep ordinary workspace access and job submission behind your application identity checks.
5. A worker with one matching guest can serve the tenant directly. For [multiple pools](../crates/worker/README.md#shared-queue-routing), route the physical name `job.compute` to the selected profile. The public queue name is `compute`. The dot makes the physical workspace unreachable through ordinary client APIs, even if the queue is removed later. Removing a queue hides its API and leaves the durable state intact. Drain or cancel work before changing routes, grants or images.

A queue accepts one outstanding job. Another ID gets retryable HTTP 409 `queue_busy`. Apply backoff or use another provisioned queue. Use a single active ingress owner per queue. The local submission lock serializes competing submissions there. The durable root comparison fences stale admissions across owners. Owner failover requires fencing the previous ingress. A queue is bounded and has no multi-item waiting list.

## Submit and inspect

After installing the SDK dependencies above, use the Promise client from the repository or see the [Effect example](../sdk/typescript/README.md) for service injection and fiber cancellation.

```ts
import { Client } from './sdk/typescript/src/index.ts';

const client = new Client({ baseUrl: process.env.RO_URL!, token: process.env.RO_TOKEN! });
const input = await client.workspace('project').snapshot();
const queue = client.queue('compute');
const job = queue.prepare({
  workspace: input,
  profile: 'busybox',
  command: 'mkdir -p out && sort names.txt > out/sorted.txt',
});
console.log(job.id); // Persist ID and request before submitting in a durable client.
await job.submit();
const done = await job.wait({ timeoutMs: 120_000 });
if (done.status === 'succeeded' && done.output) {
  console.log(await job.text('out/sorted.txt'));
} else {
  console.log(done.status, done.result);
}
```

| HTTP operation | Contract |
| --- | --- |
| `GET /v1/workspaces/{name}` | Current root, generation, versions and empty flag. |
| `GET /v1/workspaces/{name}/files?head=…&path=…` | Immutable read at a retained head. Check `X-Workspace-Root` and `X-File-Size`. |
| `PUT /v1/workspaces/{name}/files?id=…&base=…&generation=…&path=…` | Binary content up to 8 MiB. Retry the exact operation while its receipt and base are retained. |
| `GET /v1/jobs/{queue}` | Profile, offline policy, image pin, wait deadline, guest memory, time and byte limits, and advisory [worker health](../crates/worker/README.md#worker-health). |
| `POST /v1/jobs/{queue}/{id}` | JSON with `workspace`, `head`, `profile`, `command` and optional `image_digest`, `network` and `writable`. Returns the current report. |
| `GET /v1/jobs/{queue}/{id}` | Rechecks grants and returns status, attempt, execution image, source freshness, output and result. |
| `DELETE /v1/jobs/{queue}/{id}` | Cancels outstanding work. A completed job retains its result. |
| `GET /v1/jobs/{queue}/{id}/files?path=…` | Reads only that job's published output. Supports a single byte range. The client cannot select a different output root. |

Workspace names and operation IDs use the same alphabet as queues and allow 1–64 characters. A head or image pin is 64 lowercase hexadecimal characters. The operator can set `image_digest` on a queue. A client pin must agree with it. Execution image identity includes the guest binary and its execution settings. Only matching workers can claim the job. Use `busybox`, `bun`, `node` or `python` and provide the corresponding worker image. Chromium uses the dedicated evidence protocol. The only supported modes are `network: "none"` and `writable: "fork"`. Unsupported modes and profiles return HTTP 422. Invalid input returns 400.

## Failure and recovery

- Repeating an ID with the same normalized request returns the current report, even after a source edit. Conflicting reuse returns 409. Save the complete request with its ID before sending it. After losing a response, inspect the job before deciding whether to resubmit.
- A new submission accepts a current, recent, imported or checkpointed head. An unretained head returns 409. Reading a digest does not extend retention. Create a named [checkpoint](workspace-api.md) when a source must survive repeated edits.
- `queued` waits for a matching guest. Each wait lasts 1–3,600 seconds, default 60. A durable alarm ends an unclaimed job as `expired`. Worker health can be unknown, busy or unavailable. No alternate executor is selected. Keep worker clocks synchronized with the owner.
- `running` has a durable 35-second attempt lease. A lost worker may cause one retry on the same image and base. The command may run twice. Only one result can commit. Cancellation fences publication immediately and the worker stops the guest on observation.
- `succeeded` and `failed` describe the pinned execution. `result` contains `ok`, `exit_code` and at most 4,096 bytes of combined text. Failed commands can publish diagnostic files. `cancelled` and `expired` never supply output. Always check `source_current` before presenting a success as validation of the latest contents. It compares content digests.
- Each queue retains up to 32 detailed runs and up to 4,096 older run summaries. The default runtime keeps 4,096 event receipts per object. A job may use several events. Retained roots include up to 64 recent distinct roots. A missing receipt yields 404. Archived details or an evicted output can yield 410. A report whose files aged out has `output: null`. Export any long-lived evidence separately. Rotate queues before the run archive or storage quota fills. Never recycle an old job ID.

Upgrade the owner, workers and backup tooling together. The first admitted job raises its private object to storage format 11. Older owners refuse that record. Other workspaces keep their existing format. Back up both databases before rollout and use [verified recovery](portable-storage.md) when moving an installation.
