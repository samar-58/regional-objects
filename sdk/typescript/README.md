# Regional Objects TypeScript SDK

Dependency-free client for the Regional Objects owner HTTP API. Requires Node 24+ with built-in type stripping, `fetch`, `AbortSignal` and `crypto.randomUUID`. See the [owner setup and live drill](../../docs/jobs.md).

```ts
import { Client } from './src/index.ts';

const ro = new Client({ baseUrl: 'https://objects.example.com', token });
let snap = await ro.workspace('demo').snapshot();      // pins {digest, generation}
snap = await snap.write('input.txt', 'data');           // PUT with base/generation; returns new snapshot
const queue = ro.queue('default');
const { profile } = await queue.info();
const job = queue.prepare({ workspace: snap, command: 'mkdir -p out && sort input.txt > out/report.txt', profile });
save(job.id, job.request); // Persist the complete request before submission.
await job.submit();
const done = await job.wait({ timeoutMs: 600_000, cancelOnExit: true });
if (done.output) {
  const report = await job.text('out/report.txt');
}
```

## Resuming a job

Use `queue.job(id).wait()` to resume an admitted job after a restart. If submission was interrupted and the owner has no job under that ID, submit the exact saved request with `queue.prepare({ ...request, id }).submit()`. You can omit `profile` when preparing a job. The handle then resolves the queue profile on first submission, so persist it explicitly as shown above if you need the full request before sending.

HTTP errors expose `kind`, `code`, `status`, `retryable` and any rejection `receipt`. A job or write error also carries the operation `id` when known. A wait deadline covers polling, active requests and retry delays. On timeout the error includes the last observed `job` and any outstanding poll failure as `cause`. With `cancelOnExit`, the SDK starts a best-effort cancellation without waiting for the cancellation request to complete.

## API constraints

- Queue names contain 1–60 characters from `[A-Za-z0-9_-]`. The owner reserves the internal `job.` prefix. Use the bare queue name. Workspace names, job IDs and write IDs use the same character set with 1–64 characters.
- A snapshot pins its own head. With a workspace name, supply a 64-character lowercase SHA-256 digest as `head`. The optional `image_digest` uses the same format. Commands can use up to 4,096 UTF-8 bytes.
- Use relative paths of up to 512 UTF-8 bytes, with at most 255 bytes per component. Full-file reads check `X-Workspace-Root`, `X-File-Size` and the 8 MiB limit. A completed job can outlive its retained files, in which case `output` is null.
- Requests use bearer authentication and reject redirects. Plain HTTP requires loopback or an explicit `allowInsecureHttp` override.
- Transport interruptions, including failures while reading a response, are retried twice by default. The owner's `retryable` flag takes precedence. Without a flag, HTTP 429 and 5xx responses are retried. Writes and submissions reuse their operation ID and body.

```sh
npm test            # node:test with mocked fetch
npm run typecheck   # needs a tsc on PATH
RO_URL=... RO_TOKEN=... RO_WORKSPACE=demo RO_QUEUE=default npm run smoke
```
