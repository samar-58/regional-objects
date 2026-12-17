# Regional Objects TypeScript SDK

Use the [owner API](../../docs/jobs.md) to pin a workspace, write files, run offline jobs and read their artifacts. The SDK requires Node 24 or later and uses Effect 4. From this directory, run `npm ci --ignore-scripts` before running the examples.

## Effect

The [smoke example](examples/smoke.ts) uses a `RegionalObjects` service. Supply the owner URL and bearer token once at the application boundary. For a standalone client, use `yield* Client.make(options)` from the same module.

```ts
import { Effect } from 'effect';
import { RegionalObjects } from './src/effect.ts';

const report = Effect.gen(function* () {
  const ro = yield* RegionalObjects;
  const base = yield* ro.workspace('demo').snapshot();
  const input = yield* base.write('input.txt', 'beta\nalpha\n');
  const job = yield* ro.queue('default').submit({
    workspace: input, command: 'sort input.txt > report.txt',
  });
  const done = yield* job.wait({ timeoutMs: 120_000, cancelOnExit: true });
  if (done.status === 'succeeded' && done.output) return yield* job.text('report.txt');
  return done.result?.text ?? done.status;
});

const owner = RegionalObjects.layer({ baseUrl: process.env.RO_URL!, token: process.env.RO_TOKEN! });
console.log(await Effect.runPromise(Effect.provide(report, owner)));
```

Select a workspace or queue directly. The first operation checks its name and returns a typed failure before any HTTP request if the name is invalid.

Operations are lazy. Each execution of `queue.submit(input)` or a write without an explicit ID creates a fresh operation. For durable submissions, use `const job = yield* queue.prepare(input)` with an explicit profile, save `job.id` and `job.request`, then run `yield* job.submit()`. Retry the same handle or supply a stable write ID and the original bytes, base and generation. After a restart, use `const job = yield* queue.job(id)` and `yield* job.wait()`.

Expected failures have type `RegionalObjectsError`. Use `Effect.catchTag('RegionalObjectsError', handler)` to recover. Interrupting a fiber aborts its fetch and stops retries and polling. A caller-supplied `AbortSignal` fails the operation with `kind === 'aborted'`. Remote work continues unless you call `job.cancel()` or set `cancelOnExit` on the wait. A nonzero command exit returns a failed job whose diagnostic files may still be available.

## Promise client

The original API runs the same Effect operations. Use `ro.effect` to share a configured client with Effect code.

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

### Resuming a job with Promises

Use `queue.job(id).wait()` to resume an admitted job after a restart. If submission was interrupted and the owner has no job under that ID, submit the exact saved request with `queue.prepare({ ...request, id }).submit()`. You can omit `profile` when preparing a job. The handle then resolves the queue profile on first submission, so persist it explicitly as shown above if you need the full request before sending.

## Errors and deadlines

HTTP errors expose `kind`, `code`, `status`, `retryable` and any rejection `receipt`. A job or write error also carries the operation `id` when known. A wait deadline covers polling, active requests and retry delays. On timeout the error includes the last observed `job` and any outstanding poll failure as `cause`. With `cancelOnExit`, the SDK starts a best-effort cancellation without waiting for the cancellation request to complete.

## API constraints

- Queue names contain 1–60 characters from `[A-Za-z0-9_-]`. The owner reserves the internal `job.` prefix. Use the bare queue name. Workspace names, job IDs and write IDs use the same character set with 1–64 characters.
- A snapshot pins its own head. With a workspace name, supply a 64-character lowercase SHA-256 digest as `head`. The optional `image_digest` uses the same format. Commands can use up to 4,096 UTF-8 bytes.
- Use relative paths of up to 512 UTF-8 bytes, with at most 255 bytes per component. Full-file reads check `X-Workspace-Root`, `X-File-Size` and the 8 MiB limit. A completed job can outlive its retained files, in which case `output` is null.
- Requests use bearer authentication and reject redirects. Plain HTTP requires loopback or an explicit `allowInsecureHttp` override.
- Transport interruptions, including failures while reading a response, are retried twice by default. The owner's `retryable` flag takes precedence. Without a flag, HTTP 429 and 5xx responses are retried. Writes and submissions reuse their operation ID and body.

## Build and test

```sh
npm ci --ignore-scripts
npm run typecheck
npm test
npm run build
RO_URL=... RO_TOKEN=... RO_WORKSPACE=demo RO_QUEUE=default npm run smoke
```

Run `npm pack` to build a private tarball containing JavaScript and declarations. Install that tarball in a consuming project and import `@regional-objects/sdk/effect` for Effect or `@regional-objects/sdk` for Promises. The [loopback drill](../../qualification/unkernel/jobs.md) exercises the Effect example against real owners and workers.
