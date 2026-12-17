import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Cause, Effect, Exit, Fiber } from 'effect';
import { TestClock } from 'effect/testing';
import { Client, RegionalObjects, RegionalObjectsError, type Job } from '../src/effect.ts';

const owner = { baseUrl: 'https://owner.example', token: 'secret' };
const head = 'a'.repeat(64);
const output = { digest: 'b'.repeat(64), generation: 2 };
const queued: Job = {
  id: 'job1', queue: 'compute', workspace: 'project', head, profile: 'busybox',
  status: 'queued', attempt: 0, image_digest: null, source_current: true, output: null, result: null,
};

test('a provided client prepares lazily, resumes by ID and verifies the pinned artifact', async () => {
  const calls: string[] = [];
  const layer = RegionalObjects.layer({
    ...owner,
    fetch: async (url, init) => {
      calls.push(`${init.method} ${new URL(url).pathname}`);
      if (url.endsWith('/workspaces/project')) {
        return Response.json({ workspace: { digest: head, generation: 1 }, empty: false, versions: null });
      }
      if (init.method === 'POST') return Response.json(queued);
      if (url.endsWith('/files?path=report')) {
        return new Response('ok', { headers: { 'x-workspace-root': output.digest, 'x-file-size': '2' } });
      }
      return Response.json({ ...queued, status: 'succeeded', output, result: { ok: true, exit_code: 0, text: '' } });
    },
  });
  const program = Effect.gen(function* () {
    const client = yield* RegionalObjects;
    const queue = client.queue('compute');
    const snap = yield* client.workspace('project').snapshot();
    const prepared = yield* queue.prepare({ id: 'job1', workspace: snap, profile: 'busybox', command: 'echo -n ok > report' });
    const submit = prepared.submit();
    assert.equal(prepared.request?.head, head);
    assert.deepEqual(calls, ['GET /v1/workspaces/project']);
    yield* submit;
    const resumed = yield* queue.job(prepared.id);
    yield* resumed.wait();
    return yield* resumed.text('report');
  });
  assert.equal(await Effect.runPromise(Effect.provide(program, layer)), 'ok');
  assert.deepEqual(calls.slice(1), [
    'POST /v1/jobs/compute/job1', 'GET /v1/jobs/compute/job1', 'GET /v1/jobs/compute/job1/files',
  ]);
});

test('workspace and queue selectors chain directly into lazy operations', async () => {
  const calls: string[] = [];
  const client = Effect.runSync(Client.make({
    ...owner,
    fetch: async (url, init) => {
      calls.push(`${init.method} ${new URL(url).pathname}`);
      if (init.method === 'GET') {
        return Response.json({ workspace: { digest: head, generation: 1 }, empty: false, versions: null });
      }
      return Response.json(queued);
    },
  }));
  const snapshot = client.workspace('project').snapshot();
  assert.deepEqual(calls, []);
  const workspace = await Effect.runPromise(snapshot);
  const submit = client.queue('compute').submit({ workspace, id: 'job1', profile: 'busybox', command: 'true' });
  assert.deepEqual(calls, ['GET /v1/workspaces/project']);
  assert.equal((await Effect.runPromise(submit)).last?.status, 'queued');
  assert.deepEqual(calls, ['GET /v1/workspaces/project', 'POST /v1/jobs/compute/job1']);
});

test('invalid selectors fail in the typed channel before dispatch, including local job operations', async () => {
  let calls = 0;
  const client = Effect.runSync(Client.make({
    ...owner,
    fetch: async () => { calls++; return Response.json({}); },
  }));
  const workspace = client.workspace('../other');
  const queue = client.queue('q'.repeat(61));
  const input = { workspace: 'project', head, profile: 'busybox', command: 'true' };
  const operations: Effect.Effect<unknown, RegionalObjectsError>[] = [
    workspace.snapshot(), workspace.read('a', head), workspace.write('a', 'ok', { base: head, generation: 1 }),
    queue.info(), queue.prepare(input), queue.submit(input), queue.job('job1'),
  ];
  for (const operation of operations) {
    const error = await Effect.runPromise(Effect.flip(operation));
    assert.ok(error instanceof RegionalObjectsError);
    assert.equal(error.code, 'invalid_argument');
  }
  assert.equal(calls, 0);
});

test('configuration, local validation and malformed responses use the typed error channel', async () => {
  const invalid = Effect.runSync(Effect.flip(Client.make({ ...owner, token: '' })));
  assert.ok(invalid instanceof RegionalObjectsError);
  assert.equal(invalid.kind, 'invalid');
  let calls = 0;
  const client = Effect.runSync(Client.make({
    ...owner,
    fetch: async () => {
      calls++;
      return Response.json({ workspace: output, empty: false, versions: { recent: ['bad'], checkpoints: {}, origin: null } });
    },
  }));
  const ws = client.workspace('project');
  const bad = ws.read('../escape', head).pipe(Effect.catchTag('RegionalObjectsError', e => Effect.succeed(e.code)));
  assert.equal(await Effect.runPromise(bad), 'invalid_argument');
  assert.equal(calls, 0);
  assert.equal((await Effect.runPromise(Effect.flip(ws.snapshot()))).kind, 'protocol');
  assert.equal(calls, 1);
});

test('request timeouts interrupt fetch and retry the same write on the Effect clock', async () => {
  const calls: Array<{ url: string; init: RequestInit }> = [];
  const program = Effect.gen(function* () {
    const client = yield* Client.make({
      ...owner, requestTimeoutMs: 1000, retryDelayMs: 2000, retries: 1,
      fetch: async (url, init) => {
        calls.push({ url, init });
        if (calls.length === 1) return new Promise<Response>(() => {});
        return Response.json({ accepted: true, workspace: output });
      },
    });
    const ws = client.workspace('project');
    const fiber = yield* Effect.forkChild(ws.write('report', 'ok', { base: head, generation: 1 }));
    yield* TestClock.adjust(1000);
    assert.equal(calls[0]?.init.signal?.aborted, true);
    yield* TestClock.adjust(1999);
    assert.equal(calls.length, 1);
    yield* TestClock.adjust(1);
    const result = yield* Fiber.join(fiber);
    assert.equal(calls.length, 2);
    assert.equal(calls[0]!.url, calls[1]!.url);
    assert.equal(new URL(calls[1]!.url).searchParams.get('id'), result.id);
    assert.deepEqual(calls[0]!.init.body, calls[1]!.init.body);
  });
  await Effect.runPromise(Effect.provide(program, TestClock.layer()));
});

test('interrupting a wait aborts the active poll and only cancels remotely when requested', async () => {
  for (const cancelOnExit of [false, true]) {
    const started = Promise.withResolvers<AbortSignal>();
    const calls: string[] = [];
    const client = Effect.runSync(Client.make({
      ...owner,
      fetch: async (_, init) => {
        calls.push(init.method!);
        if (init.method === 'DELETE') {
          assert.equal(init.signal?.aborted, false);
          return Response.json({ ...queued, status: 'cancelled' });
        }
        started.resolve(init.signal!);
        return new Promise<Response>(() => {});
      },
    }));
    const queue = client.queue('compute');
    const handle = Effect.runSync(queue.job('job1'));
    const fiber = Effect.runFork(handle.wait({ cancelOnExit }));
    const signal = await started.promise;
    await Effect.runPromise(Fiber.interrupt(fiber));
    const exit = await Effect.runPromise(Fiber.await(fiber));
    assert.ok(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause));
    assert.equal(signal.aborted, true);
    assert.deepEqual(calls, cancelOnExit ? ['GET', 'DELETE'] : ['GET']);
  }
});
