import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Client, JobHandle, RegionalObjectsError, type Job, type QueueInfo } from '../src/index.ts';

const D1 = 'a'.repeat(64), D2 = 'b'.repeat(64), D3 = 'c'.repeat(64);
type Call = { method: string; url: URL; headers: Record<string, string>; body: unknown; redirect: unknown };
type Handler = (c: Call) => Response | Promise<Response>;

function mock(...handlers: Handler[]) {
  const calls: Call[] = [];
  const fetch = async (input: string, init: RequestInit) => {
    const c: Call = { method: init.method!, url: new URL(input), headers: init.headers as Record<string, string>, body: init.body, redirect: init.redirect };
    calls.push(c);
    const h = handlers.shift();
    if (!h) throw new Error(`unexpected ${c.method} ${c.url}`);
    return h(c);
  };
  const client = new Client({ baseUrl: 'https://ro.example', token: 'secret', fetch, retryDelayMs: 0 });
  return { client, calls };
}
const json = (v: unknown, status = 200) => () => Response.json(v, { status });
const queueInfo: QueueInfo = {
  profile: 'bun', network: 'none', writable: 'fork', image_digest: null,
  timeout_seconds: 20, memory_mib: 512, queue_timeout_seconds: 60, command_bytes: 4096, log_bytes: 4096,
  health: { status: 'unknown', worker_available: null, slots: null, running: null, queued: null, image_digest: null },
};
const file = (text: string, digest: string, size = new TextEncoder().encode(text).length, status = 200) =>
  () => new Response(text, { status, headers: { 'x-workspace-root': digest, 'x-file-size': String(size) } });
const job = (o: Partial<Job> = {}): Job => ({
  id: 'j1', queue: 'q', workspace: 'ws', head: D1, profile: 'default', status: 'queued', source_current: true,
  output: null, result: null, image_digest: null, attempt: 1, ...o,
});

test('rejects plaintext to non-loopback hosts', () => {
  assert.throws(() => new Client({ baseUrl: 'http://ro.example', token: 't' }), /loopback/);
  for (const u of ['http://127.0.0.1:8080', 'http://localhost', 'http://[::1]:1']) new Client({ baseUrl: u, token: 't' });
  new Client({ baseUrl: 'http://ro.internal', token: 't', allowInsecureHttp: true });
});

test('snapshot, verified read and chained write', async () => {
  const { client, calls } = mock(
    json({ workspace: { digest: D1, generation: 3 }, versions: null, empty: false }),
    file('hi', D1),
    json({ accepted: true, workspace: { digest: D2, generation: 4 } }),
  );
  const snap = await client.workspace('ws').snapshot();
  assert.equal(await snap.text('a/b.txt'), 'hi');
  const next = await snap.write('a/b.txt', 'new', { id: 'op1' });
  assert.deepEqual([next.digest, next.generation], [D2, 4]);

  assert.equal(calls[0]!.url.pathname, '/v1/workspaces/ws');
  assert.equal(calls[0]!.headers.authorization, 'Bearer secret');
  assert.equal(calls[0]!.redirect, 'manual');
  assert.equal(calls[1]!.url.search, `?head=${D1}&path=a%2Fb.txt`);
  const put = calls[2]!;
  assert.equal(put.method, 'PUT');
  assert.deepEqual(Object.fromEntries(put.url.searchParams), { id: 'op1', base: D1, generation: '3', path: 'a/b.txt' });
  assert.deepEqual(put.body, new TextEncoder().encode('new'));
});

test('read rejects mismatched workspace root', async () => {
  const { client } = mock(() => new Response('x', { headers: { 'x-workspace-root': D2 } }));
  await assert.rejects(client.workspace('ws').read('f', D1), { code: 'root_mismatch' });
});

test('redirects are rejected, not followed', async () => {
  const { client, calls } = mock(() => new Response(null, { status: 302, headers: { location: 'https://evil' } }));
  await assert.rejects(client.workspace('ws').get(), { code: 'redirect_rejected' });
  assert.equal(calls.length, 1);
});

test('HTTP errors map to RegionalObjectsError; stale write carries operation id', async () => {
  const { client } = mock(json({ error: 'stale_base', message: 'base moved', retryable: false }, 409));
  const err = await client.workspace('ws').write('f', 'x', { base: D1, generation: 1 }).catch((e) => e);
  assert.ok(err instanceof RegionalObjectsError);
  assert.deepEqual([err.kind, err.status, err.code, err.retryable], ['http', 409, 'stale_base', false]);
  assert.match(err.id!, /^[A-Za-z0-9_-]{1,64}$/);
  assert.doesNotMatch(err.message, /secret/);
});

test('invalid names and digests are rejected locally', () => {
  const { client } = mock();
  assert.throws(() => client.workspace('a/b'), { code: 'invalid_argument' });
  const maxQueue = client.queue('q'.repeat(60));
  assert.throws(() => client.queue('q'.repeat(61)), { code: 'invalid_argument' });
  assert.throws(() => client.queue('job.private'), { code: 'invalid_argument' });
  const maxName = 'a'.repeat(64);
  assert.equal(maxQueue.job(maxName).id, maxName);
  assert.equal(client.workspace(maxName).name, maxName);
  assert.throws(() => maxQueue.job(maxName + 'x'), { code: 'invalid_argument' });
  assert.throws(() => client.workspace(maxName + 'x'), { code: 'invalid_argument' });
  assert.throws(() => client.queue('q').prepare({ workspace: 'ws', head: 'ABC', command: 'x' }), /head digest/);
});

test('submit resolves profile once, retries transport errors with same id and body', async () => {
  const { client, calls } = mock(
    json({ ...queueInfo, profile: 'small' }),
    () => { throw new TypeError('socket hang up'); },
    json(job({ id: 'j1', profile: 'small' })),
  );
  const h = await client.queue('q').submit({ workspace: 'ws', head: D1, command: 'make test', id: 'j1' });
  assert.equal(h.last!.status, 'queued');
  const posts = calls.filter((c) => c.method === 'POST');
  assert.equal(posts.length, 2);
  assert.equal(posts[0]!.url.pathname, '/v1/jobs/q/j1');
  assert.equal(posts[0]!.body, posts[1]!.body);
  assert.deepEqual(JSON.parse(posts[0]!.body as string), { workspace: 'ws', head: D1, command: 'make test', network: 'none', writable: 'fork', profile: 'small' });
});

test('generated job id is available on persistent transport failure and resumable', async () => {
  const fail = () => { throw new TypeError('ECONNRESET'); };
  const { client, calls } = mock(fail, fail, fail, json(job({ id: 'x' })));
  const q = client.queue('q');
  const err = await q.submit({ workspace: 'ws', head: D1, profile: 'p', command: 'true' }).catch((e) => e);
  assert.ok(err instanceof RegionalObjectsError);
  assert.equal(err.kind, 'transport');
  assert.ok(err.id);
  assert.equal(calls.length, 3);
  // Resume: re-POST the identical request under the same id.
  const again = q.prepare({ workspace: 'ws', head: D1, profile: 'p', command: 'true', id: err.id! });
  await assert.rejects(again.submit(), { code: 'invalid_response' }); // mock returned id 'x'
  assert.equal(calls[3]!.url.pathname, `/v1/jobs/q/${err.id}`);
  assert.equal(calls[3]!.body, calls[0]!.body);
});

test('wait polls to terminal state and reads artifact pinned to output', async () => {
  const out = { digest: D3, generation: 9 };
  const { client, calls } = mock(
    json(job({ status: 'queued' })),
    json(job({ status: 'running' })),
    json({ error: 'unavailable', message: 'busy', retryable: true }, 503),
    json(job({ status: 'succeeded', output: out, result: { text: 'ok', exit_code: 0, ok: true } })),
    file('artifact', D3),
  );
  const h = client.queue('q').job('j1');
  const done = await h.wait({ intervalMs: 1 });
  assert.equal(done.status, 'succeeded');
  assert.equal(await h.text('out/report.txt'), 'artifact');
  assert.equal(calls.at(-1)!.url.pathname, '/v1/jobs/q/j1/files');
  assert.equal(calls.at(-1)!.url.searchParams.get('path'), 'out/report.txt');
});

test('wait is bounded and can cancel on timeout', async () => {
  const running: Handler = json(job({ status: 'running' }));
  const { client, calls } = mock(...Array(50).fill(running));
  const h = client.queue('q').job('j1');
  const err = await h.wait({ timeoutMs: 20, intervalMs: 5, cancelOnExit: true }).catch((e) => e);
  assert.equal(err.code, 'wait_timeout');
  assert.equal(err.id, 'j1');
  assert.equal(err.job.status, 'running');
  assert.equal(calls.at(-1)!.method, 'DELETE');
});

test('wait honours AbortSignal', async () => {
  const { client } = mock(...Array(50).fill(json(job({ status: 'queued' }))));
  const ac = new AbortController();
  setTimeout(() => ac.abort(), 10);
  await assert.rejects(client.queue('q').job('j1').wait({ intervalMs: 5, signal: ac.signal }), { kind: 'aborted' });
});

test('non-retryable errors are not retried', async () => {
  const { client, calls } = mock(json({ error: 'not_found', message: 'no job', retryable: false }, 404));
  await assert.rejects(client.queue('q').job('j1').inspect(), { code: 'not_found', status: 404, id: 'j1' });
  assert.equal(calls.length, 1);
});

test('bad timers and credentials fail before fetch', () => {
  const options = { baseUrl: 'https://ro.example', token: 'token' };
  for (const bad of [
    { requestTimeoutMs: 2 ** 31 }, { retryDelayMs: -1 }, { retries: NaN }, { retries: Infinity },
    { token: 'secret\n' }, { baseUrl: '<malformed>' },
  ]) assert.throws(() => new Client({ ...options, ...bad }), { kind: 'invalid' });
});

test('file paths, commands, job pins and wait settings follow the owner contract', async () => {
  const { client, calls } = mock();
  const q = client.queue('q');
  const ws = client.workspace('ws');
  const input = { workspace: 'ws', head: D1, command: 'true' };
  for (const command of [' ', '\0', '😄'.repeat(1025)]) {
    assert.throws(() => q.prepare({ ...input, command }), { kind: 'invalid' });
  }
  assert.throws(() => q.prepare({ ...input, image_digest: 'bad' }), { kind: 'invalid' });
  assert.throws(() => new JobHandle(q, 'j1', { ...input, network: 'internet' } as never), { kind: 'invalid' });
  assert.throws(() => q.prepare({ ...input, image_digest: D1.toUpperCase() }), { kind: 'invalid' });
  assert.equal(q.prepare({ ...input, command: '😄'.repeat(1024) }).request?.head, D1);
  for (const path of ['/', '../f', 'a//b', 'file\0', 'b/./a', 'é'.repeat(128), 'a/'.repeat(256) + 'b', '\ud800']) {
    assert.throws(() => ws.read(path, D1), { kind: 'invalid' });
    await assert.rejects(ws.write(path, 'x', { generation: 1, base: D1, id: 'op1' }), { kind: 'invalid', id: 'op1' });
    await assert.rejects(q.job('j1').read(path), { kind: 'invalid', id: 'j1' });
  }
  await assert.rejects(q.job('j1').wait({ timeoutMs: NaN }), { kind: 'invalid', id: 'j1' });
  assert.equal(calls.length, 0);
});

test('workspace validation rejects invalid generations, flags and unrelated write receipts', async () => {
  const { client } = mock(
    json({ workspace: { digest: D1, generation: -1 }, empty: true }),
    json({ workspace: { digest: D1, generation: 1 }, empty: 'yes' }),
    json({ accepted: true, workspace: { digest: D1, generation: 3 } }),
  );
  const ws = client.workspace('ws');
  await assert.rejects(ws.get(), { code: 'invalid_response' });
  await assert.rejects(ws.snapshot(), { code: 'invalid_response' });
  await assert.rejects(ws.write('f', 'x', { base: D1, generation: 1, id: 'write' }), { code: 'invalid_response', id: 'write' });
});

test('queue validation distinguishes the operator pin from observed worker images', async () => {
  const { client } = mock(
    json({ ...queueInfo, image_digest: D2 }),
    json({ ...queueInfo, health: { ...queueInfo.health, status: 'sometimes' } }),
    json({ ...queueInfo, network: 'internet' }),
  );
  const q = client.queue('q');
  const info = await q.info();
  assert.equal(info.image_digest, D2);
  assert.equal(info.health.image_digest, null);
  await assert.rejects(q.info(), { code: 'invalid_response' });
  await assert.rejects(q.submit({ id: 'j1', workspace: 'ws', head: D1, command: 'test' }),
    { code: 'invalid_response', id: 'j1' });
});

test('job identity, result and status are validated before updating the handle', async () => {
  const invalid = [
    { status: 'unknown' }, { queue: 'other' }, { head: D2 }, { profile: 'different' }, { image_digest: D3 },
    { source_current: 1 }, { attempt: -1 }, { status: 'succeeded' }, { output: { digest: D1, generation: -1 } },
    { status: 'failed', result: { exit_code: 125, ok: true, text: 'contradiction' } },
  ];
  const { client } = mock(...invalid.map(patch => json({ ...job(), ...patch })), json(job({ status: 'expired' })));
  const h = client.queue('q').prepare({ workspace: 'ws', head: D1, id: 'j1', command: 'test', profile: 'default', image_digest: D2 });
  for (const _ of invalid) await assert.rejects(h.inspect(), { code: 'invalid_response', id: 'j1' });
  assert.equal(h.last, undefined);
  assert.equal((await h.wait()).status, 'expired');
});

test('a retained success may have no remaining output', async () => {
  const { client } = mock(json(job({ status: 'succeeded', result: { exit_code: 0, ok: true, text: 'ok' } })));
  await assert.rejects(client.queue('q').job('j1').read('out.txt'), { code: 'no_output', id: 'j1' });
});

test('a competing profile lookup cannot change an already pinned submission', async () => {
  const first = Promise.withResolvers<Response>();
  const submitted = json(job({ profile: 'bun' }));
  const { client, calls } = mock(() => first.promise, json(queueInfo), submitted, submitted);
  const h = client.queue('q').prepare({ workspace: 'ws', head: D1, id: 'j1', command: 'test' });
  const slow = h.submit();
  await h.submit();
  first.resolve(Response.json({ ...queueInfo, profile: 'python' }));
  await slow;
  assert.ok(Object.isFrozen(h.request));
  assert.equal(h.request?.profile, 'bun');
  assert.equal(calls[2]!.body, calls[3]!.body);
});

test('retrying a broken write response preserves the original bytes, base and operation ID', async () => {
  const { client, calls } = mock(
    () => new Response(new ReadableStream({ start(controller) { controller.error(new Error('socket lost')); } })),
    json({ accepted: true, workspace: { digest: D2, generation: 2 } }),
  );
  const original = new Uint8Array([1, 2, 3]);
  const pending = client.workspace('ws').write('a', original, { id: 'write', base: D1, generation: 1 });
  original.fill(0);
  assert.equal((await pending).workspace.digest, D2);
  assert.equal(calls[0]!.url.href, calls[1]!.url.href);
  assert.deepEqual(calls[1]!.body, new Uint8Array([1, 2, 3]));
});

test('file reads reject partial responses and retry incomplete transfers at the same root', async () => {
  const { client, calls } = mock(
    file('x', D1, 2, 206), file('extra', D1, 1), file('', D1, 8 * 1024 * 1024 + 1),
    () => new Response('x', { headers: { 'x-workspace-root': D1 } }),
    file('x', D1, 2), file('é', D1), file('', D1),
  );
  const read = () => client.workspace('ws').read('a', D1);
  for (let i = 0; i < 4; i++) await assert.rejects(read(), { code: 'invalid_file' });
  assert.deepEqual(await read(), new TextEncoder().encode('é'));
  assert.equal(calls[4]!.url.href, calls[5]!.url.href);
  assert.equal((await read()).length, 0);
});

test('invalid JSON and HTTP rejection receipts are preserved without retries', async () => {
  const receipt = { event_id: 'job:j1', accepted: false };
  const { client, calls } = mock(
    () => new Response('{'),
    json(null, 401),
    json({ error: 'rejected', message: 'secret denied', retryable: false, receipt }, 500),
  );
  const h = client.queue('q').job('j1');
  await assert.rejects(h.inspect(), { code: 'invalid_json', id: 'j1', status: 200 });
  await assert.rejects(h.inspect(), { code: 'http_401', id: 'j1', status: 401 });
  const err = await h.cancel().catch(e => e);
  assert.ok(err instanceof RegionalObjectsError);
  assert.equal(err.code, 'rejected');
  assert.deepEqual(err.receipt, receipt);
  assert.doesNotMatch(err.message, /secret/);
  assert.equal(calls.length, 3);
});

test('wait deadline interrupts an in-flight request and retains the previous retryable failure', async () => {
  const calls: string[] = [];
  const client = new Client({
    baseUrl: 'https://ro.example', token: 'secret', retries: 0,
    fetch: async (_, init) => {
      calls.push(init.method!);
      if (calls.length === 1) return json({ error: 'overloaded', retryable: true }, 503)();
      return new Promise((_, reject) => init.signal!.addEventListener('abort', () => reject(init.signal!.reason), { once: true }));
    },
  });
  const h = client.queue('q').job('j1');
  const err = await h.wait({ timeoutMs: 50, intervalMs: 1 }).catch(e => e);
  assert.equal(err.code, 'wait_timeout');
  assert.equal(err.id, 'j1');
  assert.equal(err.cause.code, 'overloaded');
  assert.deepEqual(calls, ['GET', 'GET']);
});

test('aborting before submit or during a retry delay stops dispatch', async () => {
  const abort = new AbortController();
  let count = 0;
  const client = new Client({
    baseUrl: 'https://ro.example', token: 'secret', retryDelayMs: 30_000,
    fetch: async () => { count++; setTimeout(() => abort.abort(), 1); return json({ error: 'queue_busy', retryable: true }, 409)(); },
  });
  const h = client.queue('q').prepare({ workspace: 'ws', head: D1, command: 'true', profile: 'bun', id: 'j1' });
  await assert.rejects(h.submit({ signal: abort.signal }), { kind: 'aborted', id: 'j1' });
  await assert.rejects(h.submit({ signal: abort.signal }), { kind: 'aborted', id: 'j1' });
  assert.equal(count, 1);
});

test('a retryable busy response reuses the same submission ID and request', async () => {
  const { client, calls } = mock(
    json({ error: 'queue_busy', retryable: true }, 409),
    json(job({ profile: 'bun', attempt: 0 })),
  );
  const h = await client.queue('q').submit({ id: 'j1', workspace: 'ws', head: D1, command: 'test', profile: 'bun' });
  assert.equal(h.last?.attempt, 0);
  assert.equal(calls[0]!.url.href, calls[1]!.url.href);
  assert.equal(calls[0]!.body, calls[1]!.body);
});

test('a resumed handle keeps the original identity and can read output from failed tasks', async () => {
  const failed = job({ status: 'failed', image_digest: D2, output: { digest: D3, generation: 2 },
    result: { ok: false, exit_code: 1, text: 'check failed' } });
  const { client } = mock(
    json(failed), json({ ...failed, workspace: 'another' }), json({ ...failed, output: { digest: D2, generation: 3 } }),
    file('diagnostics', D3),
  );
  const h = client.queue('q').job('j1');
  const initial = await h.inspect();
  assert.ok(Object.isFrozen(initial.output));
  await assert.rejects(h.inspect(), { code: 'invalid_response' });
  await assert.rejects(h.inspect(), { code: 'invalid_response' });
  assert.equal(h.last, initial);
  assert.equal(await h.text('log'), 'diagnostics');
});
