// Run with RO_URL, RO_TOKEN, RO_WORKSPACE and optionally RO_QUEUE, RO_COMMAND or RO_JOB_ID.
import { Effect } from 'effect';
import { RegionalObjects } from '../src/effect.ts';

const env = (k: string, d?: string): string => {
  const v = process.env[k] ?? d;
  if (!v) throw new Error(`${k} is required`);
  return v;
};

const smoke = Effect.gen(function* () {
  const client = yield* RegionalObjects;
  const queue = yield* client.queue(env('RO_QUEUE', 'default'));
  const info = yield* queue.info();
  console.log('queue', info.profile, info.health);

  let job;
  let expected: string | undefined;
  const resume = process.env.RO_JOB_ID;
  if (resume) {
    job = yield* queue.job(resume);
  } else {
    const workspace = yield* client.workspace(env('RO_WORKSPACE'));
    const base = yield* workspace.snapshot();
    console.log('snapshot', base.digest, base.generation);
    const greeting = `hello from sdk ${new Date().toISOString()}\n`;
    const snap = yield* base.write('hello.txt', greeting);
    if ((yield* snap.text('hello.txt')) !== greeting) throw new Error('workspace read did not match the write');
    console.log('wrote', snap.digest, snap.generation, JSON.stringify(greeting));
    if (!process.env.RO_COMMAND) expected = greeting;
    job = yield* queue.prepare({ workspace: snap, profile: info.profile, command: env('RO_COMMAND', 'cat hello.txt') });
    console.log('job id', job.id, '(rerun with RO_JOB_ID to resume)');
    yield* job.submit();
  }
  const done = yield* job.wait({ timeoutMs: 10 * 60_000, cancelOnExit: true });
  console.log('job', done.status, 'attempt', done.attempt, 'source_current', done.source_current);
  console.log(done.result?.text ?? '(no result)');
  if (done.output) console.log('output', done.output.digest, done.output.generation);
  if (done.status !== 'succeeded' || !done.result?.ok) {
    process.exitCode = 1;
  } else if (expected !== undefined) {
    const resumed = yield* queue.job(job.id);
    if ((yield* resumed.text('hello.txt')) !== expected) throw new Error('unexpected job output');
  }
});

await Effect.runPromise(smoke.pipe(
  Effect.provide(RegionalObjects.layer({ baseUrl: env('RO_URL'), token: env('RO_TOKEN') })),
  Effect.catchTag('RegionalObjectsError', e => Effect.sync(() => {
    console.error(`${e.kind}/${e.code} status=${e.status} retryable=${e.retryable} id=${e.id ?? '-'}: ${e.message}`);
    process.exitCode = 1;
  })),
));
