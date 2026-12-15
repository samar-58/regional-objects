// Native smoke test against a running owner. No dependencies.
//   RO_URL=http://127.0.0.1:8080 RO_TOKEN=... RO_WORKSPACE=demo RO_QUEUE=default node examples/smoke.ts
// Optional: RO_COMMAND (default `cat hello.txt`), RO_JOB_ID to resume an earlier job.
import { Client, RegionalObjectsError } from '../src/index.ts';

declare const process: { env: Record<string, string | undefined>; exitCode?: number };

const env = (k: string, d?: string): string => {
  const v = process.env[k] ?? d;
  if (!v) throw new Error(`${k} is required`);
  return v;
};

const client = new Client({ baseUrl: env('RO_URL'), token: env('RO_TOKEN') });
const queue = client.queue(env('RO_QUEUE', 'default'));

try {
  const info = await queue.info();
  console.log('queue', info.profile, info.health);

  let job;
  const resume = process.env.RO_JOB_ID;
  if (resume) {
    job = queue.job(resume);
  } else {
    let snap = await client.workspace(env('RO_WORKSPACE')).snapshot();
    console.log('snapshot', snap.digest, snap.generation);
    snap = await snap.write('hello.txt', `hello from sdk ${new Date().toISOString()}\n`);
    console.log('wrote', snap.digest, snap.generation, JSON.stringify(await snap.text('hello.txt')));
    job = queue.prepare({ workspace: snap, command: env('RO_COMMAND', 'cat hello.txt') });
    console.log('job id', job.id, '(rerun with RO_JOB_ID to resume)');
    await job.submit();
  }
  const done = await job.wait({ timeoutMs: 10 * 60_000, cancelOnExit: true });
  console.log('job', done.status, 'attempt', done.attempt, 'source_current', done.source_current);
  console.log(done.result?.text ?? '(no result)');
  if (done.output) console.log('output', done.output.digest, done.output.generation);
  if (done.status !== 'succeeded' || !done.result?.ok) process.exitCode = 1;
} catch (e) {
  if (e instanceof RegionalObjectsError) console.error(`${e.kind}/${e.code} status=${e.status} retryable=${e.retryable} id=${e.id ?? '-'}: ${e.message}`);
  else console.error(e);
  process.exitCode = 1;
}
