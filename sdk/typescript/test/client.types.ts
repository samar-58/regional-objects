import type { Effect } from 'effect';
import type * as Native from '../src/effect.ts';
import type { Job, Queue, Snapshot } from '../src/index.ts';

// Compile only. The SDK has no runtime dependency on Node type declarations.
export function checkSubmission(queue: Queue, snapshot: Snapshot, job: Job) {
  queue.prepare({ workspace: 'ws', head: snapshot.digest, command: 'test' });
  queue.prepare({ workspace: snapshot, command: 'test' });
  // @ts-expect-error A workspace name requires a pinned head.
  queue.prepare({ workspace: 'ws', command: 'test' });
  // @ts-expect-error A snapshot cannot be combined with an overriding head.
  queue.prepare({ workspace: snapshot, head: job.head, command: 'test' });
  // @ts-expect-error Output identities are immutable.
  if (job.output) job.output.digest = snapshot.digest;
}

export function checkEffects(queue: Native.Queue, snapshot: Native.Snapshot) {
  const handle: Effect.Effect<Native.JobHandle, Native.RegionalObjectsError> =
    queue.submit({ workspace: snapshot, command: 'test' });
  // @ts-expect-error The effectful submission can fail.
  const infallible: Effect.Effect<Native.JobHandle> = handle;
  // @ts-expect-error A workspace name requires a pinned head.
  queue.prepare({ workspace: 'project', command: 'test' });
  // @ts-expect-error A snapshot cannot be combined with an overriding head.
  queue.prepare({ workspace: snapshot, head: snapshot.digest, command: 'test' });
}
