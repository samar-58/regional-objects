// Promise compatibility layer. All requests, validation, retries and polling live in the Effect client.
import { Effect } from 'effect';
import * as Native from './effect.ts';
import type {
  Bytes, CallOptions, ClientOptions, Job, PreparedRequest, QueueInfo, Root,
  SubmitInput as Input, WaitOptions, WorkspaceState, WriteOptions, WriteResult,
} from './types.ts';

export * from './types.ts';
export { Client as EffectClient, RegionalObjects } from './effect.ts';
export type SubmitInput = Input<Snapshot>;

export class Client {
  readonly effect: Native.Client;
  constructor(options: ClientOptions) { this.effect = new Native.Client(options); }

  workspace(name: string): Workspace { return new Workspace(this, name); }
  queue(name: string): Queue { return new Queue(this, name); }
}

export class Workspace {
  readonly client: Client;
  readonly effect: Native.Workspace;
  constructor(client: Client, name: string) {
    this.client = client;
    this.effect = client.effect.workspace(name).validated();
  }

  get name(): string { return this.effect.name; }
  get(o?: CallOptions): Promise<WorkspaceState> { return Effect.runPromise(this.effect.get(o)); }

  async snapshot(o?: CallOptions): Promise<Snapshot> {
    const s = await Effect.runPromise(this.effect.snapshot(o));
    return new Snapshot(this, s, s.empty);
  }

  read(path: string, head: string, o: CallOptions = {}): Promise<Uint8Array> {
    return Effect.runPromise(this.effect.readRequest(path, head, o));
  }

  write(path: string, data: Bytes, o: WriteOptions): Promise<WriteResult> {
    return Effect.runPromise(this.effect.write(path, data, o));
  }
}

export class Snapshot {
  readonly workspace: Workspace;
  readonly effect: Native.Snapshot;
  constructor(workspace: Workspace, root: Root, empty: boolean) {
    this.workspace = workspace;
    this.effect = new Native.Snapshot(workspace.effect, root, empty);
  }

  get name(): string { return this.effect.name; }
  get digest(): string { return this.effect.digest; }
  get generation(): number { return this.effect.generation; }
  get empty(): boolean { return this.effect.empty; }

  read(path: string, o?: CallOptions): Promise<Uint8Array> { return this.workspace.read(path, this.digest, o); }
  text(path: string, o?: CallOptions): Promise<string> { return Effect.runPromise(this.effect.text(path, o)); }

  async write(path: string, data: Bytes, o?: CallOptions & { id?: string }): Promise<Snapshot> {
    const next = await Effect.runPromise(this.effect.write(path, data, o));
    return new Snapshot(this.workspace, next, next.empty);
  }
}

function hasSnapshot(input: SubmitInput): input is Extract<SubmitInput, { workspace: Snapshot }> {
  return input.workspace instanceof Snapshot;
}

export class Queue {
  readonly client: Client;
  readonly effect: Native.Queue;
  constructor(client: Client, name: string) {
    this.client = client;
    this.effect = client.effect.queue(name).validated();
  }

  get name(): string { return this.effect.name; }
  info(o?: CallOptions): Promise<QueueInfo> { return Effect.runPromise(this.effect.info(o)); }

  prepare(input: SubmitInput): JobHandle {
    const native = hasSnapshot(input)
      ? { ...input, workspace: input.workspace.effect } : input;
    return new JobHandle(this, input.id ?? Native.newId(), Native.prepareRequest(native));
  }

  async submit(input: SubmitInput, o?: CallOptions): Promise<JobHandle> {
    const handle = this.prepare(input);
    await handle.submit(o);
    return handle;
  }

  job(id: string): JobHandle { return new JobHandle(this, id); }
}

export class JobHandle {
  readonly queue: Queue;
  readonly effect: Native.JobHandle;
  constructor(queue: Queue, id: string, body?: PreparedRequest) {
    this.queue = queue;
    this.effect = new Native.JobHandle(queue.effect, id, body);
  }

  get id(): string { return this.effect.id; }
  get last(): Job | undefined { return this.effect.last; }
  get request(): PreparedRequest | undefined { return this.effect.request; }

  submit(o?: CallOptions): Promise<Job> { return Effect.runPromise(this.effect.submit(o)); }
  inspect(o?: CallOptions): Promise<Job> { return Effect.runPromise(this.effect.inspect(o)); }
  cancel(o?: CallOptions): Promise<Job> { return Effect.runPromise(this.effect.cancel(o)); }
  wait(o?: WaitOptions): Promise<Job> { return Effect.runPromise(this.effect.wait(o)); }
  read(path: string, o?: CallOptions): Promise<Uint8Array> { return Effect.runPromise(this.effect.read(path, o)); }
  text(path: string, o?: CallOptions): Promise<string> { return Effect.runPromise(this.effect.text(path, o)); }
}
