import { Context, Duration, Effect, Layer, Schedule, Schema } from 'effect';
import { Digest, Job, Name, newId, QueueInfo, QueueName, RegionalObjectsError, Root, WorkspaceState } from './types.ts';
import type {
  Bytes, CallOptions, ClientOptions, Fetch, JobStatus, PreparedRequest,
  SubmitInput as Input, WaitOptions, WriteOptions, WriteResult,
} from './types.ts';

export * from './types.ts';
export type SubmitInput = Input<Snapshot>;
export type Operation<A> = Effect.Effect<A, RegionalObjectsError>;

const isName = Schema.is(Name);
const isQueueName = Schema.is(QueueName);
const isDigest = Schema.is(Digest);
const isToken = Schema.is(Schema.String.check(Schema.isPattern(/^[!-~]+$/)));
const MAX_FILE_BYTES = 8 * 1024 * 1024;
const MAX_TIMER = 2_147_483_647; // Node clamps larger delays to 1 ms.
const utf8 = new TextEncoder();
const TERMINAL = new Set<JobStatus>(['succeeded', 'failed', 'cancelled', 'expired']);

function check(valid: (value: unknown) => boolean, value: string, what: string): string {
  if (!valid(value)) throw new RegionalObjectsError('invalid', 'invalid_argument', `invalid ${what}`);
  return value;
}

function integer(value: unknown, min = 0): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= min;
}

function timer(value: number, name: string, min = 1): number {
  if (!integer(value, min) || value > MAX_TIMER) throw new RegionalObjectsError('invalid', 'invalid_argument', `invalid ${name}`);
  return value;
}

function checkPath(path: string): void {
  if (typeof path !== 'string' || !path.isWellFormed() || utf8.encode(path).length > 512 ||
      /\p{Cc}/u.test(path) || path.split('/').some(p => !p || p === '.' || p === '..' || utf8.encode(p).length > 255)) {
    throw new RegionalObjectsError('invalid', 'invalid_argument', 'invalid workspace file path');
  }
}

function isLoopback(host: string): boolean {
  const h = host.replace(/^\[|\]$/g, '');
  return h === 'localhost' || h.endsWith('.localhost') || h === '::1' || /^127\.\d+\.\d+\.\d+$/.test(h);
}

// Copies caller buffers so retries resend exactly the original bytes.
function toBytes(data: Bytes): Uint8Array<ArrayBuffer> {
  if (typeof data === 'string') return utf8.encode(data);
  if (data instanceof ArrayBuffer) return new Uint8Array(data.slice(0));
  if (data instanceof Uint8Array) return new Uint8Array(data);
  throw new RegionalObjectsError('invalid', 'invalid_argument', 'expected a string, Uint8Array or ArrayBuffer');
}

// Only expected validation errors enter the typed channel. Programming errors remain defects.
function validate<A>(f: () => A): Operation<A> {
  return Effect.try({
    try: f,
    catch: cause => {
      if (cause instanceof RegionalObjectsError) return cause;
      throw cause;
    },
  });
}

function withId<A>(id: string, operation: Operation<A>): Operation<A> {
  return Effect.mapError(operation, error => {
    error.id ??= id;
    return error;
  });
}

// A caller's AbortSignal is a typed failure. Fiber interruption stays interruption.
// Racing the entire operation also stops sleeps and releases the listener on success.
function withSignal<A>(operation: Operation<A>, signal?: AbortSignal): Operation<A> {
  if (!signal) return operation;
  const aborted = () => new RegionalObjectsError('aborted', 'aborted', 'operation aborted', { cause: signal.reason });
  const listen = Effect.callback<never, RegionalObjectsError>(resume => {
    const abort = () => resume(Effect.fail(aborted()));
    if (signal.aborted) return abort();
    signal.addEventListener('abort', abort, { once: true });
    return Effect.sync(() => signal.removeEventListener('abort', abort));
  });
  return Effect.suspend(() => signal.aborted ? Effect.fail(aborted()) : Effect.raceFirst(operation, listen));
}

interface Req { method: string; path: string; query?: Record<string, string>; body?: Uint8Array<ArrayBuffer> | string; json?: boolean; signal?: AbortSignal | undefined }

export class Client {
  readonly #base: URL;
  readonly #token: string;
  readonly #fetch: Fetch;
  readonly #timeout: number;
  readonly #retries: number;
  readonly #retryDelay: number;

  constructor(o: ClientOptions) {
    if (!URL.canParse(o.baseUrl)) throw new RegionalObjectsError('invalid', 'invalid_argument', 'invalid baseUrl');
    const base = new URL(o.baseUrl);
    if (base.protocol !== 'https:' && base.protocol !== 'http:') throw new RegionalObjectsError('invalid', 'invalid_argument', 'baseUrl must be http(s)');
    if (base.protocol === 'http:' && !o.allowInsecureHttp && !isLoopback(base.hostname)) {
      throw new RegionalObjectsError('invalid', 'insecure_transport', 'plaintext http is only allowed for loopback hosts; set allowInsecureHttp to override');
    }
    if (base.username || base.password) throw new RegionalObjectsError('invalid', 'invalid_argument', 'baseUrl must not contain credentials');
    check(isToken, o.token, 'bearer token');
    if (!base.pathname.endsWith('/')) base.pathname += '/';
    this.#base = base;
    this.#token = o.token;
    this.#fetch = o.fetch ?? ((i, init) => fetch(i, init));
    this.#timeout = timer(o.requestTimeoutMs ?? 30_000, 'requestTimeoutMs');
    if (!integer(o.retries ?? 2)) throw new RegionalObjectsError('invalid', 'invalid_argument', 'invalid retries');
    this.#retries = o.retries ?? 2;
    this.#retryDelay = timer(o.retryDelayMs ?? 250, 'retryDelayMs', 0);
  }

  static make(options: ClientOptions): Operation<Client> {
    return validate(() => new Client(options));
  }

  /** Select a workspace. Operations validate the name before sending a request. */
  workspace(name: string): Workspace { return new Workspace(this, name); }
  /** Select a queue. Operations validate the name before preparing or accessing a job. */
  queue(name: string): Queue { return new Queue(this, name); }

  // Reading the body is part of the attempt. A socket may fail after headers arrive.
  #request<T>(r: Req, consume: (res: Response) => Promise<T>): Operation<T> {
    const url = new URL(r.path, this.#base);
    if (url.origin !== this.#base.origin) {
      return Effect.fail(new RegionalObjectsError('invalid', 'invalid_argument', 'unexpected owner origin'));
    }
    for (const [k, v] of Object.entries(r.query ?? {})) url.searchParams.set(k, v);
    const headers: Record<string, string> = { authorization: `Bearer ${this.#token}`, accept: r.json === false ? 'application/octet-stream' : 'application/json' };
    if (typeof r.body === 'string') headers['content-type'] = 'application/json';
    else if (r.body) headers['content-type'] = 'application/octet-stream';

    const attempt = Effect.tryPromise({
      try: async signal => {
        const res = await this.#fetch(url.href, { method: r.method, headers, body: r.body ?? null, redirect: 'manual', signal });
        if (res.type === 'opaqueredirect' || (res.status >= 300 && res.status < 400)) {
          discard(res);
          throw new RegionalObjectsError('protocol', 'redirect_rejected', `${r.method} ${url.pathname} returned a redirect`, { status: res.status });
        }
        if (!res.ok) throw await httpError(res, r.method, url.pathname, this.#token);
        return consume(res);
      },
      catch: cause => cause instanceof RegionalObjectsError ? cause
        : new RegionalObjectsError('transport', 'transport_error', `${r.method} ${url.pathname} failed`, { retryable: true, cause }),
    }).pipe(Effect.timeoutOrElse({
      duration: this.#timeout,
      orElse: () => Effect.fail(new RegionalObjectsError('timeout', 'request_timeout',
        `${r.method} ${url.pathname} timed out`, { retryable: true })),
    }));

    const schedule = Schedule.exponential(this.#retryDelay).pipe(
      Schedule.modifyDelay(({ duration }) => Effect.succeed(Duration.min(duration, Duration.millis(MAX_TIMER)))),
    );
    return withSignal(Effect.retry(attempt, {
      times: this.#retries, while: error => error.retryable, schedule,
    }), r.signal);
  }

  /** @internal */
  json(r: Req): Operation<unknown> {
    return this.#request(r, async res => {
      const text = await res.text();
      try { return JSON.parse(text); }
      catch { throw new RegionalObjectsError('protocol', 'invalid_json', `${r.method} ${r.path} returned invalid JSON`, { status: res.status }); }
    });
  }

  /** @internal Full-file reads must match both the pinned root and the advertised byte count. */
  bytes(r: Req, root: string): Operation<Uint8Array> {
    return this.#request({ ...r, json: false }, async res => {
      if (res.headers.get('x-workspace-root') !== root) {
        discard(res);
        throw new RegionalObjectsError('protocol', 'root_mismatch', 'unexpected workspace root', { status: res.status });
      }
      const size = res.headers.get('x-file-size') ?? '';
      if (res.status !== 200 || res.headers.has('content-range') || !/^\d+$/.test(size) || Number(size) > MAX_FILE_BYTES) {
        discard(res);
        throw new RegionalObjectsError('protocol', 'invalid_file', 'invalid full-file response', { status: res.status });
      }
      const bytes = new Uint8Array(Number(size));
      let offset = 0;
      if (res.body) {
        for await (const chunk of res.body) {
          if (offset + chunk.length > bytes.length) {
            throw new RegionalObjectsError('protocol', 'invalid_file', 'file exceeds advertised size', { status: res.status });
          }
          bytes.set(chunk, offset);
          offset += chunk.length;
        }
      }
      if (offset !== bytes.length) {
        throw new RegionalObjectsError('transport', 'truncated_file', 'incomplete file response', { status: res.status, retryable: true });
      }
      return bytes;
    });
  }
}

function discard(res: Response): void {
  void res.body?.cancel().catch(() => undefined);
}

function record(v: unknown): v is Record<string, unknown> {
  return v !== null && typeof v === 'object' && !Array.isArray(v);
}

async function httpError(res: Response, method: string, path: string, token: string): Promise<RegionalObjectsError> {
  let body: Record<string, unknown> = {};
  try {
    const value: unknown = await res.json();
    if (record(value)) body = value;
  } catch { /* Keep the HTTP status even if the error body could not be decoded. */ }
  const code = (typeof body.error === 'string' ? body.error : `http_${res.status}`).replaceAll(token, '[redacted]');
  const message = (typeof body.message === 'string' ? body.message : res.statusText).replaceAll(token, '[redacted]');
  const retryable = typeof body.retryable === 'boolean' ? body.retryable : res.status === 429 || res.status >= 500;
  return new RegionalObjectsError('http', code, `${method} ${path}: ${res.status} ${code}: ${message}`, { status: res.status, retryable, receipt: body.receipt });
}

function invalidResponse(what: string): RegionalObjectsError {
  return new RegionalObjectsError('protocol', 'invalid_response', `invalid ${what} response`);
}

const isRoot = Schema.is(Root);
const isWorkspace = Schema.is(WorkspaceState);
const isQueue = Schema.is(QueueInfo);
const isJob = Schema.is(Job);

function checkJob(job: unknown, queue: string, id: string, request?: PreparedRequest): asserts job is Job {
  if (!isJob(job) || job.id !== id || job.queue !== queue) throw invalidResponse('job');
  if (request && (request.workspace !== job.workspace || request.head !== job.head ||
      (request.profile !== undefined && request.profile !== job.profile) ||
      (request.image_digest !== undefined && job.image_digest !== null && request.image_digest !== job.image_digest))) {
    throw invalidResponse('job identity');
  }
  const { output, result, status } = job;
  // A completed job may have lost its output to retention. It must still have a result.
  if (status === 'succeeded' || status === 'failed') {
    if (!result || result.ok !== (result.exit_code === 0) || (status === 'succeeded' && !result.ok)) throw invalidResponse('job result');
  } else if (output !== null || result !== null) throw invalidResponse('unfinished job');
}

/** Provide one validated owner client to an Effect program. */
export class RegionalObjects extends Context.Service<RegionalObjects, Client>()('@regional-objects/sdk/Client') {
  static layer(options: ClientOptions) {
    return Layer.effect(RegionalObjects, Client.make(options));
  }
}

export class Workspace {
  readonly client: Client;
  readonly name: string;
  constructor(client: Client, name: string) { this.client = client; this.name = name; }

  /** @internal Promise callers validate at selection time. */
  validated(): this {
    check(isName, this.name, 'workspace name');
    return this;
  }

  get #path() { return `v1/workspaces/${this.name}`; }

  get(o: CallOptions = {}): Operation<WorkspaceState> {
    return Effect.gen({ self: this }, function* () {
      yield* validate(() => this.validated());
      const state = yield* this.client.json({ method: 'GET', path: this.#path, signal: o.signal });
      if (!isWorkspace(state)) return yield* Effect.fail(invalidResponse('workspace'));
      return state;
    });
  }

  /** Pin the current root. Reads through the snapshot are verified against it. */
  snapshot(o: CallOptions = {}): Operation<Snapshot> {
    return Effect.map(this.get(o), s => new Snapshot(this, s.workspace, s.empty));
  }

  /** @internal Preserve synchronous argument checks for Promise callers. */
  readRequest(path: string, head: string, o: CallOptions): Operation<Uint8Array> {
    this.validated();
    checkPath(path);
    check(isDigest, head, 'head digest');
    return this.client.bytes({ method: 'GET', path: `${this.#path}/files`, query: { head, path }, signal: o.signal }, head);
  }

  read(path: string, head: string, o: CallOptions = {}): Operation<Uint8Array> {
    return Effect.flatten(validate(() => this.readRequest(path, head, o)));
  }

  /** Atomically replace one file. Fails with HTTP 409 if the base or generation is stale. */
  write(path: string, data: Bytes, o: WriteOptions): Operation<WriteResult> {
    return Effect.suspend(() => {
      const id = o.id ?? newId();
      return withId(id, Effect.gen({ self: this }, function* () {
        const { base, generation, signal } = o;
        const body = yield* validate(() => {
          this.validated();
          check(isName, id, 'operation id');
          checkPath(path);
          check(isDigest, base, 'base digest');
          if (!integer(generation)) throw new RegionalObjectsError('invalid', 'invalid_argument', 'invalid generation');
          const bytes = toBytes(data);
          if (bytes.byteLength > MAX_FILE_BYTES) throw new RegionalObjectsError('invalid', 'too_large', 'file exceeds 8 MiB single-request limit');
          return bytes;
        });
        const r = yield* this.client.json({
          method: 'PUT', path: `${this.#path}/files`, body, signal,
          query: { id, base, generation: String(generation), path },
        });
        return yield* validate(() => {
          if (!record(r) || r.accepted !== true) throw new RegionalObjectsError('protocol', 'not_accepted', 'write was not accepted');
          const { workspace } = r;
          if (!isRoot(workspace)) throw invalidResponse('workspace root');
          if (workspace.generation !== generation + 1) throw invalidResponse('write generation');
          return { id, workspace };
        });
      }));
    });
  }
}

/** An immutable view of a workspace at one root. */
export class Snapshot {
  readonly workspace: Workspace;
  readonly digest: string;
  readonly generation: number;
  readonly empty: boolean;
  constructor(workspace: Workspace, root: Root, empty: boolean) {
    this.workspace = workspace;
    this.digest = root.digest;
    this.generation = root.generation;
    this.empty = empty;
    Object.freeze(this);
  }

  get name(): string { return this.workspace.name; }

  read(path: string, o: CallOptions = {}): Operation<Uint8Array> { return this.workspace.read(path, this.digest, o); }
  text(path: string, o: CallOptions = {}): Operation<string> {
    return Effect.map(this.read(path, o), bytes => new TextDecoder().decode(bytes));
  }

  /** Write on top of this snapshot and return the resulting snapshot. */
  write(path: string, data: Bytes, o: CallOptions & { id?: string } = {}): Operation<Snapshot> {
    const write = this.workspace.write(path, data, { ...o, base: this.digest, generation: this.generation });
    return Effect.map(write, r => new Snapshot(this.workspace, r.workspace, false));
  }
}

// Normalize both clients' submission inputs before the job handle pins the request.
/** @internal */
export function prepareRequest(input: SubmitInput): PreparedRequest {
  const source = input.workspace;
  if (source instanceof Snapshot && input.head !== undefined) {
    throw new RegionalObjectsError('invalid', 'invalid_argument', 'snapshot already pins the head');
  }
  return {
    workspace: source instanceof Snapshot ? source.name : source,
    head: source instanceof Snapshot ? source.digest : input.head ?? '',
    command: input.command, network: 'none', writable: 'fork',
    ...(input.profile !== undefined && { profile: input.profile }),
    ...(input.image_digest !== undefined && { image_digest: input.image_digest }),
  };
}

export class Queue {
  readonly client: Client;
  readonly name: string;
  constructor(client: Client, name: string) { this.client = client; this.name = name; }

  /** @internal Promise callers validate at selection time. */
  validated(): this {
    check(isQueueName, this.name, 'queue name');
    return this;
  }

  info(o: CallOptions = {}): Operation<QueueInfo> {
    return Effect.gen({ self: this }, function* () {
      yield* validate(() => this.validated());
      const info = yield* this.client.json({ method: 'GET', path: `v1/jobs/${this.name}`, signal: o.signal });
      if (!isQueue(info)) return yield* Effect.fail(invalidResponse('queue'));
      return info;
    });
  }

  /** Prepare once and persist the ID and request before submitting. */
  prepare(input: SubmitInput): Operation<JobHandle> {
    return validate(() => new JobHandle(this, input.id ?? newId(), prepareRequest(input)));
  }

  submit(input: SubmitInput, o: CallOptions = {}): Operation<JobHandle> {
    return Effect.tap(this.prepare(input), handle => handle.submit(o));
  }

  /** Attach to an existing job by ID, e.g. after a restart. */
  job(id: string): Operation<JobHandle> { return validate(() => new JobHandle(this, id)); }
}

export class JobHandle {
  readonly queue: Queue;
  readonly id: string;
  #body: PreparedRequest | undefined;
  #last: Job | undefined;

  constructor(queue: Queue, id: string, body?: PreparedRequest) {
    this.queue = queue.validated();
    this.id = check(isName, id, 'job id');
    if (body) {
      check(isName, body.workspace, 'workspace name');
      check(isDigest, body.head, 'head digest');
      if (body.profile !== undefined) check(isName, body.profile, 'profile');
      if (body.image_digest !== undefined) check(isDigest, body.image_digest, 'image digest');
      if ((body.network !== undefined && body.network !== 'none') || (body.writable !== undefined && body.writable !== 'fork')) {
        throw new RegionalObjectsError('invalid', 'invalid_argument', 'only offline jobs on a fork are supported');
      }
      if (typeof body.command !== 'string' || !body.command.trim() || !body.command.isWellFormed() ||
          body.command.includes('\0') || utf8.encode(body.command).length > 4096) {
        throw new RegionalObjectsError('invalid', 'invalid_argument', 'invalid command or command exceeds 4096 bytes');
      }
      this.#body = Object.freeze({ ...body });
    }
  }

  get #path() { return `v1/jobs/${this.queue.name}/${this.id}`; }
  get last(): Job | undefined { return this.#last; }

  /** The exact request body sent (after profile resolution). Persist it with `id` to resume. */
  get request(): PreparedRequest | undefined { return this.#body; }

  /** POST the job. Repeated calls send the same ID and body. */
  submit(o: CallOptions = {}): Operation<Job> {
    return withId(this.id, Effect.gen({ self: this }, function* () {
      const body = this.#body;
      if (!body) return yield* Effect.fail(new RegionalObjectsError('invalid', 'invalid_argument', 'handle has no request body; it was attached by ID'));
      if (body.profile === undefined) {
        const { profile } = yield* this.queue.info(o);
        // A concurrent submit may already have pinned this handle's profile.
        if (this.#body === body) this.#body = Object.freeze({ ...body, profile });
      }
      return yield* this.#job('POST', o, JSON.stringify(this.#body));
    }));
  }

  inspect(o: CallOptions = {}): Operation<Job> { return withId(this.id, this.#job('GET', o)); }
  cancel(o: CallOptions = {}): Operation<Job> { return withId(this.id, this.#job('DELETE', o)); }

  /** Bound the entire poll loop, including active requests and retry backoff. */
  wait(o: WaitOptions = {}): Operation<Job> {
    return withId(this.id, Effect.gen({ self: this }, function* () {
      const { timeout, max, initial } = yield* validate(() => ({
        timeout: timer(o.timeoutMs ?? 15 * 60_000, 'timeoutMs'),
        max: timer(o.maxIntervalMs ?? 5_000, 'maxIntervalMs'),
        initial: timer(o.intervalMs ?? 500, 'intervalMs'),
      }));
      let lastFailure: RegionalObjectsError | undefined;
      const poll = Effect.gen({ self: this }, function* () {
        let interval = Math.min(initial, max);
        for (;;) {
          const job = yield* this.inspect().pipe(Effect.catchIf(e => e.retryable, e => {
            lastFailure = e;
            return Effect.succeed(undefined);
          }));
          if (job) {
            if (TERMINAL.has(job.status)) return job;
            lastFailure = undefined;
          }
          yield* Effect.sleep(interval);
          interval = Math.min(max, interval * 1.5);
        }
      });
      const bounded = Effect.timeoutOrElse(poll, {
        duration: timeout,
        orElse: () => Effect.fail(new RegionalObjectsError('timeout', 'wait_timeout',
          `job ${this.id} not finished after wait timeout (last status ${this.last?.status ?? 'unknown'})`,
          { retryable: true, cause: lastFailure })),
      });
      // A stalled DELETE must not extend the deadline or inherit the caller's cancellation.
      const cancel = () => o.cancelOnExit
        ? Effect.forkDetach(Effect.ignore(this.cancel()), { startImmediately: true })
        : Effect.void;
      return yield* withSignal(bounded, o.signal).pipe(
        Effect.tapError(error => {
          if (error.kind !== 'aborted' && error.kind !== 'timeout') return Effect.void;
          error.job = this.last;
          return cancel();
        }),
        Effect.onInterrupt(cancel),
      );
    }));
  }

  /** Read an artifact from the job's output root. Requires a job with output. */
  read(path: string, o: CallOptions = {}): Operation<Uint8Array> {
    return withId(this.id, Effect.gen({ self: this }, function* () {
      yield* validate(() => checkPath(path));
      const job = this.last?.output ? this.last : yield* this.inspect(o);
      if (!job.output) return yield* Effect.fail(new RegionalObjectsError('invalid', 'no_output', `job ${this.id} has no output (status ${job.status})`));
      return yield* this.queue.client.bytes({ method: 'GET', path: `${this.#path}/files`, query: { path }, signal: o.signal }, job.output.digest);
    }));
  }

  text(path: string, o: CallOptions = {}): Operation<string> {
    return Effect.map(this.read(path, o), bytes => new TextDecoder().decode(bytes));
  }

  #job(method: string, o: CallOptions, body?: string): Operation<Job> {
    const request = this.queue.client.json({ method, path: this.#path, signal: o.signal, ...(body !== undefined && { body }) });
    return Effect.flatMap(request, job => validate(() => {
      checkJob(job, this.queue.name, this.id, this.#body);
      const prior = this.#last;
      if (prior && (prior.workspace !== job.workspace || prior.head !== job.head || prior.profile !== job.profile ||
          (prior.image_digest && job.image_digest && prior.image_digest !== job.image_digest) ||
          (prior.output && job.output && prior.output.digest !== job.output.digest))) throw invalidResponse('job identity');
      if (job.output) Object.freeze(job.output);
      if (job.result) Object.freeze(job.result);
      this.#last = Object.freeze(job);
      return this.#last;
    }));
  }
}
