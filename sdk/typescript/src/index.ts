// Dependency-free client for the Regional Objects owner HTTP API (Node 24+, erasable TypeScript).

const NAME = /^[A-Za-z0-9_-]{1,64}$/;
const QUEUE_NAME = /^[A-Za-z0-9_-]{1,60}$/;
const DIGEST = /^[0-9a-f]{64}$/;
const MAX_FILE_BYTES = 8 * 1024 * 1024;
const MAX_TIMER = 2_147_483_647; // Node clamps larger delays to 1 ms.
const utf8 = new TextEncoder();
const TERMINAL = new Set<JobStatus>(['succeeded', 'failed', 'cancelled', 'expired']);

export type Fetch = (input: string, init: RequestInit) => Promise<Response>;

export interface ClientOptions {
  /** Owner base URL, e.g. https://objects.example.com. */
  baseUrl: string;
  /** Bearer token. Keep request headers private in custom fetch implementations. */
  token: string;
  /** Allow http:// to non-loopback hosts. Off by default. */
  allowInsecureHttp?: boolean;
  /** Per-request timeout. Default 30 s. */
  requestTimeoutMs?: number;
  /** Retries for retryable failures. All SDK requests are idempotent. Default 2. */
  retries?: number;
  /** Base backoff between retries, doubled each attempt. Default 250 ms. */
  retryDelayMs?: number;
  fetch?: Fetch;
}

export interface CallOptions { signal?: AbortSignal }

export interface Root { digest: string; generation: number }
export interface WorkspaceState { workspace: Root; versions: unknown; empty: boolean }
export type Bytes = Uint8Array | ArrayBuffer | string;

export type JobStatus = 'queued' | 'running' | 'succeeded' | 'failed' | 'cancelled' | 'expired';
export type HealthStatus = 'available' | 'busy' | 'unknown' | 'unavailable';

export interface QueueInfo {
  profile: string;
  /** Operator pin. Worker health separately describes the currently observed image. */
  image_digest: string | null;
  network: 'none';
  writable: 'fork';
  timeout_seconds: number;
  memory_mib: number;
  queue_timeout_seconds: number;
  command_bytes: number;
  log_bytes: number;
  health: {
    status: HealthStatus;
    worker_available: boolean | null;
    slots: number | null;
    running: number | null;
    queued: number | null;
    image_digest: string | null;
  };
}

export interface JobRequest {
  workspace: string;
  head: string;
  profile: string;
  command: string;
  network?: 'none';
  writable?: 'fork';
  image_digest?: string;
}

export type Job = Readonly<{
  id: string;
  queue: string;
  workspace: string;
  head: string;
  profile: string;
  status: JobStatus;
  source_current: boolean;
  output: Readonly<Root> | null;
  result: Readonly<{ text: string; exit_code: number; ok: boolean }> | null;
  image_digest: string | null;
  attempt: number;
}>;

export type ErrorKind = 'http' | 'transport' | 'protocol' | 'timeout' | 'aborted' | 'invalid';

export class RegionalObjectsError extends Error {
  readonly kind: ErrorKind;
  readonly status: number | undefined;
  readonly code: string;
  readonly retryable: boolean;
  /** Committed runtime receipt returned with a rejected operation, when available. */
  readonly receipt: unknown;
  /** Idempotency ID (job ID or write operation ID) to resume or retry with. */
  id: string | undefined;
  /** Last observed job, for wait timeouts. */
  job: Job | undefined;

  constructor(kind: ErrorKind, code: string, message: string, o: { status?: number; retryable?: boolean; cause?: unknown; receipt?: unknown } = {}) {
    super(message, o.cause === undefined ? undefined : { cause: o.cause });
    this.name = 'RegionalObjectsError';
    this.kind = kind;
    this.code = code;
    this.status = o.status;
    this.retryable = o.retryable ?? false;
    this.receipt = o.receipt;
    this.id = undefined;
    this.job = undefined;
  }
}

/** Generate an ID accepted by the API (UUID matches [A-Za-z0-9_-]{1,64}). */
export const newId = (): string => crypto.randomUUID();

function check(re: RegExp, value: string, what: string): string {
  if (!matches(re, value)) throw new RegionalObjectsError('invalid', 'invalid_argument', `invalid ${what}`);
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

function withId<T>(id: string, fn: () => Promise<T>): Promise<T> {
  return fn().catch((e: unknown) => {
    if (e instanceof RegionalObjectsError) e.id ??= id;
    throw e;
  });
}

function delay(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(aborted(signal));
    const done = () => { clearTimeout(t); signal?.removeEventListener('abort', onAbort); };
    const onAbort = () => { done(); reject(aborted(signal!)); };
    const t = setTimeout(() => { done(); resolve(); }, ms);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function aborted(signal: AbortSignal): RegionalObjectsError {
  return new RegionalObjectsError('aborted', 'aborted', 'operation aborted', { cause: signal.reason });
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
    check(/^[!-~]+$/, o.token, 'bearer token');
    if (!base.pathname.endsWith('/')) base.pathname += '/';
    this.#base = base;
    this.#token = o.token;
    this.#fetch = o.fetch ?? ((i, init) => fetch(i, init));
    this.#timeout = timer(o.requestTimeoutMs ?? 30_000, 'requestTimeoutMs');
    if (!integer(o.retries ?? 2)) throw new RegionalObjectsError('invalid', 'invalid_argument', 'invalid retries');
    this.#retries = o.retries ?? 2;
    this.#retryDelay = timer(o.retryDelayMs ?? 250, 'retryDelayMs', 0);
  }

  workspace(name: string): Workspace { return new Workspace(this, name); }
  queue(name: string): Queue { return new Queue(this, name); }

  // Reading the body is part of the attempt. A socket may fail after headers arrive.
  async #request<T>(r: Req, consume: (res: Response) => Promise<T>): Promise<T> {
    const url = new URL(r.path, this.#base);
    if (url.origin !== this.#base.origin) throw new RegionalObjectsError('invalid', 'invalid_argument', 'unexpected owner origin');
    for (const [k, v] of Object.entries(r.query ?? {})) url.searchParams.set(k, v);
    const headers: Record<string, string> = { authorization: `Bearer ${this.#token}`, accept: r.json === false ? 'application/octet-stream' : 'application/json' };
    if (typeof r.body === 'string') headers['content-type'] = 'application/json';
    else if (r.body) headers['content-type'] = 'application/octet-stream';
    let backoff = this.#retryDelay;
    for (let attempt = 0; ; attempt++) {
      if (r.signal?.aborted) throw aborted(r.signal);
      const timeout = AbortSignal.timeout(this.#timeout);
      const signal = r.signal ? AbortSignal.any([r.signal, timeout]) : timeout;
      try {
        const res = await this.#fetch(url.href, { method: r.method, headers, body: r.body ?? null, redirect: 'manual', signal });
        if (res.type === 'opaqueredirect' || (res.status >= 300 && res.status < 400)) {
          discard(res);
          throw new RegionalObjectsError('protocol', 'redirect_rejected', `${r.method} ${url.pathname} returned a redirect`, { status: res.status });
        }
        if (!res.ok) throw await httpError(res, r.method, url.pathname, this.#token);
        const value = await consume(res);
        signal.throwIfAborted();
        return value;
      } catch (cause) {
        if (r.signal?.aborted) throw aborted(r.signal);
        const error = timeout.aborted
          ? new RegionalObjectsError('timeout', 'request_timeout', `${r.method} ${url.pathname} timed out`, { retryable: true, cause })
          : cause instanceof RegionalObjectsError ? cause
          : new RegionalObjectsError('transport', 'transport_error', `${r.method} ${url.pathname} failed`, { retryable: true, cause });
        if (!error.retryable || attempt >= this.#retries) throw error;
        await delay(backoff, r.signal);
        backoff = Math.min(MAX_TIMER, backoff * 2);
      }
    }
  }

  /** @internal */
  json(r: Req): Promise<unknown> {
    return this.#request(r, async res => {
      const text = await res.text();
      try { return JSON.parse(text); }
      catch { throw new RegionalObjectsError('protocol', 'invalid_json', `${r.method} ${r.path} returned invalid JSON`, { status: res.status }); }
    });
  }

  /** @internal Full-file reads must match both the pinned root and the advertised byte count. */
  bytes(r: Req, root: string): Promise<Uint8Array> {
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

function invalidResponse(what: string): never {
  throw new RegionalObjectsError('protocol', 'invalid_response', `invalid ${what} response`);
}

function matches(re: RegExp, value: unknown): value is string {
  return typeof value === 'string' && re.test(value);
}

function checkRoot(root: unknown): Root {
  if (!record(root) || !matches(DIGEST, root.digest) || !integer(root.generation)) invalidResponse('workspace root');
  return { digest: root.digest, generation: root.generation };
}

function checkQueue(q: unknown): asserts q is QueueInfo {
  if (!record(q) || !matches(NAME, q.profile) || q.network !== 'none' || q.writable !== 'fork' ||
      !(q.image_digest === null || matches(DIGEST, q.image_digest)) ||
      ![q.timeout_seconds, q.memory_mib, q.queue_timeout_seconds, q.command_bytes, q.log_bytes].every(v => integer(v, 1))) {
    invalidResponse('queue');
  }
  const h = q.health;
  if (!record(h) || !['available', 'busy', 'unknown', 'unavailable'].some(v => h.status === v) ||
      !(h.worker_available === null || typeof h.worker_available === 'boolean') ||
      ![h.slots, h.running, h.queued].every(v => v === null || integer(v)) ||
      !(h.image_digest === null || matches(DIGEST, h.image_digest))) invalidResponse('queue health');
}

function checkJob(job: unknown, queue: string, id: string, request?: PreparedRequest): asserts job is Job {
  if (!record(job) || job.id !== id || job.queue !== queue ||
      !matches(NAME, job.workspace) || !matches(DIGEST, job.head) || !matches(NAME, job.profile) ||
      !['queued', 'running', 'succeeded', 'failed', 'expired', 'cancelled'].some(v => job.status === v) ||
      !integer(job.attempt) || typeof job.source_current !== 'boolean' ||
      !(job.image_digest === null || matches(DIGEST, job.image_digest))) invalidResponse('job');
  if (request && (request.workspace !== job.workspace || request.head !== job.head ||
      (request.profile !== undefined && request.profile !== job.profile) ||
      (request.image_digest !== undefined && job.image_digest !== null && request.image_digest !== job.image_digest))) {
    invalidResponse('job identity');
  }
  const { output, result, status } = job;
  // A completed job may have lost its output to retention. It must still have a result.
  if (status === 'succeeded' || status === 'failed') {
    if (output !== null) checkRoot(output);
    if (!record(result) || typeof result.text !== 'string' || !integer(result.exit_code) || result.exit_code > 255 ||
        result.ok !== (result.exit_code === 0) || (status === 'succeeded' && !result.ok)) invalidResponse('job result');
  } else if (output !== null || result !== null) invalidResponse('unfinished job');
}

export interface WriteOptions extends CallOptions {
  base: string;
  generation: number;
  /** Operation ID. Generated if omitted; reuse it to retry safely after a transport error. */
  id?: string;
}

export interface WriteResult { id: string; workspace: Root }

export class Workspace {
  readonly client: Client;
  readonly name: string;
  constructor(client: Client, name: string) { this.client = client; this.name = check(NAME, name, 'workspace name'); }

  get #path() { return `v1/workspaces/${this.name}`; }

  async get(o: CallOptions = {}): Promise<WorkspaceState> {
    const s = await this.client.json({ method: 'GET', path: this.#path, signal: o.signal });
    if (!record(s) || typeof s.empty !== 'boolean') invalidResponse('workspace');
    return { empty: s.empty, versions: s.versions, workspace: checkRoot(s.workspace) };
  }

  /** Pin the current root. Reads through the snapshot are verified against it. */
  async snapshot(o: CallOptions = {}): Promise<Snapshot> {
    const s = await this.get(o);
    return new Snapshot(this, s.workspace, s.empty);
  }

  /** Read a file at a pinned head digest. */
  read(path: string, head: string, o: CallOptions = {}): Promise<Uint8Array> {
    checkPath(path);
    check(DIGEST, head, 'head digest');
    return this.client.bytes({ method: 'GET', path: `${this.#path}/files`, query: { head, path }, signal: o.signal }, head);
  }

  /** Atomically replace one file. Fails with HTTP 409 if `base`/`generation` are stale. */
  write(path: string, data: Bytes, o: WriteOptions): Promise<WriteResult> {
    const id = check(NAME, o.id ?? newId(), 'operation id');
    return withId(id, async () => {
      checkPath(path);
      check(DIGEST, o.base, 'base digest');
      if (!Number.isSafeInteger(o.generation) || o.generation < 0) throw new RegionalObjectsError('invalid', 'invalid_argument', 'invalid generation');
      const next = o.generation + 1;
      const body = toBytes(data);
      if (body.byteLength > MAX_FILE_BYTES) throw new RegionalObjectsError('invalid', 'too_large', 'file exceeds 8 MiB single-request limit');
      const r = await this.client.json({
        method: 'PUT', path: `${this.#path}/files`, body, signal: o.signal,
        query: { id, base: o.base, generation: String(o.generation), path },
      });
      if (!record(r) || r.accepted !== true) throw new RegionalObjectsError('protocol', 'not_accepted', 'write was not accepted');
      const workspace = checkRoot(r.workspace);
      if (workspace.generation !== next) invalidResponse('write generation');
      return { id, workspace };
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
  }

  get name(): string { return this.workspace.name; }

  read(path: string, o: CallOptions = {}): Promise<Uint8Array> { return this.workspace.read(path, this.digest, o); }
  async text(path: string, o: CallOptions = {}): Promise<string> { return new TextDecoder().decode(await this.read(path, o)); }

  /** Write on top of this snapshot and return the resulting snapshot. */
  async write(path: string, data: Bytes, o: CallOptions & { id?: string } = {}): Promise<Snapshot> {
    const r = await this.workspace.write(path, data, { ...o, base: this.digest, generation: this.generation });
    return new Snapshot(this.workspace, r.workspace, false);
  }
}

type PreparedRequest = Readonly<Omit<JobRequest, 'profile'> & { profile?: string }>;

/** A named workspace needs an explicit digest. A snapshot already pins it. */
export type SubmitInput = ({ workspace: string; head: string } | { workspace: Snapshot; head?: never }) & {
  command: string;
  /** Defaults to the queue's profile, frozen on the first successful lookup. */
  profile?: string;
  image_digest?: string;
  /** Job ID. Generated if omitted. */
  id?: string;
}

export class Queue {
  readonly client: Client;
  readonly name: string;
  constructor(client: Client, name: string) { this.client = client; this.name = check(QUEUE_NAME, name, 'queue name'); }

  async info(o: CallOptions = {}): Promise<QueueInfo> {
    const info = await this.client.json({ method: 'GET', path: `v1/jobs/${this.name}`, signal: o.signal });
    checkQueue(info);
    return info;
  }

  /** Build a handle without sending anything. `handle.id` is available immediately. */
  prepare(input: SubmitInput): JobHandle {
    const source = input.workspace;
    if (source instanceof Snapshot && input.head !== undefined) throw new RegionalObjectsError('invalid', 'invalid_argument', 'snapshot already pins the head');
    return new JobHandle(this, input.id ?? newId(), {
      workspace: source instanceof Snapshot ? source.name : source,
      head: source instanceof Snapshot ? source.digest : input.head ?? '',
      command: input.command, network: 'none', writable: 'fork',
      ...(input.profile !== undefined && { profile: input.profile }),
      ...(input.image_digest !== undefined && { image_digest: input.image_digest }),
    });
  }

  /**
   * Create a job. Safe to retry: on failure `err.id` holds the job ID; resume with
   * `queue.job(err.id)` or resubmit the same input with `id: err.id`.
   */
  async submit(input: SubmitInput, o: CallOptions = {}): Promise<JobHandle> {
    const h = this.prepare(input);
    await h.submit(o);
    return h;
  }

  /** Attach to an existing job by ID (e.g. after a restart). */
  job(id: string): JobHandle { return new JobHandle(this, id); }
}

export interface WaitOptions extends CallOptions {
  /** Overall bound. Default 15 minutes. */
  timeoutMs?: number;
  /** First poll interval; grows ×1.5 up to maxIntervalMs. Default 500 ms. */
  intervalMs?: number;
  maxIntervalMs?: number;
  /** Cancel the job (best effort) if the wait times out or is aborted. Default false. */
  cancelOnExit?: boolean;
}

export class JobHandle {
  readonly queue: Queue;
  readonly id: string;
  #body: PreparedRequest | undefined;
  #last: Job | undefined;

  constructor(queue: Queue, id: string, body?: PreparedRequest) {
    this.queue = queue;
    this.id = check(NAME, id, 'job id');
    if (body) {
      check(NAME, body.workspace, 'workspace name');
      check(DIGEST, body.head, 'head digest');
      if (body.profile !== undefined) check(NAME, body.profile, 'profile');
      if (body.image_digest !== undefined) check(DIGEST, body.image_digest, 'image digest');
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

  /** POST the job. Idempotent: repeated calls send the same ID and body. */
  submit(o: CallOptions = {}): Promise<Job> {
    return withId(this.id, async () => {
      const body = this.#body;
      if (!body) throw new RegionalObjectsError('invalid', 'invalid_argument', 'handle has no request body; it was attached by ID');
      if (body.profile === undefined) {
        const { profile } = await this.queue.info(o);
        // A concurrent submit may already have pinned this handle's profile.
        if (this.#body === body) this.#body = Object.freeze({ ...body, profile });
      }
      return this.#job('POST', o, JSON.stringify(this.#body));
    });
  }

  inspect(o: CallOptions = {}): Promise<Job> { return withId(this.id, () => this.#job('GET', o)); }
  cancel(o: CallOptions = {}): Promise<Job> { return withId(this.id, () => this.#job('DELETE', o)); }

  /** Poll until the job reaches a terminal status, bounded by `timeoutMs`. */
  wait(o: WaitOptions = {}): Promise<Job> {
    return withId(this.id, async () => {
      const timeout = timer(o.timeoutMs ?? 15 * 60_000, 'timeoutMs');
      const max = timer(o.maxIntervalMs ?? 5_000, 'maxIntervalMs');
      let interval = Math.min(max, timer(o.intervalMs ?? 500, 'intervalMs'));
      const controller = new AbortController();
      const alarm = setTimeout(() => controller.abort(), timeout);
      const signal = o.signal ? AbortSignal.any([controller.signal, o.signal]) : controller.signal;
      let lastFailure: RegionalObjectsError | undefined;
      try {
        for (;;) {
          try {
            const job = await this.inspect({ signal });
            if (TERMINAL.has(job.status)) return job;
            lastFailure = undefined;
          } catch (e) {
            if (!(e instanceof RegionalObjectsError) || !e.retryable) throw e;
            lastFailure = e;
          }
          await delay(interval, signal);
          interval = Math.min(max, interval * 1.5);
        }
      } catch (cause) {
        if (!signal.aborted) throw cause;
        const err = controller.signal.aborted
          ? new RegionalObjectsError('timeout', 'wait_timeout', `job ${this.id} not finished after wait timeout (last status ${this.last?.status ?? 'unknown'})`,
              { retryable: true, cause: lastFailure })
          : aborted(signal);
        err.job = this.last;
        // Use a fresh signal. A stalled DELETE must not extend the wait deadline.
        if (o.cancelOnExit) void this.cancel().catch(() => undefined);
        throw err;
      } finally {
        clearTimeout(alarm);
      }
    });
  }

  /** Read an artifact from the job's output root. Requires a job with output. */
  read(path: string, o: CallOptions = {}): Promise<Uint8Array> {
    return withId(this.id, async () => {
      checkPath(path);
      const job = this.last?.output ? this.last : await this.inspect(o);
      if (!job.output) throw new RegionalObjectsError('invalid', 'no_output', `job ${this.id} has no output (status ${job.status})`);
      return this.queue.client.bytes({ method: 'GET', path: `${this.#path}/files`, query: { path }, signal: o.signal }, job.output.digest);
    });
  }

  async text(path: string, o: CallOptions = {}): Promise<string> { return new TextDecoder().decode(await this.read(path, o)); }

  async #job(method: string, o: CallOptions, body?: string): Promise<Job> {
    const job = await this.queue.client.json({ method, path: this.#path, signal: o.signal, ...(body !== undefined && { body }) });
    checkJob(job, this.queue.name, this.id, this.#body);
    const prior = this.#last;
    if (prior && (prior.workspace !== job.workspace || prior.head !== job.head || prior.profile !== job.profile ||
        (prior.image_digest && job.image_digest && prior.image_digest !== job.image_digest) ||
        (prior.output && job.output && prior.output.digest !== job.output.digest))) invalidResponse('job identity');
    if (job.output) Object.freeze(job.output);
    if (job.result) Object.freeze(job.result);
    this.#last = Object.freeze(job);
    return this.#last;
  }
}
