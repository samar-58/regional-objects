import { Schema } from 'effect';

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

export type Bytes = Uint8Array | ArrayBuffer | string;

export const Digest = Schema.String.check(Schema.isPattern(/^[0-9a-f]{64}$/));
export const Name = Schema.String.check(Schema.isPattern(/^[A-Za-z0-9_-]{1,64}$/));
export const QueueName = Schema.String.check(Schema.isPattern(/^[A-Za-z0-9_-]{1,60}$/));
const Positive = Schema.Natural.check(Schema.isGreaterThan(0));

export const Root = Schema.Struct({ digest: Digest, generation: Schema.Natural });
export type Root = typeof Root.Type;

const Origin = Schema.NullOr(Schema.Struct({
  repository: Schema.String, branch: Schema.String, commit: Schema.String, digest: Digest,
}));

export const WorkspaceState = Schema.Struct({
  workspace: Root,
  empty: Schema.Boolean,
  versions: Schema.NullOr(Schema.Struct({
    recent: Schema.Array(Digest),
    checkpoints: Schema.Record(Schema.String, Schema.Struct({ ...Root.fields, origin: Origin })),
    origin: Origin,
  })),
});
export type WorkspaceState = typeof WorkspaceState.Type;

export const QueueInfo = Schema.Struct({
  profile: Name,
  /** Operator pin. Worker health separately describes the currently observed image. */
  image_digest: Schema.NullOr(Digest),
  network: Schema.Literal('none'),
  writable: Schema.Literal('fork'),
  timeout_seconds: Positive,
  memory_mib: Positive,
  queue_timeout_seconds: Positive,
  command_bytes: Positive,
  log_bytes: Positive,
  health: Schema.Struct({
    status: Schema.Literals(['available', 'busy', 'unknown', 'unavailable']),
    worker_available: Schema.NullOr(Schema.Boolean),
    slots: Schema.NullOr(Schema.Natural),
    running: Schema.NullOr(Schema.Natural),
    queued: Schema.NullOr(Schema.Natural),
    image_digest: Schema.NullOr(Digest),
  }),
});
export type QueueInfo = typeof QueueInfo.Type;
export type HealthStatus = QueueInfo['health']['status'];

export interface JobRequest {
  workspace: string;
  head: string;
  profile: string;
  command: string;
  network?: 'none';
  writable?: 'fork';
  image_digest?: string;
}

export const Job = Schema.Struct({
  id: Name,
  queue: QueueName,
  workspace: Name,
  head: Digest,
  profile: Name,
  status: Schema.Literals(['queued', 'running', 'succeeded', 'failed', 'cancelled', 'expired']),
  source_current: Schema.Boolean,
  output: Schema.NullOr(Root),
  result: Schema.NullOr(Schema.Struct({
    text: Schema.String,
    exit_code: Schema.Natural.check(Schema.isLessThanOrEqualTo(255)),
    ok: Schema.Boolean,
  })),
  image_digest: Schema.NullOr(Digest),
  attempt: Schema.Natural,
});
export type Job = typeof Job.Type;
export type JobStatus = Job['status'];

export type ErrorKind = 'http' | 'transport' | 'protocol' | 'timeout' | 'aborted' | 'invalid';

export class RegionalObjectsError extends Error {
  readonly _tag = 'RegionalObjectsError';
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

export interface WriteOptions extends CallOptions {
  base: string;
  generation: number;
  /** Operation ID. Generated if omitted; reuse it to retry safely after a transport error. */
  id?: string;
}

export interface WriteResult { id: string; workspace: Root }

export type PreparedRequest = Readonly<Omit<JobRequest, 'profile'> & { profile?: string }>;

/** A named workspace needs an explicit digest. A snapshot already pins it. */
export type SubmitInput<S> = ({ workspace: string; head: string } | { workspace: S; head?: never }) & {
  command: string;
  /** Defaults to the queue's profile, frozen on the first successful lookup. */
  profile?: string;
  image_digest?: string;
  /** Job ID. Generated if omitted. */
  id?: string;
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
