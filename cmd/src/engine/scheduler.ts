/// <reference lib="esnext.disposable" />
// Typed wrapper around the wasm scheduling engine. It owns the JSON conversion and
// the wasm memory: call `free()` (or use `using`) when a scheduler or accumulator is done.

import { loadEngine, type WasmAccumulatorHandle, type WasmSchedulerHandle } from './wasm.js';

/** An error reported by the engine (bad config, unknown job, invalid event). */
export class EngineError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'EngineError';
  }
}

/** How one attempt ended, as the host reports it. Cancellation is terminal. */
export type Outcome =
  | { kind: 'exit'; code: number }
  | { kind: 'timeout' }
  | { kind: 'spawn_error' }
  | { kind: 'cancelled' };

/** Final result of a job or batch. */
export type JobResult = 'success' | 'failed' | 'cancelled' | 'not_started';

/** One `[[retry]]` entry. Delays are milliseconds; `attempts` includes the first run. */
export interface RetryPolicy {
  attempts: number;
  delay_ms?: number;
  backoff?: 'fixed' | 'exponential';
  max_delay_ms?: number;
  retry_on?: number[];
}

/** At most `count` starts in any window of `per_ms`. */
export interface RateSpec {
  count: number;
  per_ms: number;
}

/** Index in `groups` is the group id passed to `submit`. */
export interface GroupConfig {
  name: string;
  concurrency: number;
}

export interface SchedulerConfig {
  /** Overall ceiling on running jobs (at least 1). */
  concurrency: number;
  rate?: RateSpec;
  groups?: GroupConfig[];
  keep_going?: boolean;
  /** Index in this list is the retry policy id passed to `submit`. */
  retry_policies?: RetryPolicy[];
  seed?: number;
  /** Ask the host for a permit (`request_permit`) before every start. */
  permits?: boolean;
}

/** Effective limits the host may change while running (loose synchronization). */
export interface Limits {
  concurrency?: number;
  groups?: number[];
  rate?: RateSpec;
}

export type Action =
  | { kind: 'start'; job: number; attempt: number; group: number }
  | { kind: 'request_permit'; job: number; attempt: number; group: number }
  | { kind: 'wait_until'; at_ms: number }
  | {
      kind: 'retry_scheduled';
      job: number;
      failed_attempt: number;
      next_attempt: number;
      delay_ms: number;
    }
  | {
      kind: 'job_done';
      job: number;
      result: JobResult;
      attempts: number;
      last_outcome: Outcome | null;
    }
  | { kind: 'stopped_launching' }
  | { kind: 'idle' };

export interface SchedulerStats {
  queued: number;
  running: number;
  waiting_retry: number;
  done: number;
  failed: number;
  cancelled: number;
  not_started: number;
}

export interface AccumulatorConfig {
  /** Quiet time after the last input before a batch runs; `null` = only `max` and close flush. */
  window_ms: number | null;
  max: number;
  retry_policy?: RetryPolicy;
  seed?: number;
  permits?: boolean;
}

export type BatchAction =
  | { kind: 'run_batch'; batch: number; attempt: number; items: string[] }
  | { kind: 'request_permit'; batch: number; attempt: number }
  | { kind: 'wait_until'; at_ms: number }
  | {
      kind: 'retry_scheduled';
      batch: number;
      failed_attempt: number;
      next_attempt: number;
      delay_ms: number;
    }
  | {
      kind: 'batch_done';
      batch: number;
      result: JobResult;
      attempts: number;
      last_outcome: Outcome | null;
    }
  | { kind: 'idle' };

export interface AccumulatorStats {
  pending: number;
  running: number;
  waiting_retry: number;
  done: number;
  failed: number;
  cancelled: number;
  not_started: number;
  discarded_items: number;
}

// ------------------------------------------------------------------ plumbing

const MAX_U32 = 0xffff_ffff;
const MAX_I32 = 0x7fff_ffff;

function u32(value: number, what: string): number {
  if (!Number.isInteger(value) || value < 0 || value > MAX_U32) {
    throw new EngineError(
      `${what} must be an integer from 0 to ${String(MAX_U32)}, got ${String(value)}`,
    );
  }
  return value;
}

/** A group or policy index, or -1 for none. */
function index(value: number, what: string): number {
  if (!Number.isInteger(value) || value < -1 || value > MAX_I32) {
    throw new EngineError(`${what} must be an integer index or -1, got ${String(value)}`);
  }
  return value;
}

/** A seed must be a safe non-negative integer: anything else would lose digits in JSON. */
function checkSeed(seed: number | undefined): void {
  if (seed !== undefined && !(Number.isSafeInteger(seed) && seed >= 0)) {
    throw new EngineError(
      `seed must be a non-negative safe integer (0 to ${String(Number.MAX_SAFE_INTEGER)}), got ${String(seed)}`,
    );
  }
}

function isErrorReply(value: unknown): value is { kind: 'error'; message: string } {
  return (
    typeof value === 'object' &&
    value !== null &&
    (value as { kind?: unknown }).kind === 'error' &&
    typeof (value as { message?: unknown }).message === 'string'
  );
}

/** Parses an engine reply; throws `EngineError` when it is the error object. */
function decode(reply: string): unknown {
  let parsed: unknown;
  try {
    parsed = JSON.parse(reply);
  } catch (cause) {
    throw new EngineError('the engine returned a reply that is not JSON', { cause });
  }
  if (isErrorReply(parsed)) throw new EngineError(parsed.message);
  return parsed;
}

const asActions = (reply: string): Action[] => decode(reply) as Action[];
const asBatchActions = (reply: string): BatchAction[] => decode(reply) as BatchAction[];
const asSchedulerStats = (reply: string): SchedulerStats => decode(reply) as SchedulerStats;
const asAccumulatorStats = (reply: string): AccumulatorStats => decode(reply) as AccumulatorStats;

function guard<T>(fn: () => T): T {
  try {
    return fn();
  } catch (e) {
    if (e instanceof EngineError) throw e;
    // The constructors throw a plain Error carrying the validation message.
    throw new EngineError(e instanceof Error ? e.message : String(e), { cause: e });
  }
}

class Handle<H extends { free(): void }> {
  #handle: H | undefined;
  constructor(
    handle: H,
    private readonly name: string,
  ) {
    this.#handle = handle;
  }
  get live(): H {
    if (!this.#handle) throw new EngineError(`this ${this.name} was already freed`);
    return this.#handle;
  }
  free(): void {
    const handle = this.#handle;
    this.#handle = undefined;
    handle?.free();
  }
}

// ----------------------------------------------------------------- scheduler

/** The job scheduler behind `each` and `retry`. Every method returns the decisions to carry out. */
export class Scheduler implements Disposable {
  readonly #h: Handle<WasmSchedulerHandle>;

  /** @internal use `createScheduler`. */
  constructor(handle: WasmSchedulerHandle) {
    this.#h = new Handle(handle, 'scheduler');
  }

  /** Queue a job. `group` and `retryPolicy` are indexes into the config, or -1 for none. */
  submit(now: number, job: number, group = -1, retryPolicy = -1): Action[] {
    const args = [
      u32(job, 'job'),
      index(group, 'group'),
      index(retryPolicy, 'retryPolicy'),
    ] as const;
    return guard(() => asActions(this.#h.live.submit(now, ...args)));
  }

  /** An attempt ended. */
  jobFinished(now: number, job: number, outcome: Outcome): Action[] {
    const id = u32(job, 'job');
    return guard(() => asActions(this.#h.live.job_finished(now, id, JSON.stringify(outcome))));
  }

  permitGranted(now: number, job: number): Action[] {
    const id = u32(job, 'job');
    return guard(() => asActions(this.#h.live.permit_granted(now, id)));
  }

  permitDenied(now: number, job: number, retryAfterMs: number): Action[] {
    const id = u32(job, 'job');
    return guard(() => asActions(this.#h.live.permit_denied(now, id, retryAfterMs)));
  }

  /** Change the effective limits; values are clamped to `1..=configured`. */
  setLimits(now: number, limits: Limits): Action[] {
    return guard(() => asActions(this.#h.live.set_limits(now, JSON.stringify(limits))));
  }

  /** Call when the timer armed by the last `wait_until` fires. */
  tick(now: number): Action[] {
    return guard(() => asActions(this.#h.live.tick(now)));
  }

  /** No more jobs will be submitted. */
  closeInput(now: number): Action[] {
    return guard(() => asActions(this.#h.live.close_input(now)));
  }

  /** Ctrl+C: discard queued and waiting jobs; report running ones as `cancelled`. */
  cancelAll(now: number): Action[] {
    return guard(() => asActions(this.#h.live.cancel_all(now)));
  }

  stats(): SchedulerStats {
    return guard(() => asSchedulerStats(this.#h.live.stats()));
  }

  /** Releases the wasm memory. Safe to call twice. */
  free(): void {
    this.#h.free();
  }

  [Symbol.dispose](): void {
    this.free();
  }
}

/** Creates a scheduler (loads the wasm engine on first use). Throws `EngineError` on a bad config. */
export async function createScheduler(config: SchedulerConfig): Promise<Scheduler> {
  checkSeed(config.seed);
  const engine = await loadEngine();
  return guard(() => new Scheduler(new engine.WasmScheduler(JSON.stringify(config))));
}

// -------------------------------------------------------------- accumulator

/** The batch accumulator behind `limitful batch`. */
export class Accumulator implements Disposable {
  readonly #h: Handle<WasmAccumulatorHandle>;

  /** @internal use `createAccumulator`. */
  constructor(handle: WasmAccumulatorHandle) {
    this.#h = new Handle(handle, 'accumulator');
  }

  /** A new input. Duplicates of waiting inputs are absorbed but restart the quiet window. */
  add(now: number, item: string): BatchAction[] {
    return guard(() => asBatchActions(this.#h.live.add(now, item)));
  }

  tick(now: number): BatchAction[] {
    return guard(() => asBatchActions(this.#h.live.tick(now)));
  }

  /** No more input: what is waiting flushes. */
  closeInput(now: number): BatchAction[] {
    return guard(() => asBatchActions(this.#h.live.close_input(now)));
  }

  /** An attempt of `batch` ended. */
  batchFinished(now: number, batch: number, outcome: Outcome): BatchAction[] {
    const id = u32(batch, 'batch');
    return guard(() =>
      asBatchActions(this.#h.live.batch_finished(now, id, JSON.stringify(outcome))),
    );
  }

  permitGranted(now: number, batch: number): BatchAction[] {
    const id = u32(batch, 'batch');
    return guard(() => asBatchActions(this.#h.live.permit_granted(now, id)));
  }

  permitDenied(now: number, batch: number, retryAfterMs: number): BatchAction[] {
    const id = u32(batch, 'batch');
    return guard(() => asBatchActions(this.#h.live.permit_denied(now, id, retryAfterMs)));
  }

  /** Ctrl+C: discard waiting inputs, stop retrying; report a running batch as `cancelled`. */
  cancel(now: number): BatchAction[] {
    return guard(() => asBatchActions(this.#h.live.cancel(now)));
  }

  stats(): AccumulatorStats {
    return guard(() => asAccumulatorStats(this.#h.live.stats()));
  }

  /** Releases the wasm memory. Safe to call twice. */
  free(): void {
    this.#h.free();
  }

  [Symbol.dispose](): void {
    this.free();
  }
}

/** Creates an accumulator (loads the wasm engine on first use). Throws `EngineError` on a bad config. */
export async function createAccumulator(config: AccumulatorConfig): Promise<Accumulator> {
  checkSeed(config.seed);
  // `window_ms` is required: JSON.stringify would silently drop an undefined one,
  // which must not quietly turn the quiet window off. `null` is the explicit "off".
  const windowMs: unknown = config.window_ms;
  if (windowMs !== null && typeof windowMs !== 'number') {
    throw new EngineError(
      'window_ms is required: a number of milliseconds, or null to turn the quiet window off',
    );
  }
  const payload = { ...config, window_ms: windowMs };
  const engine = await loadEngine();
  return guard(() => new Accumulator(new engine.WasmAccumulator(JSON.stringify(payload))));
}
