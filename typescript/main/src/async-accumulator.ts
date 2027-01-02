import type { Clock } from "./clock.js";
import type {
  Awaitable,
  CallOptions,
  CloseOptions,
  ConcurrencyCallOptions,
  ConfigurationWarning,
  Controller,
  ControllerState,
  OwnerOptions,
  QueueOptions,
} from "./controller.js";
import type { Duration } from "./duration.js";
import type {
  CancellationReason,
  CloseError,
  LimitfulError,
  TaskFailed,
} from "./errors.js";
import { Batcher } from "./internal/accumulator/batcher.js";
import { readAccumulatorOptions } from "./internal/accumulator/options.js";
import { announceWarnings } from "./internal/options.js";
import { requireFunction } from "./internal/validate.js";
import type { LimitfulPromise, LimitfulResult, Result } from "./result.js";

export type BatchContext = Readonly<{
  batchId: string;
  /**
   * Aborted when the batch times out, the accumulator stops running work, or the
   * controller gives up on the batch. Its `reason` is a `LimitfulException` whose
   * `error` is a {@link BatchStoppedError}, or the controller's own error if the
   * controller stopped the batch itself.
   */
  signal: AbortSignal;
}>;

/** Why the signal of a batch aborted. */
export type BatchStoppedError = Readonly<{
  type: "batch-stopped";
  batchId: string;
  /** `controller` means that the controller answered before the batch had ended. */
  by: "batch-timeout" | "shutdown" | "controller";
}>;

/**
 * Handles a whole batch in one call and returns one {@link Result} per input. It
 * may be wrapped by `withRetry` or a controller.
 *
 * Never await `flush()` or `close()` of the same accumulator in here. They wait
 * for this call to end, so neither would.
 */
export type BatchFunction<
  Input extends object,
  Value,
  Failure extends object,
> = (
  inputs: readonly Readonly<Input>[],
  context: BatchContext,
) => Awaitable<
  | readonly Result<Value, Failure>[]
  | LimitfulResult<readonly Result<Value, Failure>[], object>
>;

/** What to do with an item that is heavier than a whole batch may be. */
export type OverMaxPolicy =
  | Readonly<{ type: "reject" }>
  /** The only case in which a batch exceeds `maxBatchWeight`. */
  | Readonly<{ type: "run-alone" }>;

/** When a batch is full. With both bounds, the one reached first closes it. */
export type BatchBounds<Input extends object> =
  | Readonly<{
      maxBatchSize: number;
      weight?: never;
      maxBatchWeight?: never;
      overMax?: never;
    }>
  | Readonly<{
      maxBatchSize?: number | undefined;
      /** The weight of an item: a whole number of at least 1. It runs once per item, when it is submitted. */
      weight: (input: Readonly<Input>) => number;
      /** An item that does not fit opens the next batch, which starts at once if a slot is free. */
      maxBatchWeight: number;
      /** Defaults to rejecting the item. */
      overMax?: OverMaxPolicy | undefined;
    }>;

/** How results find their inputs. */
export type Correlation<Input extends object, Value, Failure extends object> =
  /** By position. `fail-missing` accepts too few results and fails only the inputs without one. */
  | Readonly<{
      type: "positional";
      mismatch?: "fail-batch" | "fail-missing" | undefined;
    }>
  /** By key, in any order. Inputs with equal keys may share one result. */
  | Readonly<{
      type: "keyed";
      inputKey: (input: Readonly<Input>) => string;
      outputKey: (value: Value) => string;
      /** Needed if the batch function returns failures for single items. */
      errorKey?: ((error: Failure) => string) | undefined;
    }>;

/** What a compensation function learns about a batch that ended after callers had given up on it. */
export type CompensationContext<
  Input extends object,
  Value,
  Failure extends object,
> = Readonly<{
  batchId: string;
  /** The items whose callers stopped waiting after the batch had started. */
  items: readonly Readonly<{
    jobId: string;
    input: Readonly<Input>;
    /** The late result. Undefined if the batch failed. */
    result: Result<Value, Failure> | undefined;
  }>[];
  /** What ended the whole batch early, if anything did. */
  interruptedBy: BatchStoppedError["by"] | undefined;
  /** Why the batch failed in the end, or undefined if it succeeded. */
  error: BatchError | undefined;
}>;

export type AsyncAccumulatorOptions<
  Input extends object,
  Value,
  Failure extends object,
> = BatchBounds<Input> &
  Omit<QueueOptions, "executionTimeout"> &
  OwnerOptions &
  Readonly<{
    /** How long the first item waits for others when nothing else is going on. */
    accumulationInterval: Duration;
    /** Defaults to 1. While all are busy, items gather for the next one. */
    maxConcurrentBatches?: number | undefined;
    /** Releases a caller this long after its batch started. The batch goes on. */
    itemExecutionTimeout?: Duration | undefined;
    /** Releases all callers of a batch and aborts its signal. */
    batchExecutionTimeout?: Duration | undefined;
    /** Defaults to `positional`. */
    correlation?: Correlation<Input, Value, Failure> | undefined;
    /**
     * Cleans up after a batch whose callers timed out or cancelled while it ran.
     * It runs once, when that batch has really ended. The work may or may not have happened.
     * Never await `close()` in here: it waits for this function.
     */
    compensate?:
      | ((
          context: CompensationContext<Input, Value, Failure>,
        ) => Awaitable<void>)
      | undefined;
    /**
     * Every batch is one job of this controller. It is borrowed, and stays open.
     * A batch that fails is a failed job there, as `task-threw`. Its `cause` is a
     * `LimitfulException` with the batch's `error` and, as `cause`, what the batch
     * function threw.
     *
     * To retry, put `withRetry` around the batch function. All attempts are then
     * one job, which keeps its slot between them. A controller that repeats the
     * job does not repeat the batch: it gets the same failure again.
     */
    controller?: BatchController | undefined;
    clock?: Clock | undefined;
  }>;

/** A rate or throughput controller. */
export type BatchController = Pick<
  Controller<unknown, Readonly<{ type: string }>, ConcurrencyCallOptions>,
  "wrap"
>;

/** A failure of a whole batch. Every item in it gets the same error. */
export type BatchError =
  /** The batch function threw, or the controller refused or stopped the batch. */
  | Readonly<{ type: "batch-failed"; batchId: string; cause: unknown }>
  /** The batch function did not return one usable result per item. */
  | Readonly<{
      type: "batch-contract-violated";
      batchId: string;
      reason: string;
    }>;

export type AccumulatorError =
  | BatchError
  | Extract<
      LimitfulError,
      {
        type:
          | "queue-full"
          | "waiting-room-full"
          | "controller-closed"
          | "invalid-call-options";
      }
    >
  | Readonly<{
      type: "timed-out";
      stage: "pre-admission" | "queue-wait" | "execution" | "batch-execution";
      jobId: string;
    }>
  | Readonly<{
      type: "cancelled";
      stage: "pre-admission" | "queued" | "executing";
      reason: CancellationReason;
      jobId: string;
    }>
  | Readonly<{
      type: "item-too-heavy";
      jobId: string;
      weight: number;
      maxBatchWeight: number;
    }>
  /** The weight function threw, or returned something other than a whole number of at least 1. */
  | Readonly<{
      type: "invalid-weight";
      jobId: string;
      reason: string;
      cause?: unknown;
    }>;

/** What closed a batch. `backlog` means that it was waiting for a free batch slot. */
export type BatchTrigger =
  "size" | "weight" | "interval" | "backlog" | "flush" | "shutdown";

type EventEnvelope = Readonly<{ occurredAt: number }>;

export type AccumulatorEvent =
  | (EventEnvelope &
      Readonly<{ type: "item-queued"; jobId: string; queueDepth: number }>)
  | (EventEnvelope &
      Readonly<{
        type: "item-rejected";
        jobId: string;
        reason: AccumulatorError["type"];
      }>)
  | (EventEnvelope &
      Readonly<{
        type: "item-finished";
        jobId: string;
        outcome: "succeeded" | "failed" | "cancelled" | "timed-out";
        error?: AccumulatorError | TaskFailed<object>;
      }>)
  | (EventEnvelope &
      Readonly<{
        type: "batch-started";
        batchId: string;
        size: number;
        weight: number;
        trigger: BatchTrigger;
      }>)
  | (EventEnvelope &
      Readonly<{
        /** The batch function has really ended. */
        type: "batch-finished";
        batchId: string;
        durationMs: number;
        error?: BatchError;
      }>)
  | (EventEnvelope &
      Readonly<{
        type: "compensation-failed";
        batchId: string;
        jobIds: readonly string[];
        error: unknown;
      }>)
  | (EventEnvelope &
      Readonly<{
        type: "accumulator-state-changed";
        from: ControllerState;
        to: ControllerState;
      }>);

export type AccumulatorSnapshot = Readonly<{
  state: ControllerState;
  /** Items whose batch has not started, also while the controller holds it back. */
  queued: number;
  /** Their total weight. Without a `weight` function, every item weighs 1. */
  queuedWeight: number;
  waitingForQueue: number;
  /** Batches that have started and not ended. */
  inFlightBatches: number;
  totals: Readonly<{
    accepted: number;
    rejected: number;
    succeeded: number;
    failed: number;
    cancelled: number;
    timedOut: number;
    /** Batches whose function was called. */
    batches: number;
  }>;
}>;

/** The caller's signal stopped waiting for `flush()`. The batches keep running. */
export type FlushError = Readonly<{ type: "flush-cancelled" }>;

/** Collects single items into batches and gives every caller its own result. */
export interface AsyncAccumulator<
  Input extends object,
  Value,
  Failure extends object,
> {
  readonly warnings: readonly ConfigurationWarning[];
  /** Adds one item. An error the batch function returned for it arrives as `task-failed`. */
  submit(
    input: Readonly<Input>,
    options?: Pick<CallOptions, "id" | "signal">,
  ): LimitfulPromise<Value, TaskFailed<Failure> | AccumulatorError>;
  /**
   * Sends everything that is queued without waiting for more, and resolves when
   * every item submitted so far has its result. Results go to their own callers.
   *
   * While all batch slots are busy, there is nothing to send yet: items that
   * arrive before a slot is free may still join the same batch.
   */
  flush(
    options?: Readonly<{ signal?: AbortSignal | undefined }>,
  ): LimitfulPromise<void, FlushError>;
  snapshot(): AccumulatorSnapshot;
  subscribe(listener: (event: AccumulatorEvent) => void): () => void;
  /** `drain` flushes what is queued. `cancel-pending` cancels it. Waits for running batches and compensation. */
  close(options?: CloseOptions): LimitfulPromise<void, CloseError>;
}

/**
 * Creates an accumulator that calls `batch` once for many submitted items.
 *
 * A batch starts when it is full or when `accumulationInterval` has passed since
 * its first item. While all batch slots are busy, items gather, and the next
 * batch starts as soon as a slot is free.
 */
export function createAsyncAccumulator<
  Input extends object,
  Value,
  Failure extends object,
>(
  batch: BatchFunction<Input, Value, Failure>,
  options: AsyncAccumulatorOptions<Input, Value, Failure>,
): AsyncAccumulator<Input, Value, Failure> {
  requireFunction("The batch function", batch);
  const { owner, settings, warnings } = readAccumulatorOptions(options);
  const batcher = new Batcher(
    batch as unknown as BatchFunction<object, unknown, object>,
    settings,
    owner,
  );
  return Object.freeze({
    warnings: announceWarnings(warnings, owner),
    submit: (
      input: Readonly<Input>,
      callOptions?: Pick<CallOptions, "id" | "signal">,
    ) =>
      batcher.submit(input, callOptions) as LimitfulPromise<
        Value,
        TaskFailed<Failure> | AccumulatorError
      >,
    flush: (flushOptions?: Readonly<{ signal?: AbortSignal | undefined }>) =>
      batcher.flush(flushOptions?.signal),
    snapshot: () => batcher.snapshot(),
    subscribe: (listener: (event: AccumulatorEvent) => void) =>
      batcher.events.subscribe(listener),
    close: (closeOptions?: CloseOptions) => batcher.close(closeOptions),
  });
}
