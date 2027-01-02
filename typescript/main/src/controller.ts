import type { Clock } from "./clock.js";
import type { Duration } from "./duration.js";
import type {
  CloseError,
  GroupCapacityError,
  GroupRoutingError,
  LimitfulError,
  TaskFailed,
} from "./errors.js";
import type { LimitfulPromise, Result } from "./result.js";
import type {
  SynchronizationScope,
  SynchronizationSnapshot,
} from "./synchronization/types.js";

export type Awaitable<Value> = Value | PromiseLike<Value>;

/** What a running task may know about its own call. */
export type TaskContext = Readonly<{
  jobId: string;
  /** Aborted when the caller cancels, the execution times out, or the controller stops running work. */
  signal: AbortSignal;
}>;

/** A function to control. It takes exactly one object, and may use the {@link TaskContext}. */
export type Task<Input extends object, Value> = (
  input: Readonly<Input>,
  context: TaskContext,
) => Awaitable<Value>;

/** A function that reports its expected failures as a {@link Result}. */
export type ResultTask<Input extends object, Value, Failure extends object> = (
  input: Readonly<Input>,
  context: TaskContext,
) => Awaitable<Result<Value, Failure>>;

/** The latest acceptable start of a call, measured from its submission. */
export type StartDeadline = Readonly<{ type: "within"; duration: Duration }>;

/** The call must start within `duration` of being submitted, or not at all. */
export const startWithin = (duration: Duration): StartDeadline =>
  Object.freeze({ type: "within", duration });

/** Optional scheduling metadata of one call. */
export type CallOptions = Readonly<{
  /** A correlation ID for events and errors. It does not deduplicate calls. */
  id?: string | undefined;
  /** Cancels the call. A queued call never starts; a running task sees its signal abort. */
  signal?: AbortSignal | undefined;
  /**
   * A whole number; higher starts sooner, and values beyond -5 to 5 count as the nearest bound.
   * Every eighth start goes to the oldest queued call, so low priorities still progress.
   */
  priority?: number | undefined;
  /** Credits this call spends. Only throughput limits accept it. */
  cost?: number | undefined;
  startDeadline?: StartDeadline | undefined;
}>;

/** {@link CallOptions} where no cost applies, because the limit counts running tasks. */
export type ConcurrencyCallOptions = Omit<CallOptions, "cost">;

/** Options that apply to every item of one `map` call. */
export type MapOptions<Options extends ConcurrencyCallOptions = CallOptions> =
  Omit<Options, "id" | "startDeadline">;

/** A wrapped function. Calling it submits one job. */
export interface ControlledFunction<
  Input extends object,
  Value,
  Failure extends object = LimitfulError,
  Options extends ConcurrencyCallOptions = CallOptions,
> {
  (input: Readonly<Input>, options?: Options): LimitfulPromise<Value, Failure>;

  /**
   * Submits one call per item and returns their promises in input order.
   *
   * Items enter the queue gradually. They wait for room even if the controller
   * rejects single calls when full. Cancelling settles every unfinished item as
   * cancelled and keeps finished results.
   */
  map(
    items: Iterable<Readonly<Input>>,
    options?: MapOptions<Options>,
  ): LimitfulPromise<Value, Failure>[];
}

/** What to do with a call that matches one already submitted through the same wrapper. */
export type DuplicatePolicy<Input extends object> =
  | Readonly<{ deduplicateBy?: never; shareJobBy?: never }>
  | Readonly<{
      /** Rejects a call as `already-queued` while one with the same key is still queued. */
      deduplicateBy: (input: Readonly<Input>) => string;
      shareJobBy?: never;
    }>
  | Readonly<{
      /**
       * Lets calls with the same key share one queued or running job and its outcome.
       * Nothing is cached: the next call after that outcome starts a new job.
       */
      shareJobBy: (input: Readonly<Input>) => string;
      deduplicateBy?: never;
    }>;

export type WrapOptions<Input extends object> = Readonly<{
  /** Names the function in events. */
  name?: string | undefined;
}> &
  DuplicatePolicy<Input>;

/** What happens to a call when the queue is full. */
export type Overflow =
  | Readonly<{ type: "reject" }>
  | Readonly<{
      type: "wait";
      /**
       * How many callers may wait for queue room. `"unbounded"` removes the
       * controller's memory bound and reports a warning.
       */
      maxWaiting: number | "unbounded";
      /** The longest wait for queue room. */
      preAdmissionTimeout?: Duration | undefined;
    }>;

/** A configuration that works but probably does not do what was intended. */
export type ConfigurationWarning = Readonly<{
  code: string;
  message: string;
}>;

export type QueueOptions = Readonly<{
  /**
   * The most calls that may wait in the queue. Defaults to 1024. With
   * `synchronization`, calls that a scope sends back to the queue may exceed it,
   * by no more than the limit of the controller.
   */
  maxQueued?: number | undefined;
  /** Defaults to rejecting calls while the queue is full. */
  overflow?: Overflow | undefined;
  /** The longest a call may stay queued before it is removed. */
  queueWaitTimeout?: Duration | undefined;
  /** The longest a task may run before its caller is released and its signal aborts. */
  executionTimeout?: Duration | undefined;
}>;

export type OwnerOptions = Readonly<{
  /**
   * How long running tasks may continue after `close()` before their signals abort.
   * Without it, `cancel-pending` aborts them at once and `drain` lets them finish.
   */
  gracefulShutdownPeriod?: Duration | undefined;
  clock?: Clock | undefined;
  /** Receives errors thrown by event listeners. They never affect a job. */
  onListenerError?: (error: unknown) => void;
  /** Receives each configuration warning once, during creation. */
  onWarning?: (warning: ConfigurationWarning) => void;
}>;

export type CommonControllerOptions = QueueOptions &
  OwnerOptions &
  Readonly<{
    /**
     * Shares the limit with other processes. Omit it for one in-process limit.
     *
     * Give every controller of a scope the same limit. While time limits
     * differ, for example during a rollout, a job starts only if all of them
     * allow it. So a raised limit takes effect once every open controller has
     * made a call with it.
     *
     * Jobs ask the scope at the same time, so one of lower priority may start
     * first if its answer comes sooner.
     *
     * After an outage the snapshot is healthy again as soon as the backend is
     * back. Work that started without it may still be running.
     */
    synchronization?: SynchronizationScope | undefined;
  }>;

/** A hypothetical call, for asking whether it could start. */
export type AdmissionOptions = Pick<
  CallOptions,
  "priority" | "cost" | "startDeadline"
>;

/** When a call would start. It reserves nothing and may be outdated at once. */
export type StartEstimate =
  | Readonly<{ type: "now" }>
  | Readonly<{
      type: "at";
      startsIn: Duration;
      basis: "computed" | "statistical";
    }>
  | Readonly<{ type: "unknown" }>;

export type CloseOptions = Readonly<{
  /**
   * `drain` starts everything already queued. `cancel-pending` cancels it.
   * A later `cancel-pending` escalates a drain. Defaults to `drain`.
   */
  mode?: "drain" | "cancel-pending" | undefined;
  /** Stops waiting for the close to finish. It does not undo the close. */
  signal?: AbortSignal | undefined;
}>;

export type ControllerState = "running" | "draining" | "cancelling" | "closed";

/** Counts of jobs since creation. Every job ends in exactly one outcome. */
export type JobTotals = Readonly<{
  /** Calls that started or entered the queue. */
  accepted: number;
  /** Calls that had their turn. Rarely, one ends right then, before its task is called. */
  started: number;
  succeeded: number;
  failed: number;
  rejected: number;
  cancelled: number;
  timedOut: number;
}>;

export type ControllerSnapshot = Readonly<{
  state: ControllerState;
  /** Tasks whose promise has not settled, including ones whose caller already has an outcome. */
  inFlight: number;
  queued: number;
  waitingForQueue: number;
  totals: JobTotals;
  synchronization: SynchronizationSnapshot;
}>;

type EventEnvelope = Readonly<{ controllerId: string; occurredAt: number }>;
type JobEnvelope = EventEnvelope &
  Readonly<{
    jobId: string;
    /** The `name` given to `wrap`. */
    taskName?: string;
    /** The group this job belongs to, on grouped controllers. */
    group?: string;
  }>;

/** Events every controller emits. */
export type ControllerEvent =
  | (JobEnvelope & Readonly<{ type: "job-queued"; queueDepth: number }>)
  | (JobEnvelope &
      Readonly<{
        /** The call has its turn. Its task is called right after, unless the call ends first. */
        type: "job-started";
        queuedForMs: number;
      }>)
  | (JobEnvelope &
      Readonly<{
        /** The caller has its outcome. A timed-out or cancelled task may still be running. */
        type: "job-finished";
        outcome: "succeeded" | "failed" | "cancelled" | "timed-out";
        /** Time since `job-started`, or 0 without one. */
        durationMs: number;
        error?:
          | LimitfulError
          | GroupRoutingError
          | GroupCapacityError
          | TaskFailed<object>;
      }>)
  | (JobEnvelope &
      Readonly<{
        type: "job-rejected";
        reason:
          | "queue-full"
          | "waiting-room-full"
          | "deadline-unreachable"
          | "already-queued"
          | "invalid-call-options"
          | "controller-closed"
          | GroupRoutingError["type"]
          | GroupCapacityError["type"];
      }>)
  | (JobEnvelope &
      Readonly<{
        /** A call joined the job `jobId` instead of starting its own. */
        type: "call-coalesced";
        callId: string;
      }>)
  | (EventEnvelope &
      Readonly<{
        type: "controller-state-changed";
        from: ControllerState;
        to: ControllerState;
      }>)
  | (EventEnvelope &
      Readonly<{
        /** A synchronization scope broke its contract. Work continued on a local share. */
        type: "synchronization-failed";
        operation: "claim" | "release" | "forget-rule" | "disconnect";
        error: unknown;
      }>)
  | (EventEnvelope &
      Readonly<{
        /**
         * `synchronization-degraded`: the shared limit is now enforced as a local
         * share, and is no longer a guarantee across processes.
         * `synchronization-recovered`: it is shared again.
         */
        type: "synchronization-degraded" | "synchronization-recovered";
        /** Processes last known to share the limit. */
        instances: number | undefined;
      }>);

/** What every controller offers. All functions wrapped by one controller share its limit. */
export interface Controller<
  Snapshot,
  Event extends Readonly<{ type: string }>,
  Options extends ConcurrencyCallOptions = CallOptions,
  Routing extends object = object,
  Failure extends object = LimitfulError,
  Admission extends readonly unknown[] = [
    options?: Omit<Options, "id" | "signal">,
  ],
> {
  /** Identifies this controller in its events. */
  readonly id: string;
  /** Problems found in the configuration. */
  readonly warnings: readonly ConfigurationWarning[];

  /** Controls a function. Whatever it returns is the value. */
  wrap<Input extends Routing, Value>(
    task: Task<Input, Value>,
    options?: WrapOptions<Input>,
  ): ControlledFunction<Input, Awaited<Value>, Failure, Options>;

  /**
   * Controls a function that returns a {@link Result}. An error it returns
   * arrives as `{ type: "task-failed", cause }`.
   */
  wrapResult<Input extends Routing, Value, E extends object>(
    task: ResultTask<Input, Value, E>,
    options?: WrapOptions<Input>,
  ): ControlledFunction<Input, Value, TaskFailed<E> | Failure, Options>;

  /** Whether a call would start immediately. Reserves nothing. */
  canStartNow(...call: Admission): boolean;
  /**
   * When a call would start, if that can be computed. Reserves nothing. It does
   * not look at `queueWaitTimeout`, which may end the wait of the call first.
   */
  estimateStart(...call: Admission): StartEstimate;
  /** An immutable view of the current state. */
  snapshot(): Snapshot;
  /** Observes events synchronously and in order. Returns an unsubscribe function. */
  subscribe(listener: (event: Event) => void): () => void;
  /** Refuses new calls, then resolves once all remaining work has ended. Safe to repeat. */
  close(options?: CloseOptions): LimitfulPromise<void, CloseError>;
}
