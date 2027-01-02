import type {
  CallOptions,
  ConcurrencyCallOptions,
  ControlledFunction,
  MapOptions,
  ResultTask,
  Task,
  TaskContext,
  WrapOptions,
} from "../controller.js";
import { libraryError, type TaskFailed } from "../errors.js";
import { deferResult, fail, type LimitfulPromise, succeed } from "../result.js";
import { CallContext } from "./call-context.js";
import {
  invalidCallOptions,
  isSignal,
  jobIdOf,
  readCallOptions,
  refuseSingleCallOptions,
} from "./call-options.js";
import { markControlled, type RunningListener } from "./controlled.js";
import { Coalescer } from "./coalescer.js";
import type { CallError, JobOutcome } from "./job.js";
import { type RoomSource, submitGradually } from "./mapper.js";
import { cancelled } from "./outcomes.js";
import type { CallIdentity } from "./reporter.js";
import type { Scheduler } from "./scheduler.js";
import { createAbortCallbacks } from "./shared-signals.js";
import { ignoreRejection, textOf } from "./user-values.js";
import { requireFunction } from "./validate.js";

/** The queue one call goes to. */
export type Destination = Readonly<{
  ok: true;
  scheduler: Scheduler;
  lane: number;
  /** The most credits one call may cost, or undefined where cost does not apply. */
  maxCost: number | undefined;
  maxCostReason?: string | undefined;
}>;

export type Refusal = Readonly<{ ok: false; error: CallError }>;

/** Where one call belongs. It is found once per call and opened when the call is submitted. */
export type Route = Readonly<{
  ok: true;
  /** The name of the group, where there are groups. */
  group?: string | undefined;
  open: () => Destination | Refusal;
  /** The queue's room, or undefined if submitting is the way to find out. */
  room: () => RoomSource | undefined;
}>;

/** What a wrapped function needs from its controller. */
export type Host = Readonly<{
  createJobId: () => string;
  accepting: () => boolean;
  /** Calls `listener` as soon as the controller starts to close. Returns an unsubscribe function. */
  onClosing: (listener: () => void) => () => void;
  /** Finds where an input belongs, or explains why it belongs nowhere. */
  route: (input: object, jobId: string) => Route | Refusal;
  /** Counts and announces a call that never reached a queue. */
  report: (call: CallIdentity, error: CallError) => void;
}>;

type Settle = (outcome: JobOutcome) => void;

type Call = Readonly<{
  input: object;
  id: string;
  options: CallOptions;
  context: CallContext;
  settle: Settle;
  route?: Route | Refusal | undefined;
  /** Called once the call occupies no queue position. */
  onLeftQueue?: () => void;
  /** Called when the task starts. */
  onStart?: (() => void) | undefined;
}>;

/** Controls a task whose return value is the value. */
export const wrapTask = <
  Input extends object,
  Value,
  Failure extends object,
  Options extends ConcurrencyCallOptions,
>(
  host: Host,
  task: Task<Input, Value>,
  options: WrapOptions<Input> | undefined,
): ControlledFunction<Input, Awaited<Value>, Failure, Options> =>
  control(host, task, (value) => ({ ok: true, value }), options);

/** Controls a task that returns a `Result`. */
export const wrapResultTask = <
  Input extends object,
  Value,
  E extends object,
  Failure extends object,
  Options extends ConcurrencyCallOptions,
>(
  host: Host,
  task: ResultTask<Input, Value, E>,
  options: WrapOptions<Input> | undefined,
): ControlledFunction<Input, Value, TaskFailed<E> | Failure, Options> =>
  control(host, task, readResult, options);

function control<
  Input extends object,
  Value,
  Failure extends object,
  Options extends ConcurrencyCallOptions,
>(
  host: Host,
  task: (input: Readonly<Input>, context: TaskContext) => unknown,
  interpret: (value: unknown) => JobOutcome,
  options: WrapOptions<Input> = {},
): ControlledFunction<Input, Value, Failure, Options> {
  requireFunction("The wrapped task", task);
  const { name } = options;
  const keyOf = readDuplicatePolicy(options);
  const coalescers = new WeakMap<Scheduler, Coalescer>();

  const submit = (call: Call): void => {
    const { id, input } = call;
    let group: string | undefined;
    const refuse = (error: CallError): void => {
      host.report({ id, name, group }, error);
      call.onLeftQueue?.();
      call.settle({ ok: false, error });
    };
    const invalid = (reason: string): void =>
      refuse(libraryError({ type: "invalid-call-options", jobId: id, reason }));

    if (!host.accepting()) {
      return refuse(libraryError({ type: "controller-closed", jobId: id }));
    }
    const route = call.route ?? host.route(input, id);
    group = groupOf(route);
    if (!route.ok) return refuse(route.error);
    // Selectors are user code. None may run between opening a queue and submitting to it.
    const key = keyOf?.read(input as Readonly<Input>);
    const destination = route.open();
    if (!destination.ok) return refuse(destination.error);
    const { lane, maxCost, maxCostReason, scheduler } = destination;
    const rules = { maxCost, maxCostReason };
    const problem = invalidCallOptions(call.options, rules);
    if (problem !== undefined) return invalid(problem);

    const base = {
      id,
      lane,
      name,
      run: (context: TaskContext) => task(input as Readonly<Input>, context),
      enter: call.context.enter,
      interpret,
    };
    const settle: Settle = (outcome) => {
      call.onLeftQueue?.();
      call.settle(outcome);
    };
    const onStart = (): void => {
      call.onLeftQueue?.();
      call.onStart?.();
    };
    if (keyOf === undefined || key === undefined) {
      const request = {
        ...base,
        ...metadata(call.options),
        onStart,
        onSettle: settle,
      };
      return scheduler.submit(scheduler.createJob(request));
    }

    if (!key.ok) return invalid(key.reason);
    if (keyOf.mode === "reject") {
      const request = {
        ...base,
        ...metadata(call.options),
        key: { unique: `${keyOf.scope}:${key.value}`, display: key.value },
        onStart,
        onSettle: settle,
      };
      return scheduler.submit(scheduler.createJob(request));
    }

    if (
      call.options.priority !== undefined ||
      call.options.cost !== undefined
    ) {
      return invalid(
        "priority and cost cannot be set on a call that may share a job with other callers.",
      );
    }
    let coalescer = coalescers.get(scheduler);
    if (coalescer === undefined) {
      coalescer = new Coalescer();
      coalescers.set(scheduler, coalescer);
    }
    coalescer.call({
      key: `${lane}:${key.value}`,
      id,
      name,
      group,
      lane,
      options: call.options,
      scheduler,
      request: (hooks) => ({ ...base, ...hooks }),
      onLeftQueue: call.onLeftQueue,
      onStart: call.onStart,
      settle,
    });
  };

  const start = (
    input: object,
    callOptions: CallOptions | undefined,
    onRunning?: RunningListener,
  ): LimitfulPromise<Value, Failure> => {
    const { promise, settle } = pending<Value, Failure>();
    const call = readCallOptions(callOptions);
    const context = new CallContext();
    submit({
      input,
      id: jobIdOf(call, host.createJobId),
      options: call,
      context,
      settle,
      onStart: onRunning && (() => onRunning(true)),
    });
    context.leave();
    return promise;
  };

  const controlled = (
    input: Readonly<Input>,
    callOptions?: Options,
  ): LimitfulPromise<Value, Failure> => start(input, callOptions);

  const aborts = createAbortCallbacks();
  const mapWithIds = (
    inputs: readonly object[],
    ids: readonly string[],
    shared: CallOptions,
  ): LimitfulPromise<Value, Failure>[] => {
    const entries = inputs.map((input, index) => ({
      input,
      id: ids[index] as string,
      route: undefined as Route | Refusal | undefined,
      context: new CallContext(),
      ...pending<Value, Failure>(),
    }));
    if (!host.accepting()) {
      for (const entry of entries) submit({ ...entry, options: shared });
      return entries.map((entry) => entry.promise);
    }
    submitGradually(
      entries,
      {
        onClosing: host.onClosing,
        roomFor: (entry) => {
          entry.route ??= host.route(entry.input, entry.id);
          return entry.route.ok ? entry.route.room() : undefined;
        },
        submit: (entry, onLeftQueue) =>
          submit({ ...entry, options: shared, onLeftQueue }),
        abandon: (entry, reason) => {
          const error = cancelled(entry.id, "pre-admission", reason);
          entry.route ??= host.route(entry.input, entry.id);
          const group = groupOf(entry.route);
          host.report({ id: entry.id, name, group }, error);
          entry.settle({ ok: false, error });
        },
      },
      // Each item reports an unusable signal itself.
      isSignal(shared.signal) ? shared.signal : undefined,
      aborts,
    );
    for (const { context } of entries) context.leave();
    return entries.map((entry) => entry.promise);
  };

  const map = (
    items: Iterable<Readonly<Input>>,
    mapOptions?: MapOptions<Options>,
  ): LimitfulPromise<Value, Failure>[] => {
    const shared = readCallOptions(mapOptions);
    refuseSingleCallOptions(shared);
    const inputs = Array.from(items);
    const ids = inputs.map(() => host.createJobId());
    return mapWithIds(inputs, ids, shared);
  };

  return markControlled(Object.freeze(Object.assign(controlled, { map })), {
    hasQueue: true,
    start,
    mapWithIds,
    acceptsPriority: keyOf?.mode !== "share",
  });
}

/** The group a call belongs to, also if it cannot go there. */
function groupOf(route: Route | Refusal): string | undefined {
  if (route.ok) return route.group;
  return "group" in route.error ? route.error.group : undefined;
}

const metadata = ({ cost, priority, signal, startDeadline }: CallOptions) => ({
  cost,
  priority,
  signal,
  startDeadline,
});

function pending<Value, Failure extends object>(): {
  promise: LimitfulPromise<Value, Failure>;
  settle: Settle;
} {
  const { promise, settle } = deferResult<Value, Failure>();
  // The scheduler is untyped inside. `control` is the one place that knows both sides.
  return {
    promise,
    settle: (outcome) =>
      settle(
        outcome.ok
          ? succeed(outcome.value as Value)
          : fail(outcome.error as unknown as Failure),
      ),
  };
}

function readResult(returned: unknown): JobOutcome {
  if (typeof returned === "object" && returned !== null && "ok" in returned) {
    if (returned.ok === true && "value" in returned) {
      return { ok: true, value: returned.value };
    }
    if (returned.ok === false && "error" in returned) {
      const cause = returned.error as object;
      return { ok: false, error: libraryError({ type: "task-failed", cause }) };
    }
  }
  throw new TypeError(
    "A task given to wrapResult must return { ok: true, value } or { ok: false, error }.",
  );
}

type KeyReading =
  | Readonly<{ ok: true; value: string }>
  | Readonly<{ ok: false; reason: string }>;

let lastScope = 0;

/** Returns undefined when matching calls are independent, which is the default. */
function readDuplicatePolicy<Input extends object>(
  options: WrapOptions<Input>,
):
  | Readonly<{
      mode: "reject" | "share";
      /** Keeps equal keys of different wrapped functions apart. */
      scope: number;
      read: (input: Readonly<Input>) => KeyReading;
    }>
  | undefined {
  const { deduplicateBy, shareJobBy } = options;
  if (deduplicateBy !== undefined && shareJobBy !== undefined) {
    throw new TypeError(
      "Use either deduplicateBy or shareJobBy. A duplicate call cannot be both rejected and shared.",
    );
  }
  const select = deduplicateBy ?? shareJobBy;
  if (select === undefined) return undefined;
  const option = deduplicateBy === undefined ? "shareJobBy" : "deduplicateBy";
  requireFunction(option, select);
  return {
    mode: deduplicateBy === undefined ? "share" : "reject",
    scope: ++lastScope,
    read: (input) => {
      try {
        const value: unknown = ignoreRejection(select(input));
        return typeof value === "string"
          ? { ok: true, value }
          : { ok: false, reason: `${option} must return a string.` };
      } catch (error) {
        return { ok: false, reason: `${option} threw: ${textOf(error)}` };
      }
    },
  };
}
