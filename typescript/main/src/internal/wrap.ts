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
import { type LimitfulError, libraryError, type TaskFailed } from "../errors.js";
import { deferResult, fail, type LimitfulPromise, succeed } from "../result.js";
import { invalidCallOptions } from "./call-options.js";
import { Coalescer } from "./coalescer.js";
import type { JobOutcome } from "./job.js";
import { type RoomSource, submitGradually } from "./mapper.js";
import type { CallIdentity, Scheduler } from "./scheduler.js";
import { requireFunction } from "./validate.js";

/** The queue one call goes to. */
export type Destination = Readonly<{
  ok: true;
  scheduler: Scheduler;
  lane: number;
  /** The most credits one call may cost, or undefined where cost does not apply. */
  maxCost: number | undefined;
}>;

/** What a wrapped function needs from its controller. */
export type Host = Readonly<{
  createJobId: () => string;
  accepting: () => boolean;
  /** Finds the queue for an input, or explains why there is none. */
  route: (
    input: object,
    jobId: string,
  ) => Destination | Readonly<{ ok: false; error: LimitfulError }>;
  /** Counts and announces a call that never reached a queue. */
  report: (call: CallIdentity, error: LimitfulError) => void;
}>;

type Settle = (outcome: JobOutcome) => void;

type Call = Readonly<{
  input: object;
  id: string;
  options: CallOptions;
  settle: Settle;
  onLeftQueue?: () => void;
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
    const refuse = (error: LimitfulError): void => {
      host.report({ id, name }, error);
      call.onLeftQueue?.();
      call.settle({ ok: false, error });
    };
    const invalid = (reason: string): void =>
      refuse(libraryError({ type: "invalid-call-options", jobId: id, reason }));

    if (!host.accepting()) {
      return refuse(libraryError({ type: "controller-closed", jobId: id }));
    }
    const destination = host.route(input, id);
    if (!destination.ok) return refuse(destination.error);
    const { lane, maxCost, scheduler } = destination;
    const problem = invalidCallOptions(call.options, { maxCost });
    if (problem !== undefined) return invalid(problem);

    const base = {
      id,
      lane,
      name,
      run: (context: TaskContext) => task(input as Readonly<Input>, context),
      interpret,
    };
    const settle: Settle = (outcome) => {
      call.onLeftQueue?.();
      call.settle(outcome);
    };
    if (keyOf === undefined) {
      const request = {
        ...base,
        ...metadata(call.options),
        onStart: call.onLeftQueue,
        onSettle: settle,
      };
      return scheduler.submit(scheduler.createJob(request));
    }

    const key = keyOf.read(input as Readonly<Input>);
    if (!key.ok) return invalid(key.reason);
    if (keyOf.mode === "reject") {
      const request = {
        ...base,
        ...metadata(call.options),
        key: { unique: `${keyOf.scope}:${key.value}`, display: key.value },
        onStart: call.onLeftQueue,
        onSettle: settle,
      };
      return scheduler.submit(scheduler.createJob(request));
    }

    if (call.options.priority !== undefined || call.options.cost !== undefined) {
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
      group: scheduler.lanes[lane]?.options.group,
      lane,
      options: call.options,
      scheduler,
      request: (hooks) => ({ ...base, ...hooks }),
      settle,
    });
    // An item that joined a running job occupies no queue position.
    call.onLeftQueue?.();
  };

  const controlled = (
    input: Readonly<Input>,
    callOptions: Options = {} as Options,
  ): LimitfulPromise<Value, Failure> => {
    const { promise, settle } = pending<Value, Failure>();
    const id = jobIdOf(callOptions, host);
    submit({ input, id, options: callOptions, settle });
    return promise;
  };

  const map = (
    items: Iterable<Readonly<Input>>,
    mapOptions: MapOptions<Options> = {} as MapOptions<Options>,
  ): LimitfulPromise<Value, Failure>[] => {
    const { cost, priority, signal } = mapOptions as CallOptions;
    const callOptions: CallOptions = {
      ...(cost === undefined ? {} : { cost }),
      ...(priority === undefined ? {} : { priority }),
      ...(signal === undefined ? {} : { signal }),
    };
    const entries = Array.from(items, (input) => ({
      input,
      id: host.createJobId(),
      ...pending<Value, Failure>(),
    }));
    submitGradually(
      entries,
      {
        accepting: host.accepting,
        roomFor: (entry) => roomAt(host.route(entry.input, entry.id)),
        submit: (entry, onLeftQueue) =>
          submit({ ...entry, options: callOptions, onLeftQueue }),
        abandon: ({ id, settle }, reason) => {
          const error = libraryError({
            type: "cancelled",
            stage: "pre-admission",
            reason,
            jobId: id,
          });
          host.report({ id, name }, error);
          settle({ ok: false, error });
        },
      },
      signal,
    );
    return entries.map((entry) => entry.promise);
  };

  return Object.freeze(Object.assign(controlled, { map }));
}

/** The caller's id, or a new one if it is missing or unusable. */
const jobIdOf = (options: CallOptions, host: Host): string =>
  typeof options.id === "string" && options.id !== ""
    ? options.id
    : host.createJobId();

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

const roomAt = (
  destination: ReturnType<Host["route"]>,
): RoomSource | undefined =>
  destination.ok ? destination.scheduler.roomIn(destination.lane) : undefined;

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
        const value: unknown = select(input);
        return typeof value === "string"
          ? { ok: true, value }
          : { ok: false, reason: `${option} must return a string.` };
      } catch (error) {
        return { ok: false, reason: `${option} threw: ${String(error)}` };
      }
    },
  };
}
