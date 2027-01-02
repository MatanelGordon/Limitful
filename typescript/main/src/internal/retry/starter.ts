import type { CallOptions, TaskContext } from "../../controller.js";
import { libraryError } from "../../errors.js";
import {
  fail,
  isLimitfulResult,
  type LimitfulResult,
  succeed,
} from "../../result.js";
import type { RetryPriority } from "../../retry.js";
import {
  type Controlled,
  controlledInfo,
  type RunningListener,
} from "../controlled.js";
import { unfinishedWork } from "../unfinished-work.js";

export type AttemptResult = LimitfulResult<unknown, object>;

/** How a retry calls its function: with call options if Limitful wrapped it, else with a context. */
export type Starter = Readonly<{
  controlled: Controlled | undefined;
  /**
   * Calls the function once. The promise never rejects. That of a controlled
   * function settles with its outcome, and a cancelled task may still run then:
   * the controller owns it. Any other settles when the function has really ended.
   */
  start: (
    input: object,
    call: CallOptions & Readonly<{ id: string }>,
    onRunning?: RunningListener,
  ) => Promise<AttemptResult>;
}>;

type AnyFunction = (input: never, second: never) => unknown;

export function createStarter(task: AnyFunction): Starter {
  const controlled = controlledInfo(task);
  if (controlled !== undefined) {
    return {
      controlled,
      start: (input, options, onRunning) =>
        controlled.start(input, options, onRunning),
    };
  }
  const call = task as (input: object, context: TaskContext) => unknown;
  return {
    controlled,
    start: async (input, { id, signal }, onRunning) => {
      onRunning?.(true);
      try {
        const value = await call(input, createContext(id, signal));
        await unfinishedWork(value);
        // A function that calls a controller itself already returns a result.
        return isLimitfulResult(value) ? value : succeed(value);
      } catch (cause) {
        await unfinishedWork(cause);
        return fail(libraryError({ type: "task-threw", jobId: id, cause }));
      }
    },
  };
}

/** Creates a signal only if the task asks for one and the caller gave none. */
function createContext(
  jobId: string,
  signal: AbortSignal | undefined,
): TaskContext {
  let own: AbortSignal | undefined;
  return {
    jobId,
    get signal() {
      return signal ?? (own ??= new AbortController().signal);
    },
  };
}

/** Throws if retries should go first where there is no order. */
export function requireQueueFor(
  priority: RetryPriority | undefined,
  { controlled }: Starter,
): void {
  if (
    priority === undefined ||
    priority.type === "none" ||
    controlled?.acceptsPriority
  ) {
    return;
  }
  throw new TypeError(
    !controlled?.hasQueue
      ? "retryPriority needs a function wrapped by a controller, because only that has a queue."
      : "retryPriority cannot be used with shareJobBy, because a shared job has no priority of its own.",
  );
}
