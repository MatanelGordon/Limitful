import { isLibraryError } from "../errors.js";
import { isLimitfulResult, LimitfulException } from "../result.js";

/** Work that goes on, by the signal that asked it to stop and by the error its caller got. */
const unfinished = new WeakMap<object, Promise<unknown>>();

/**
 * Remembers that `work` still runs although its caller has been answered.
 * `work` must never reject.
 */
export function leaveRunning(key: object, work: Promise<unknown>): void {
  const other = unfinished.get(key);
  unfinished.set(key, other === undefined ? work : Promise.all([other, work]));
}

/**
 * What still runs although a function has ended, or undefined if nothing is
 * known to. Whoever limits that function has to wait for it.
 *
 * `ending` is what the function returned or threw. It leads to the work if the
 * function passed the error of a retried call on. `signal` is the one the
 * function was given, and leads there whatever the function did with the error.
 * Pass it only if it belongs to this one call.
 */
export function unfinishedWork(
  ending: unknown,
  signal?: AbortSignal,
): Promise<unknown> | undefined {
  const error = rootOf(
    isLimitfulResult(ending) && !ending.ok ? ending.error : ending,
  );
  const byError =
    typeof error === "object" && error !== null
      ? unfinished.get(error)
      : undefined;
  const bySignal = signal && unfinished.get(signal);
  return byError !== undefined && bySignal !== undefined
    ? Promise.all([byError, bySignal])
    : (byError ?? bySignal);
}

/**
 * What first went wrong. It looks through the layers that a controller and
 * `orThrow()` add when they are used inside a task.
 */
export function rootOf(error: unknown): unknown {
  if (error instanceof LimitfulException) return rootOf(error.error);
  return isLibraryError(error) &&
    (error.type === "task-threw" || error.type === "task-failed") &&
    "cause" in error
    ? rootOf(error.cause)
    : error;
}
