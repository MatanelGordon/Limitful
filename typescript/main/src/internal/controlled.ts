import type { CallOptions } from "../controller.js";
import type { LimitfulPromise } from "../result.js";

/** What is known about a function that Limitful wrapped. */
export type Controlled = Readonly<{
  /** False for a retried function that no controller wraps. */
  hasQueue: boolean;
  /** False if its calls may share a job, which has no priority of its own. */
  acceptsPriority: boolean;
  /** The `map` of the function, with an id for each input. */
  mapWithIds: (
    inputs: readonly object[],
    ids: readonly string[],
    options: CallOptions,
  ) => LimitfulPromise<unknown, object>[];
}>;

const controlled = new WeakMap<object, Controlled>();

/** Remembers that a function takes `CallOptions` as its second argument. */
export function markControlled<F extends object>(
  wrapped: F,
  about: Controlled,
): F {
  controlled.set(wrapped, about);
  return wrapped;
}

export const controlledInfo = (task: object): Controlled | undefined =>
  controlled.get(task);
