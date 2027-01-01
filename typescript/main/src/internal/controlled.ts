/** What is known about a function that Limitful wrapped. */
export type Controlled = Readonly<{
  /** False if its calls may share a job, which has no priority of its own. */
  acceptsPriority: boolean;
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
