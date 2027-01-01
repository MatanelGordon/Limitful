import type { LimitfulError } from "./errors.js";

/** A value or a typed error, as plain data. Tasks given to `wrapResult` return this. */
export type Result<T, E extends object> =
  Readonly<{ ok: true; value: T }> | Readonly<{ ok: false; error: E }>;

/** What a Limitful operation settles to: a {@link Result} that can also be unwrapped. */
export type LimitfulResult<T, E extends object = LimitfulError> = Result<T, E> &
  Readonly<{
    /** Returns the value, or throws a {@link LimitfulException} holding the error. */
    orThrow(): T;
  }>;

/**
 * A native promise that always fulfills with a {@link LimitfulResult}. Call
 * `orThrow()` on it to get a promise that rejects on failure instead.
 */
export type LimitfulPromise<T, E extends object = LimitfulError> = Promise<
  LimitfulResult<T, E>
> &
  Readonly<{
    /** A separate promise of the value that rejects with {@link LimitfulException} on failure. */
    orThrow(): Promise<T>;
  }>;

/** Thrown only by `orThrow()`. The typed error is in `error`. */
export class LimitfulException<E extends object = LimitfulError> extends Error {
  readonly error: E;

  constructor(error: E) {
    super(describe(error), "cause" in error ? { cause: error.cause } : {});
    this.name = "LimitfulException";
    this.error = error;
  }
}

function describe(error: object): string {
  const type = "type" in error ? String(error.type) : "unknown error";
  const stage = "stage" in error ? ` (${String(error.stage)})` : "";
  return `The Limitful operation failed: ${type}${stage}`;
}

// `orThrow` lives on prototypes so that a settled result still looks like plain
// data when it is logged, compared or spread.
class Success<T> {
  readonly ok = true;
  constructor(readonly value: T) {
    Object.freeze(this);
  }
  orThrow(): T {
    return this.value;
  }
}

class Failure<E extends object> {
  readonly ok = false;
  constructor(readonly error: E) {
    Object.freeze(this);
  }
  orThrow(): never {
    throw new LimitfulException(this.error);
  }
}

/** True for results Limitful made, and not for plain data of the same shape. */
export const isLimitfulResult = (
  value: unknown,
): value is LimitfulResult<unknown, object> =>
  value instanceof Success || value instanceof Failure;

export const succeed = <T>(value: T): LimitfulResult<T, never> =>
  new Success(value);

export const fail = <E extends object>(error: E): LimitfulResult<never, E> =>
  new Failure(error);

/** Turns a promise of a result into the public promise type. The promise must never reject. */
export function toLimitfulPromise<T, E extends object>(
  settled: Promise<LimitfulResult<T, E>>,
): LimitfulPromise<T, E> {
  return Object.defineProperty(settled, "orThrow", {
    value: () => settled.then((result) => result.orThrow()),
  }) as LimitfulPromise<T, E>;
}

/** Creates a pending public promise and the function that settles it. */
export function deferResult<T, E extends object>(): {
  promise: LimitfulPromise<T, E>;
  settle: (result: LimitfulResult<T, E>) => void;
} {
  let settle!: (result: LimitfulResult<T, E>) => void;
  const pending = new Promise<LimitfulResult<T, E>>((resolve) => {
    settle = resolve;
  });
  return { promise: toLimitfulPromise(pending), settle };
}

/** A public promise that is already settled. */
export const settledResult = <T, E extends object>(
  result: LimitfulResult<T, E>,
): LimitfulPromise<T, E> => toLimitfulPromise(Promise.resolve(result));
