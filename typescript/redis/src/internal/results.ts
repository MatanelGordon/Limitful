import {
  LimitfulException,
  type LimitfulPromise,
  type LimitfulResult,
} from "limitful";

export const succeed = <T>(value: T): LimitfulResult<T, never> =>
  withOrThrow({ ok: true as const, value }, () => value);

export const fail = <E extends object>(error: E): LimitfulResult<never, E> =>
  withOrThrow({ ok: false as const, error }, () => {
    throw new LimitfulException(error);
  });

/** Not enumerable, so that a result still looks like plain data. */
function withOrThrow<R extends object, T>(
  result: R,
  orThrow: () => T,
): Readonly<R & { orThrow(): T }> {
  Object.defineProperty(result, "orThrow", { value: orThrow });
  return Object.freeze(result) as Readonly<R & { orThrow(): T }>;
}

/** Turns a promise of a result into the public promise type. The promise must never reject. */
export const toLimitfulPromise = <T, E extends object>(
  settled: Promise<LimitfulResult<T, E>>,
): LimitfulPromise<T, E> =>
  Object.defineProperty(settled, "orThrow", {
    value: () => settled.then((result) => result.orThrow()),
  }) as LimitfulPromise<T, E>;
