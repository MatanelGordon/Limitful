import type { LimitfulPromise, Result } from "limitful";
import {
  err,
  ok,
  type Result as NeverthrowResult,
  ResultAsync,
} from "neverthrow";

/** Converts a settled Limitful result to a neverthrow `Result`. */
export const asResult = <T, E extends object>(
  result: Result<T, E>,
): NeverthrowResult<T, E> => (result.ok ? ok(result.value) : err(result.error));

/**
 * Converts a function that returns Limitful promises, such as one made by
 * `wrap`, to a function with the same parameters that returns a `ResultAsync`.
 * Each call submits one job.
 */
export function asResultAsync<
  Args extends readonly unknown[],
  T,
  E extends object,
>(
  operation: (...args: Args) => LimitfulPromise<T, E>,
): (...args: Args) => ResultAsync<T, E>;
/**
 * Converts one pending Limitful operation to a `ResultAsync`. It reads the
 * operation and never repeats it.
 */
export function asResultAsync<T, E extends object>(
  pending: LimitfulPromise<T, E>,
): ResultAsync<T, E>;
export function asResultAsync<
  Args extends readonly unknown[],
  T,
  E extends object,
>(
  source: LimitfulPromise<T, E> | ((...args: Args) => LimitfulPromise<T, E>),
): ResultAsync<T, E> | ((...args: Args) => ResultAsync<T, E>) {
  return typeof source === "function"
    ? (...args) => read(source(...args))
    : read(source);
}

// A Limitful promise always fulfills, so this one does too.
const read = <T, E extends object>(
  pending: LimitfulPromise<T, E>,
): ResultAsync<T, E> => new ResultAsync(pending.then(asResult));
