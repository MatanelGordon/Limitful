import type { Duration } from "./duration.js";
import { requireDuration } from "./internal/validate.js";

/** Returns a number from 0 up to, but not including, 1. `Math.random` is one. */
export type RandomSource = () => number;

type ExponentialCurve = Readonly<{
  /** The delay after the first failure. */
  base: Duration;
  /** The longest delay. */
  max: Duration;
  /** The growth per attempt. Defaults to 2. */
  factor?: number | undefined;
}>;

/**
 * The delay before the next attempt: `base`, then `base * factor`, and so on up
 * to `max`. With `jitter`, the result is a random share of that delay, which
 * keeps clients that failed together from retrying together.
 */
export function exponentialBackoff(
  options: ExponentialCurve &
    Readonly<{
      /** The attempt that failed, starting at 1. */
      attempt: number;
      jitter?: RandomSource | undefined;
    }>,
): Duration {
  const { attempt, factor = 2, jitter } = options;
  const base = requireDuration("base", options.base);
  const max = requireDuration("max", options.max);
  if (!Number.isFinite(factor) || factor < 1) {
    throw new RangeError(
      `factor must be a number of at least 1. Received ${String(factor)}.`,
    );
  }
  const delay = Math.min(max, base * factor ** Math.max(0, attempt - 1));
  return (jitter === undefined ? delay : delay * jitter()) as Duration;
}

/** {@link exponentialBackoff} as a `backoff` option. `jitter: true` uses the retry's own random source. */
export const exponentialBackoffPolicy = (
  options: ExponentialCurve & Readonly<{ jitter?: boolean | undefined }>,
): ((
  context: Readonly<{ attempt: number; random: RandomSource }>,
) => Duration) => {
  const { jitter = false, ...curve } = options;
  // Reports a mistake now instead of after the first failure.
  exponentialBackoff({ ...curve, attempt: 1 });
  return ({ attempt, random }) =>
    exponentialBackoff({
      ...curve,
      attempt,
      jitter: jitter ? random : undefined,
    });
};
