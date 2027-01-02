import { exponentialBackoff } from "../../backoff.js";
import { type Clock, systemClock } from "../../clock.js";
import { type Duration, milliseconds } from "../../duration.js";
import { isLibraryError } from "../../errors.js";
import type { ProbeOptions } from "../../probe.js";
import { readRetryOptions, type RetryPolicy } from "../retry/policy.js";
import {
  optionalDuration,
  requireDuration,
  requireFunction,
  requireInteger,
  requireMethod,
  requireObject,
} from "../validate.js";
import { ignoreRejection } from "../user-values.js";

/** Everything that depends on the interval, which can change later. */
export type Timing = Readonly<{
  every: Duration;
  freshFor: Duration;
  timeout: Duration;
  /** The wait after a refresh, without jitter. */
  pause: (failedRefreshes: number) => Duration;
}>;

/** Checked {@link ProbeOptions} with the defaults applied. */
export type ProbeConfig = Readonly<{
  timing: (every: unknown) => Timing;
  attemptTimeout: Duration | undefined;
  historyCapacity: number;
  /** The share of an interval that is added at random. */
  jitter: () => number;
  /** For a refresh while the source is up, or not known to be down. */
  policy: RetryPolicy;
  /** For a refresh after a failed one. */
  singleAttempt: RetryPolicy;
  onListenerError: ((error: unknown) => void) | undefined;
}>;

export const requireProbeOptions = (options: unknown): void =>
  requireObject(
    "The probe options",
    options,
    " with at least `every`, such as { every: seconds(5) }",
  );

/** The most reads at the same time. Infinity means no limit. */
export const readMaxReads = (max: number | undefined): number =>
  max === undefined || max === Infinity
    ? Infinity
    : requireInteger("maxConcurrentRefreshes", max);

export function readClock(clock: Clock = systemClock): Clock {
  requireMethod("clock", clock, "now");
  requireMethod("clock", clock, "setTimer");
  return clock;
}

export function readProbeOptions(
  options: ProbeOptions<object>,
  clock: Clock,
): ProbeConfig {
  const { attempts, backoff, classify, delay, onListenerError } = options;
  const { jitter = 0, random = Math.random } = options;
  if (!(jitter >= 0 && jitter <= 1)) {
    throw new RangeError(
      `jitter must be a number from 0 to 1. Received ${String(jitter)}.`,
    );
  }
  if (onListenerError !== undefined) {
    requireFunction("onListenerError", onListenerError);
  }
  const retry = readRetryOptions({
    attempts,
    backoff,
    classify,
    clock,
    delay,
    random,
  });
  const policy: RetryPolicy = {
    ...retry,
    shouldRetry: (context) =>
      // Reading again is harmless, so a slow attempt is an ordinary failure here.
      (classify === undefined && isAttemptTimeout(context.error)) ||
      retry.shouldRetry(context),
  };
  const attemptTimeout = optionalDuration(
    "attemptTimeout",
    options.attemptTimeout,
  );
  return {
    timing: (every) => readTiming({ ...options, every }, attemptTimeout),
    attemptTimeout,
    historyCapacity: requireInteger(
      "historyCapacity",
      options.historyCapacity ?? 1,
    ),
    jitter: () => (jitter === 0 ? 0 : jitter * drawShare(random)),
    policy,
    singleAttempt: { ...policy, attempts: 1 },
    onListenerError,
  };
}

function readTiming(
  options: Pick<ProbeOptions<object>, "freshFor" | "maxEvery" | "timeout"> &
    Readonly<{ every: unknown }>,
  attemptTimeout: Duration | undefined,
): Timing {
  const every = requireDuration("every", options.every);
  const maxEvery = optionalDuration("maxEvery", options.maxEvery);
  const timeout = optionalDuration("timeout", options.timeout) ?? every;
  if (maxEvery !== undefined && maxEvery < every) {
    throw new RangeError(
      `maxEvery must not be shorter than every, which is ${every} ms. Received ${maxEvery}.`,
    );
  }
  if (attemptTimeout !== undefined && attemptTimeout > timeout) {
    throw new RangeError(
      `attemptTimeout must not be longer than timeout, which is ${timeout} ms for the whole refresh. Received ${attemptTimeout}.`,
    );
  }
  return {
    every,
    freshFor:
      optionalDuration("freshFor", options.freshFor) ?? milliseconds(3 * every),
    timeout,
    pause: (failedRefreshes) =>
      maxEvery === undefined || failedRefreshes === 0
        ? every
        : exponentialBackoff({
            base: every,
            max: maxEvery,
            attempt: failedRefreshes,
          }),
  };
}

const isAttemptTimeout = (error: object): boolean =>
  isLibraryError(error) &&
  error.type === "timed-out" &&
  "stage" in error &&
  error.stage === "attempt";

function drawShare(random: () => number): number {
  const share = ignoreRejection(random());
  if (share >= 0 && share <= 1) return share;
  throw new RangeError(
    `random must return a number from 0 to 1. Received ${String(share)}.`,
  );
}
