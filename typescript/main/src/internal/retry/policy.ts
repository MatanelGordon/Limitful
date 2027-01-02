import type { RandomSource } from "../../backoff.js";
import { type Clock, systemClock } from "../../clock.js";
import { type Duration, milliseconds } from "../../duration.js";
import type { OutcomeClass, RetryContext, RetryOptions } from "../../retry.js";
import { requireFunction, requireInteger, requireMethod } from "../validate.js";
import { isOrdinary } from "./failures.js";
import { ignoreRejection } from "../user-values.js";

const DEFAULT_ATTEMPTS = 3;
const DEFAULT_DELAY = milliseconds(100);

/** A checked {@link RetryOptions} with its defaults applied. */
export type RetryPolicy = Readonly<{
  attempts: number;
  clock: Clock;
  random: RandomSource;
  /** Whether the next attempt goes ahead of queued work. */
  goesFirst: () => boolean;
  shouldRetry: (context: RetryContext<object, object>) => boolean;
  delayAfter: (context: RetryContext<object, object>) => Duration;
}>;

/** Accepts the options of any retry. The caller's types already match each other. */
export function readRetryOptions(
  given: RetryOptions<never, never>,
): RetryPolicy {
  const options = given as unknown as RetryOptions<object, object>;
  const {
    backoff,
    classify,
    clock = systemClock,
    delay,
    onEvent,
    onListenerError,
    random = Math.random,
  } = options;
  if ("retries" in options) {
    throw new TypeError(
      "There is no retries option. Use attempts, which includes the first call: 2 retries are 3 attempts.",
    );
  }
  if (backoff !== undefined && delay !== undefined) {
    throw new TypeError("Use either delay or backoff, not both.");
  }
  if (backoff !== undefined) requireFunction("backoff", backoff);
  if (classify !== undefined) requireFunction("classify", classify);
  if (onEvent !== undefined) requireFunction("onEvent", onEvent);
  if (onListenerError !== undefined) {
    requireFunction("onListenerError", onListenerError);
  }
  requireFunction("random", random);
  requireMethod("clock", clock, "now");
  requireMethod("clock", clock, "setTimer");
  const fixed =
    delay === undefined ? DEFAULT_DELAY : requireDelay("delay", delay);
  return {
    attempts: requireInteger("attempts", options.attempts ?? DEFAULT_ATTEMPTS),
    clock,
    random,
    goesFirst: readPriority(options.retryPriority, random),
    shouldRetry: (context) =>
      classify === undefined
        ? isOrdinary(context.error)
        : isRetryable(ignoreRejection(classify(context.error, context))),
    delayAfter: (context) =>
      backoff === undefined
        ? fixed
        : requireDelay(
            "The result of backoff",
            ignoreRejection(backoff(context)),
          ),
  };
}

function requireDelay(name: string, value: unknown): Duration {
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) {
    throw new RangeError(
      `${name} must be a duration, such as seconds(5). Received ${String(value)}.`,
    );
  }
  return value as Duration;
}

function readPriority(
  priority: RetryOptions<object, object>["retryPriority"],
  random: RandomSource,
): () => boolean {
  switch (priority?.type) {
    case undefined:
    case "none":
      return () => false;
    case "full":
      return () => true;
    case "probabilistic": {
      const { probability } = priority;
      if (!(probability >= 0 && probability <= 1)) {
        throw new RangeError(
          `retryPriority.probability must be from 0 to 1. Received ${String(probability)}.`,
        );
      }
      return () => ignoreRejection(random()) < probability;
    }
    default:
      throw new TypeError(
        `retryPriority.type must be "none", "full" or "probabilistic". Received ${String((priority as { type: unknown }).type)}.`,
      );
  }
}

function isRetryable(outcome: OutcomeClass): boolean {
  switch (outcome.type) {
    case "throttled":
    case "overloaded":
    case "transient-failure":
      return true;
    case "caller-error":
    case "ignore":
    case "cancelled":
    case "success":
      return false;
    default:
      throw new TypeError(
        `classify must return an outcome class such as { type: "transient-failure" }. Received ${String((outcome as { type: unknown }).type)}.`,
      );
  }
}
