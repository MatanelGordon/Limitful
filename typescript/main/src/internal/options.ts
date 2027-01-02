import { type Clock, systemClock } from "../clock.js";
import type {
  ConfigurationWarning,
  OwnerOptions,
  QueueOptions,
} from "../controller.js";
import type { LaneOptions } from "./lane.js";
import { ignoreRejection } from "./user-values.js";
import {
  optionalDuration,
  requireFunction,
  requireInteger,
  requireMethod,
} from "./validate.js";

export const DEFAULT_MAX_QUEUED = 1_024;

/** Checks queue options. `path` prefixes names in messages, such as `groups.free.`. */
export function readQueueOptions(
  options: QueueOptions,
  path = "",
): Omit<LaneOptions, "group"> {
  const overflow = options.overflow ?? { type: "reject" };
  if (overflow.type !== "reject" && overflow.type !== "wait") {
    throw new TypeError(
      `${path}overflow.type must be "reject" or "wait". Received ${String((overflow as { type: unknown }).type)}.`,
    );
  }
  const waits = overflow.type === "wait";
  return {
    maxQueued: requireInteger(
      `${path}maxQueued`,
      options.maxQueued ?? DEFAULT_MAX_QUEUED,
    ),
    rejectsWhenFull: !waits,
    maxWaiting: !waits
      ? 0
      : overflow.maxWaiting === "unbounded"
        ? Infinity
        : requireInteger(`${path}overflow.maxWaiting`, overflow.maxWaiting),
    preAdmissionTimeout: waits
      ? optionalDuration(
          `${path}overflow.preAdmissionTimeout`,
          overflow.preAdmissionTimeout,
        )
      : undefined,
    queueWaitTimeout: optionalDuration(
      `${path}queueWaitTimeout`,
      options.queueWaitTimeout,
    ),
    executionTimeout: optionalDuration(
      `${path}executionTimeout`,
      options.executionTimeout,
    ),
  };
}

/** Warnings about a queue that will work but has no memory bound. */
export const queueWarnings = (
  lane: Pick<LaneOptions, "maxWaiting">,
  path = "",
): readonly ConfigurationWarning[] =>
  lane.maxWaiting === Infinity
    ? [
        {
          code: "unbounded-waiting",
          message: `${path}overflow.maxWaiting is "unbounded", so the number of waiting callers, and the memory they use, has no limit.`,
        },
      ]
    : [];

export type Owner = Readonly<{
  clock: Clock;
  gracefulShutdownPeriod: OwnerOptions["gracefulShutdownPeriod"] | undefined;
  onListenerError: OwnerOptions["onListenerError"] | undefined;
  onWarning: OwnerOptions["onWarning"] | undefined;
}>;

export function readOwnerOptions(options: OwnerOptions): Owner {
  const { clock = systemClock, onListenerError, onWarning } = options;
  requireMethod("clock", clock, "now");
  requireMethod("clock", clock, "setTimer");
  if (onListenerError !== undefined) {
    requireFunction("onListenerError", onListenerError);
  }
  if (onWarning !== undefined) requireFunction("onWarning", onWarning);
  return {
    clock,
    gracefulShutdownPeriod: optionalDuration(
      "gracefulShutdownPeriod",
      options.gracefulShutdownPeriod,
    ),
    onListenerError,
    onWarning,
  };
}

/** Freezes the warnings and passes each one to the caller's hook. */
export function announceWarnings(
  warnings: readonly ConfigurationWarning[],
  owner: Owner,
): readonly ConfigurationWarning[] {
  const frozen = Object.freeze(warnings.map((it) => Object.freeze({ ...it })));
  for (const warning of frozen) {
    const returned: unknown = owner.onWarning?.(warning);
    ignoreRejection(returned);
  }
  return frozen;
}
