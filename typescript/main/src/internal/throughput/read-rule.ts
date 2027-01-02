import type { Duration } from "../../duration.js";
import type {
  Quota,
  ThroughputRule,
  ThroughputStrategy,
} from "../../throughput-rule.js";
import {
  optionalDuration,
  requireDuration,
  requireInteger,
} from "../validate.js";

/** Checks a rule and copies only its own fields. `path` prefixes names in messages. */
export function readThroughputRule(
  options: ThroughputRule,
  path = "",
): ThroughputRule {
  const spacing = optionalDuration(
    `${path}minimumStartSpacing`,
    options.minimumStartSpacing,
  );
  const { smooth } = options;
  if (smooth !== undefined && typeof smooth !== "boolean") {
    throw new TypeError(
      `${path}smooth must be true or false. Received ${String(smooth)}.`,
    );
  }
  return Object.freeze({
    limit: requireInteger(`${path}limit`, options.limit),
    per: requirePeriod(`${path}per`, options.per),
    strategy: readStrategy(options.strategy, `${path}strategy`),
    ...(spacing === undefined ? {} : { minimumStartSpacing: spacing }),
    ...(smooth === undefined ? {} : { smooth }),
    ...(options.quota === undefined
      ? {}
      : { quota: readQuota(options.quota, `${path}quota`) }),
  });
}

/** Shorter periods cannot be told apart by timers, or added to a clock reading. */
function requirePeriod(name: string, value: unknown): Duration {
  const period = requireDuration(name, value);
  if (period < 1) {
    throw new RangeError(
      `${name} must be at least 1 millisecond. Received ${period}.`,
    );
  }
  return period;
}

function readStrategy(
  strategy: ThroughputStrategy | undefined,
  path: string,
): ThroughputStrategy {
  switch (strategy?.type) {
    case "fixed-window":
    case "sliding-window":
      return Object.freeze({ type: strategy.type });
    case "token-bucket": {
      const capacity = requireInteger(`${path}.capacity`, strategy.capacity);
      const initialTokens = requireAtMost(
        `${path}.initialTokens`,
        requireInteger(
          `${path}.initialTokens`,
          strategy.initialTokens ?? capacity,
          0,
        ),
        capacity,
      );
      return Object.freeze({ type: "token-bucket", capacity, initialTokens });
    }
    default:
      throw new TypeError(
        `${path} is required. Choose { type: "fixed-window" }, { type: "sliding-window" } or { type: "token-bucket", capacity }.`,
      );
  }
}

function readQuota(quota: Quota, path: string): Quota {
  const capacity = requireInteger(`${path}.capacity`, quota.capacity);
  const upToCapacity = (name: string, value: unknown, minimum: number) =>
    requireAtMost(
      `${path}.${name}`,
      requireInteger(`${path}.${name}`, value, minimum),
      capacity,
    );
  switch (quota.type) {
    case "manual":
      return Object.freeze({
        type: "manual",
        capacity,
        initialCredits: upToCapacity("initialCredits", quota.initialCredits, 0),
      });
    case "refill":
      return Object.freeze({
        type: "refill",
        capacity,
        initialCredits: upToCapacity("initialCredits", quota.initialCredits, 0),
        credits: upToCapacity("credits", quota.credits, 1),
        every: requirePeriod(`${path}.every`, quota.every),
      });
    case "reset":
      return Object.freeze({
        type: "reset",
        capacity,
        credits: upToCapacity("credits", quota.credits, 1),
        every: requirePeriod(`${path}.every`, quota.every),
      });
    default:
      throw new TypeError(
        `${path}.type must be "manual", "refill" or "reset". Received ${String((quota as { type: unknown }).type)}.`,
      );
  }
}

function requireAtMost(name: string, value: number, capacity: number): number {
  if (value > capacity) {
    throw new RangeError(
      `${name} must not exceed the capacity of ${capacity}. Received ${value}.`,
    );
  }
  return value;
}
