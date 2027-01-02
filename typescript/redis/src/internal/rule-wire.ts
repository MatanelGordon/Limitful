import type { ThroughputRule } from "limitful";

/** A rule as the throughput script reads it. Equal rules give equal text. */
export function encodeRule({
  limit,
  per,
  strategy,
  minimumStartSpacing,
  smooth = false,
  quota,
}: ThroughputRule): string {
  const bucket =
    strategy.type === "token-bucket"
      ? [strategy.capacity, strategy.initialTokens ?? strategy.capacity]
      : [limit, limit];
  return [
    KINDS[strategy.type],
    limit,
    per,
    ...bucket,
    minimumStartSpacing ?? 0,
    smooth ? 1 : 0,
    quota?.type ?? "none",
    quota?.capacity ?? 0,
    quota === undefined || quota.type === "reset" ? 0 : quota.initialCredits,
    quota === undefined || quota.type === "manual" ? 0 : quota.credits,
    quota === undefined || quota.type === "manual" ? 0 : quota.every,
  ].join("|");
}

const KINDS = {
  "fixed-window": "fixed",
  "sliding-window": "sliding",
  "token-bucket": "token",
} as const;

/** How long after a start, in milliseconds, it can still make a difference to the rule. */
export function memoryOf({ limit, per, strategy, quota }: ThroughputRule) {
  const window =
    strategy.type === "token-bucket" ? (strategy.capacity / limit) * per : per;
  switch (quota?.type) {
    case undefined:
      return window;
    case "manual":
      return Infinity;
    case "refill":
      return Math.max(
        window,
        Math.ceil(quota.capacity / quota.credits) * quota.every,
      );
    case "reset":
      return Math.max(window, quota.every);
  }
}
