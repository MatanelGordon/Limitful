import type { ThroughputRule } from "../../throughput-rule.js";
import { maxCostOf } from "../throughput/meter.js";

/**
 * True if `rule` lets fewer jobs of cost 1 start over time than `other`, or as
 * many over time but fewer at once.
 */
export function isStricter(
  rule: ThroughputRule,
  other: ThroughputRule,
): boolean {
  const difference = startsPerMs(rule) - startsPerMs(other);
  return (
    difference < 0 || (difference === 0 && mostAtOnce(rule) < mostAtOnce(other))
  );
}

function startsPerMs({
  limit,
  minimumStartSpacing,
  per,
  quota,
}: ThroughputRule): number {
  return Math.min(
    limit / per,
    // Without spacing this is Infinity.
    1 / (minimumStartSpacing ?? 0),
    quota === undefined || quota.type === "manual"
      ? Infinity
      : quota.credits / quota.every,
  );
}

const mostAtOnce = (rule: ThroughputRule): number =>
  rule.smooth || (rule.minimumStartSpacing ?? 0) > 0 ? 1 : maxCostOf(rule);
