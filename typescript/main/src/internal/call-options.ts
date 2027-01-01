import type { CallOptions } from "../controller.js";

/**
 * Explains what is wrong with a call's options, or returns undefined. Options
 * a controller does not support are refused rather than ignored.
 */
export function invalidCallOptions(
  options: CallOptions,
  rules: Readonly<{ maxCost: number | undefined }>,
): string | undefined {
  const { cost, id, priority, startDeadline } = options;
  if (id !== undefined && (typeof id !== "string" || id === "")) {
    return "id must be a non-empty string.";
  }
  if (priority !== undefined && !Number.isSafeInteger(priority)) {
    return `priority must be a whole number. Received ${String(priority)}.`;
  }
  if (
    startDeadline !== undefined &&
    !(
      startDeadline.type === "within" &&
      Number.isFinite(startDeadline.duration) &&
      startDeadline.duration >= 0
    )
  ) {
    return "startDeadline must come from startWithin(duration).";
  }
  return cost === undefined ? undefined : invalidCost(cost, rules.maxCost);
}

function invalidCost(
  cost: number,
  maxCost: number | undefined,
): string | undefined {
  if (maxCost === undefined) {
    return "cost is not supported here: this limit counts running tasks, and each call counts as one.";
  }
  if (!Number.isSafeInteger(cost) || cost < 1) {
    return `cost must be a whole number of at least 1. Received ${String(cost)}.`;
  }
  return cost > maxCost
    ? `cost ${cost} can never start: the most this controller can spend at once is ${maxCost}.`
    : undefined;
}
