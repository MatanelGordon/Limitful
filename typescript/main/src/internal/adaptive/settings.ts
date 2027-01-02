import type {
  AdaptiveCapacityPolicy,
  AdaptiveDecision,
  AdaptiveSettings,
  CapacityProposal,
  CapacityReason,
  PolicyCheck,
  SafetySignal,
} from "../../adaptive-capacity.js";
import type { ConfigurationWarning } from "../../controller.js";
import { type Duration, minutes, seconds } from "../../duration.js";
import {
  optionalDuration,
  requireFunction,
  requireInteger,
} from "../validate.js";

/** Checked {@link AdaptiveSettings} with their defaults applied. */
export type PolicySettings = Readonly<{
  /** Undefined means the ceiling of the controller. */
  nominal: number | undefined;
  minimum: number;
  every: Duration;
  enterAfter: Duration;
  overclockFor: Duration;
  cooldown: Duration;
  classify: AdaptiveSettings["classify"];
  safety: AdaptiveSettings["safety"];
}>;

/** A policy that was checked for one limit. Any number of controllers can use it. */
export type CheckedPolicy = Readonly<{
  decide: AdaptiveCapacityPolicy;
  settings: PolicySettings;
  /** The number the user gave the controller. */
  ceiling: number;
  warnings: readonly ConfigurationWarning[];
}>;

/** What the check of a policy gets to know about a controller. */
export type LimitToCheck = Parameters<PolicyCheck>[0];

/** Runs the policy's own check. `path` prefixes names in messages. */
export function readPolicy(
  policy: AdaptiveCapacityPolicy,
  controller: LimitToCheck,
  path = "",
): CheckedPolicy {
  requireFunction(`${path}adaptive`, policy);
  const settings = readSettings(policy.settings ?? {});
  const warnings = policy.check?.(controller) ?? [];
  return {
    decide: policy,
    settings,
    ceiling: controller.ceiling,
    warnings:
      path === ""
        ? warnings
        : warnings.map(({ code, message }) => ({
            code,
            message: `${path}adaptive: ${message}`,
          })),
  };
}

export function readSettings(settings: AdaptiveSettings): PolicySettings {
  const { classify, nominal, safety } = settings;
  if (classify !== undefined) requireFunction("classify", classify);
  if (safety !== undefined) requireFunction("safety", safety);
  return {
    nominal:
      nominal === undefined ? undefined : requireInteger("nominal", nominal),
    minimum: requireInteger("minimum", settings.minimum ?? 1),
    every: optionalDuration("every", settings.every) ?? seconds(1),
    enterAfter:
      optionalDuration("enterAfter", settings.enterAfter) ?? seconds(10),
    overclockFor:
      optionalDuration("overclockFor", settings.overclockFor) ?? minutes(1),
    cooldown: optionalDuration("cooldown", settings.cooldown) ?? minutes(1),
    classify,
    safety,
  };
}

const REASONS: ReadonlySet<unknown> = new Set(
  // A record, so that the compiler finds a reason that is missing here.
  Object.keys({
    steady: true,
    "sustained-demand": true,
    "demand-fell": true,
    "downstream-throttled": true,
    "downstream-overloaded": true,
    "safety-pressure": true,
    "stale-safety-signal": true,
    recovered: true,
    custom: true,
    "invalid-safety-signal": true,
    "invalid-proposal": true,
    "policy-threw": true,
    "classifier-threw": true,
    "not-sustained": true,
    "cooling-down": true,
    "above-ceiling": true,
    "below-minimum": true,
    "overclock-expired": true,
    "limit-updated": true,
    closing: true,
  } satisfies Record<CapacityReason, true>),
);

const isObject = (value: unknown): value is Readonly<Record<string, unknown>> =>
  typeof value === "object" && value !== null;

/**
 * A promise is refused like any other wrong value. Without this, one that
 * rejects would also end a Node process.
 */
export function ignoreRejection(returned: unknown): void {
  if (returned instanceof Promise) returned.catch(() => undefined);
}

/** What a policy returned, or undefined if it cannot be used. */
export function readDecision(returned: unknown): AdaptiveDecision | undefined {
  ignoreRejection(returned);
  if (!isObject(returned)) return undefined;
  const { proposal, state } = returned;
  return isObject(state) && isProposal(proposal)
    ? { state, proposal }
    : undefined;
}

const isProposal = (value: unknown): value is CapacityProposal =>
  isObject(value) &&
  REASONS.has(value["reason"]) &&
  (value["type"] === "keep" ||
    value["type"] === "nominal" ||
    (value["type"] === "set" && Number.isFinite(value["capacity"])));

/** Reads the cached safety measurement. A source that fails is as bad as a wrong value. */
export function readSafety(source: AdaptiveSettings["safety"]): Readonly<{
  signal: SafetySignal;
  error?: unknown;
}> {
  if (source === undefined) return { signal: { type: "none" } };
  try {
    return { signal: signalOf(source()) };
  } catch (error) {
    return { signal: { type: "invalid" }, error };
  }
}

function signalOf(reading: unknown): SafetySignal {
  ignoreRejection(reading);
  if (!isObject(reading)) return { type: "invalid" };
  const { isFresh, type, value: pressure } = reading;
  if (type === "empty") return { type: "stale" };
  if (type !== "value" || typeof isFresh !== "boolean") {
    return { type: "invalid" };
  }
  if (!isFresh) return { type: "stale" };
  return typeof pressure === "number" && pressure >= 0 && pressure <= 1
    ? { type: "fresh", pressure }
    : { type: "invalid" };
}
