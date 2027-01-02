import type { ConfigurationWarning } from "./controller.js";
import type { Duration } from "./duration.js";
import type { LimitfulError, TaskFailed } from "./errors.js";
import {
  DEFAULT_EXIT_AFTER,
  overclockOnDemand,
} from "./internal/adaptive/overclock.js";
import { readSettings } from "./internal/adaptive/settings.js";
import { optionalDuration, requireFunction } from "./internal/validate.js";
import type { OutcomeClass } from "./retry.js";
import type { ThroughputStrategy } from "./throughput-rule.js";
import { ignoreRejection } from "./internal/user-values.js";

/** What a policy remembers between samples. Treat it as immutable. It starts as `{}`. */
export type AdaptivePolicyState = Readonly<Record<string, unknown>>;

/** How a task that ran ended. Cancelled tasks say nothing about capacity and are left out. */
export type AdaptiveOutcome =
  | Readonly<{ ok: true; value: unknown }>
  | Readonly<{
      ok: false;
      error: LimitfulError | TaskFailed<object>;
    }>;

/**
 * A cached measurement of how much pressure a dependency is under, from 0 to 1.
 * `current()` of a `Probe<number>` has this shape.
 */
export type SafetyReading =
  | Readonly<{ type: "empty" }>
  | Readonly<{ type: "value"; value: number; isFresh: boolean }>;

/** The safety reading a sample was taken with. `none` means that no source is configured. */
export type SafetySignal =
  | Readonly<{ type: "none" }>
  | Readonly<{ type: "fresh"; pressure: number }>
  /** Too old, or not measured yet. The controller returns to its normal capacity. */
  | Readonly<{ type: "stale" }>
  /** The source threw or returned no number from 0 to 1. */
  | Readonly<{ type: "invalid" }>;

/** Why capacity changed or did not. The set is fixed, so it is safe as a metric label. */
export type CapacityReason =
  /** For proposals. */
  | "steady"
  | "sustained-demand"
  | "demand-fell"
  | "downstream-throttled"
  | "downstream-overloaded"
  | "safety-pressure"
  | "stale-safety-signal"
  | "recovered"
  | "custom"
  /** Given by the controller. */
  | "invalid-safety-signal"
  | "invalid-proposal"
  | "policy-threw"
  | "classifier-threw"
  | "not-sustained"
  | "cooling-down"
  | "above-ceiling"
  | "below-minimum"
  | "overclock-expired"
  | "limit-updated"
  | "closing";

/** What a policy asks for. The controller decides whether and when to follow it. */
export type CapacityProposal =
  | Readonly<{ type: "keep"; reason: CapacityReason }>
  /** Returns to the normal capacity at once. */
  | Readonly<{ type: "nominal"; reason: CapacityReason }>
  /**
   * A lower capacity applies at once. A higher one has to be asked for during
   * `enterAfter`. Capacities are whole numbers: a raise is rounded up, anything
   * else down.
   */
  | Readonly<{ type: "set"; capacity: number; reason: CapacityReason }>;

/**
 * - `nominal`: the normal capacity is in force.
 * - `lowered`: less than that.
 * - `overclocked`: more than that, for a limited time.
 * - `cooling-down`: normal, and not allowed to overclock yet.
 */
export type CapacityPhase =
  "nominal" | "lowered" | "overclocked" | "cooling-down";

/** What a policy may base its proposal on. Counts cover the time since the previous sample. */
export type AdaptiveSample = Readonly<{
  /** The controller's clock, in milliseconds. */
  now: number;
  /** Time since the previous sample, or since work arrived. */
  elapsedMs: number;
  /** The number given to the controller. Nothing ever exceeds it. */
  ceiling: number;
  /** The normal capacity. */
  nominal: number;
  /** The lowest capacity a proposal can reach. */
  minimum: number;
  /** The capacity in force now. */
  effective: number;
  phase: CapacityPhase;
  /**
   * Running tasks, or credits spent during the last `per`. Until a whole `per`
   * has passed since work arrived or capacity was raised, it is estimated from
   * that time, unless `isWarmingUp`.
   */
  used: number;
  /**
   * Work arrived or capacity was raised so short a time ago that a low `used`
   * does not mean low demand yet. Never true on a rate controller.
   */
  isWarmingUp: boolean;
  /** Queued calls, including callers waiting for queue room. */
  queued: number;
  /**
   * Queued work is held back by this capacity, and not by a quota or something
   * else. Short bursts do not count if they leave much of the capacity unused
   * between two samples.
   */
  isSaturated: boolean;
  /**
   * The strongest signal: throttled, then overloaded, transient failure and
   * success. `ignore` if nothing ended that says something about capacity.
   */
  outcome: OutcomeClass;
  /** How many tasks ended in each class. Caller errors and ignored outcomes are left out. */
  outcomes: Readonly<
    Record<"success" | "throttled" | "overloaded" | "transient-failure", number>
  >;
  safety: SafetySignal;
}>;

export type AdaptiveDecision<State extends object = AdaptivePolicyState> =
  Readonly<{
    state: State;
    proposal: CapacityProposal;
  }>;

/** Limits the controller puts on any policy, and the signals it collects for it. */
export type AdaptiveSettings = Readonly<{
  /**
   * The normal capacity. The number given to the controller is the ceiling, so
   * only a lower value here leaves room to overclock. Defaults to the ceiling.
   */
  nominal?: number | undefined;
  /** The lowest capacity the policy can set. Defaults to 1. */
  minimum?: number | undefined;
  /** Time between samples while there is work or capacity is not normal. Defaults to 1 second. */
  every?: Duration | undefined;
  /** How long the policy has to keep asking for more before it gets it. Defaults to 10 seconds. */
  enterAfter?: Duration | undefined;
  /**
   * The longest time above the normal capacity. Defaults to 1 minute. A limit per
   * window needs more than its `per`, because going above normal adds nothing
   * to the window that is running.
   */
  overclockFor?: Duration | undefined;
  /** The shortest time between two overclocks. Defaults to 1 minute. */
  cooldown?: Duration | undefined;
  /**
   * Says what the end of a task means for the dependency. Without it, a failure
   * counts as `transient-failure`, which never lowers capacity. It must be fast
   * and never changes what the caller receives. If it throws, capacity returns
   * to normal, with one event for each task.
   */
  classify?: ((outcome: AdaptiveOutcome) => OutcomeClass) | undefined;
  /** Returns a cached reading, for example `() => probe.current()`. It must be fast. */
  safety?: (() => SafetyReading) | undefined;
}>;

/**
 * Proposes a capacity from a sample. It is called at most once per interval, and
 * must be fast and free of side effects.
 *
 * A plain function can only lower capacity, because its normal capacity is the
 * ceiling. {@link createAdaptivePolicy} adds the settings that allow more.
 *
 * If the policy, the classifier or the safety reading fails, capacity returns to
 * normal at once, also from a lower one. So choose a normal capacity that is
 * safe without any signal. Once `close()` was called the policy is not asked
 * any more, and a lowered capacity stays as it is until the queue is empty.
 */
export interface AdaptiveCapacityPolicy {
  (previous: AdaptivePolicyState, sample: AdaptiveSample): AdaptiveDecision;
  readonly settings?: AdaptiveSettings | undefined;
  readonly initialState?: AdaptivePolicyState | undefined;
  /** Called when a controller is created. What it returns becomes part of `warnings`. */
  readonly check?: PolicyCheck | undefined;
}

/** Finds settings that work but make no sense for this controller. */
export type PolicyCheck = (
  controller: Readonly<{
    ceiling: number;
    /** Only on a controller that limits work over time. */
    per?: Duration | undefined;
    strategy?: ThroughputStrategy | undefined;
  }>,
) => readonly ConfigurationWarning[];

export type AdaptivePolicyOptions<State extends object> = AdaptiveSettings &
  Readonly<{
    initialState: State;
    decide: (
      previous: Readonly<State>,
      sample: AdaptiveSample,
    ) => AdaptiveDecision<State>;
    /** Adds warnings to the ones every policy has. */
    check?: PolicyCheck | undefined;
  }>;

export type OverclockOptions = Omit<AdaptiveSettings, "nominal" | "minimum"> &
  Readonly<{
    /** The normal capacity. The controller's own number is how far it may go. */
    nominal: number;
    /** How long use has to stay under 80 percent of `nominal` before an overclock ends. Defaults to 5 seconds. */
    exitAfter?: Duration | undefined;
  }>;

/** State changes of an adaptive controller. */
export type AdaptiveEvent =
  | Readonly<{
      type: "capacity-changed";
      controllerId: string;
      occurredAt: number;
      previousCapacity: number;
      effectiveCapacity: number;
      nominalCapacity: number;
      /** What the policy asked for, before the controller limited it. */
      proposedCapacity?: number;
      phase: CapacityPhase;
      reason: CapacityReason;
      /** What the policy or the classifier threw. */
      error?: unknown;
    }>
  | Readonly<{
      /** A proposal had no effect, or a policy failed while nothing had to change. */
      type: "adaptation-rejected";
      controllerId: string;
      occurredAt: number;
      effectiveCapacity: number;
      proposedCapacity?: number;
      reason: CapacityReason;
      error?: unknown;
    }>;

export type AdaptiveSnapshot = Readonly<{
  nominal: number;
  minimum: number;
  effective: number;
  phase: CapacityPhase;
  /** Why the effective capacity was last changed. Undefined if it never was. */
  reason: CapacityReason | undefined;
  /** Time left of the current overclock. */
  overclockEndsIn: Duration | undefined;
  /** Time until the next overclock is allowed. */
  cooldownEndsIn: Duration | undefined;
  /** The safety signal of the latest sample. */
  safety: SafetySignal;
}>;

/**
 * Creates a policy from a function and the settings a controller enforces
 * around it. Nothing is shared between controllers that use the same policy.
 *
 * If the state is a union, name its type: `createAdaptivePolicy<Mode>(...)`.
 */
export function createAdaptivePolicy<State extends object>(
  options: AdaptivePolicyOptions<State>,
): AdaptiveCapacityPolicy {
  const { check, decide, initialState, ...settings } = options;
  requireFunction("decide", decide);
  if (check !== undefined) requireFunction("check", check);
  const { minimum, nominal, overclockFor } = readSettings(settings);
  return definePolicy(
    settings,
    decide,
    initialState,
    ({ ceiling, ...time }) => [
      ...(nominal !== undefined && nominal > ceiling
        ? [
            {
              code: "nominal-above-ceiling",
              message: `The policy's nominal is ${nominal}, but the controller never allows more than ${ceiling}.`,
            },
          ]
        : []),
      ...(minimum > Math.min(nominal ?? ceiling, ceiling)
        ? [
            {
              code: "minimum-above-nominal",
              message: `The policy's minimum is ${minimum}, above its normal capacity of ${Math.min(nominal ?? ceiling, ceiling)}, so it can never lower capacity.`,
            },
          ]
        : []),
      ...(nominal === undefined
        ? []
        : tooShortToHelp(nominal, overclockFor, { ceiling, ...time })),
      ...(ignoreRejection(check?.({ ceiling, ...time })) ?? []),
    ],
  );
}

/** A window starts more work only once it has passed after the raise. */
const tooShortToHelp = (
  nominal: number,
  overclockFor: Duration,
  { ceiling, per, strategy }: Parameters<PolicyCheck>[0],
): readonly ConfigurationWarning[] =>
  nominal < ceiling &&
  per !== undefined &&
  overclockFor <= per &&
  strategy?.type !== "token-bucket"
    ? [
        {
          code: "overclock-too-short",
          message: `An overclock ends after ${overclockFor} ms, but a higher limit only counts once the current period of ${per} ms is over, so it may end before it starts more work. Set overclockFor to more than per.`,
        },
      ]
    : [];

/**
 * Creates a policy that goes from `nominal` to the controller's ceiling while
 * queued work keeps waiting for capacity.
 *
 * It returns to `nominal` when demand falls, when a task is classified as
 * throttled or overloaded, when safety pressure reaches 0.8, and after
 * `overclockFor`. Demand has fallen once less than 80 percent of `nominal` was
 * used for `exitAfter`. A throughput controller first looks at a whole `per`.
 */
export function createDefaultOverclockPolicy(
  options: OverclockOptions,
): AdaptiveCapacityPolicy {
  const { exitAfter: givenExit, ...settings } = options;
  const exitAfter =
    optionalDuration("exitAfter", givenExit) ?? DEFAULT_EXIT_AFTER;
  const { nominal, overclockFor } = readSettings(settings);
  if (nominal === undefined) {
    throw new TypeError("nominal is required: the capacity to normally use.");
  }
  return definePolicy(
    settings,
    overclockOnDemand(exitAfter),
    {},
    ({ ceiling, ...time }) =>
      nominal < ceiling
        ? tooShortToHelp(nominal, overclockFor, { ceiling, ...time })
        : [
            {
              code: "no-room-to-overclock",
              message: `The policy's nominal is ${nominal} and the controller never allows more than ${ceiling}, so it can never overclock.`,
            },
          ],
  );
}

const definePolicy = <State extends object>(
  settings: AdaptiveSettings,
  decide: AdaptivePolicyOptions<State>["decide"],
  initialState: State,
  check: PolicyCheck,
): AdaptiveCapacityPolicy =>
  Object.freeze(
    Object.assign(
      // The controller only ever passes back `initialState` or a returned state.
      (previous: AdaptivePolicyState, sample: AdaptiveSample) =>
        decide(previous as State, sample) as AdaptiveDecision,
      {
        settings: Object.freeze(settings),
        initialState: initialState as AdaptivePolicyState,
        check,
      },
    ),
  );
