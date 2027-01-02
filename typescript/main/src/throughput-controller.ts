import type {
  AdaptiveCapacityPolicy,
  AdaptiveEvent,
  AdaptiveSnapshot,
} from "./adaptive-capacity.js";
import type {
  CommonControllerOptions,
  Controller,
  ControllerEvent,
  ControllerSnapshot,
} from "./controller.js";
import type { Duration } from "./duration.js";
import { libraryError } from "./errors.js";
import { readConnection, ruleToCheck } from "./internal/connection.js";
import { createScheduledController } from "./internal/controller-base.js";
import {
  queueWarnings,
  readOwnerOptions,
  readQueueOptions,
} from "./internal/options.js";
import { maxCostOf } from "./internal/throughput/meter.js";
import { readThroughputRule } from "./internal/throughput/read-rule.js";
import { ThroughputLimit } from "./internal/throughput/throughput-limit.js";
import { requireInteger } from "./internal/validate.js";
import {
  fail,
  type LimitfulPromise,
  settledResult,
  succeed,
} from "./result.js";
import type { ThroughputRule, ThroughputStrategy } from "./throughput-rule.js";

export type ThroughputControllerOptions = CommonControllerOptions &
  ThroughputRule &
  Readonly<{
    /** Moves the limit with the load, never above `limit`. Without it, the limit is fixed. */
    adaptive?: AdaptiveCapacityPolicy | undefined;
  }>;

/**
 * A complete new rule. Settings it leaves out are turned off, not kept.
 * `initialTokens` has no effect, and neither has the `initialCredits` of a quota
 * that replaces another: stored credits carry over, up to the new capacity.
 */
export type ThroughputUpdate = ThroughputRule &
  Readonly<{
    /** Refuses the update if the configuration has changed since this generation. */
    expectedGeneration?: number | undefined;
    /** A new queue bound. Left out, the bound stays as it is. */
    maxQueued?: number | undefined;
  }>;

export type UpdateError =
  | Readonly<{ type: "controller-closed" }>
  | Readonly<{ type: "generation-mismatch"; expected: number; actual: number }>
  | Readonly<{ type: "invalid-update"; reason: string }>
  /** A queued job costs more than the new rule would ever allow at once. */
  | Readonly<{ type: "queued-cost-too-high"; cost: number; maxCost: number }>;

/** A change to the quota's balance. The balance never exceeds the capacity. */
export type QuotaAdjustment = Readonly<{
  type: "add" | "subtract" | "set";
  credits: number;
}>;

export type QuotaAdjustmentError =
  | Readonly<{ type: "controller-closed" }>
  | Readonly<{ type: "no-quota" }>
  /** The balance belongs to a synchronization scope, which cannot adjust it yet. */
  | Readonly<{ type: "quota-is-shared" }>
  | Readonly<{ type: "invalid-adjustment"; reason: string }>
  /** A subtraction larger than the balance changes nothing. */
  | Readonly<{ type: "insufficient-credits"; balance: number }>;

export type ThroughputSnapshot = ControllerSnapshot &
  Readonly<{
    limit: number;
    /** The limit in force now. It differs from `limit` only with an adaptive policy. */
    effectiveLimit: number;
    /** Only with an adaptive policy. */
    adaptive?: AdaptiveSnapshot;
    per: Duration;
    strategy: ThroughputStrategy;
    /** Rises by one with every accepted `update()`. Starts at 1. */
    generation: number;
    /**
     * Credits the strategy would allow right now, before pacing and quota. With
     * `synchronization`, other controllers may have spent some of them, and the
     * same is true of `quota` and `nextStartIn`.
     */
    availableCredits: number;
    /** Credits spent since creation. */
    spentCredits: number;
    quota?: Readonly<{ balance: number; capacity: number }>;
    /** How long until a job of cost 1 could start, ignoring the queue. Undefined if time alone is not enough. */
    nextStartIn: Duration | undefined;
  }>;

/** Events only a {@link ThroughputController} emits. */
export type ThroughputOnlyEvent =
  | Readonly<{
      type: "credits-spent";
      controllerId: string;
      occurredAt: number;
      jobId: string;
      taskName?: string;
      group?: string;
      cost: number;
    }>
  | Readonly<{
      /** Queued work has to wait for the limit. */
      type: "eligibility-delayed";
      controllerId: string;
      occurredAt: number;
      waitMs: number;
    }>
  | Readonly<{
      type: "quota-adjusted";
      controllerId: string;
      occurredAt: number;
      balance: number;
      previousBalance: number;
    }>
  | Readonly<{
      type: "configuration-updated";
      controllerId: string;
      occurredAt: number;
      generation: number;
      previousGeneration: number;
    }>;

export type ThroughputEvent =
  ControllerEvent | ThroughputOnlyEvent | AdaptiveEvent;

/** Limits how much work starts over time. */
export interface ThroughputController extends Controller<
  ThroughputSnapshot,
  ThroughputEvent
> {
  readonly kind: "throughput-controller";
  /**
   * Replaces the rule in one step. Work already started keeps counting, so a
   * higher limit never causes a sudden burst.
   */
  update(next: ThroughputUpdate): LimitfulPromise<void, UpdateError>;
  /** Changes the balance of the configured quota. */
  adjustQuota(
    adjustment: QuotaAdjustment,
  ): LimitfulPromise<void, QuotaAdjustmentError>;
}

/**
 * Creates a controller that starts at most `limit` credits of work per `per`
 * and queues the rest. A call costs one credit unless it sets `cost`.
 *
 * It does not limit how many tasks run at the same time. Combine it with a
 * rate controller for that.
 */
export function createThroughputController(
  options: ThroughputControllerOptions,
): ThroughputController {
  const firstRule = readThroughputRule(options);
  const connection = readConnection(options, ruleToCheck(firstRule), {
    name: "ThroughputController",
    limit: "throughput",
  });
  const isShared = connection.scope !== undefined;
  if (isShared) requireShareable(firstRule);
  const lane = readQueueOptions(options);
  const owner = readOwnerOptions(options);
  const { clock } = owner;
  const limit = new ThroughputLimit(firstRule, connection, clock.now());
  const { gate } = limit;
  const { adaptation, controller, scheduler } =
    createScheduledController<ThroughputEvent>({
      idPrefix: "throughput",
      owner,
      warnings: queueWarnings(lane),
      lanes: [lane],
      limit,
    });

  // A drain may need either method to be able to finish.
  const isClosed = (): boolean => scheduler.snapshot().state === "closed";

  const update = (next: ThroughputUpdate): UpdateError | undefined => {
    if (isClosed()) return { type: "controller-closed" };
    const { expectedGeneration: expected } = next;
    const { generation: previousGeneration } = limit;
    if (expected !== undefined && expected !== previousGeneration) {
      const actual = previousGeneration;
      return { type: "generation-mismatch", expected, actual };
    }
    let nextRule: ThroughputRule;
    let maxQueued: number | undefined;
    try {
      nextRule = readThroughputRule(next);
      if (isShared) requireShareable(nextRule);
      maxQueued =
        next.maxQueued === undefined
          ? undefined
          : requireInteger("maxQueued", next.maxQueued);
    } catch (error) {
      return { type: "invalid-update", reason: messageOf(error) };
    }
    const maxCost = maxCostOf(nextRule);
    const cost = scheduler.highestPendingCost(0);
    if (cost > maxCost) return { type: "queued-cost-too-high", cost, maxCost };
    scheduler.reconfigure(
      () => {
        adaptation?.setCeiling(nextRule.limit);
        limit.replaceRule(nextRule, clock.now(), adaptation?.effective);
        if (maxQueued !== undefined) scheduler.setMaxQueued(0, maxQueued);
      },
      () => ({
        type: "configuration-updated",
        generation: limit.generation,
        previousGeneration,
      }),
    );
    return undefined;
  };

  const adjustQuota = ({
    credits,
    type,
  }: QuotaAdjustment): QuotaAdjustmentError | undefined => {
    if (isClosed()) return { type: "controller-closed" };
    const { quota } = gate.meter;
    if (quota === undefined) return { type: "no-quota" };
    if (isShared) return { type: "quota-is-shared" };
    const reason = invalidAdjustment(type, credits);
    if (reason !== undefined) return { type: "invalid-adjustment", reason };
    const previousBalance = quota.balance(clock.now());
    if (type === "subtract" && credits > previousBalance) {
      return { type: "insufficient-credits", balance: previousBalance };
    }
    scheduler.reconfigure(
      () => {
        if (type === "set") quota.set(credits);
        else quota.add(type === "add" ? credits : -credits);
      },
      () => ({
        type: "quota-adjusted",
        balance: quota.balance(clock.now()),
        previousBalance,
      }),
    );
    return undefined;
  };

  return Object.freeze({
    ...controller,
    kind: "throughput-controller",
    update: (next: ThroughputUpdate) => settle(update(next)),
    adjustQuota: (adjustment: QuotaAdjustment) =>
      settle(adjustQuota(adjustment)),
    snapshot: () => {
      const now = clock.now();
      const { meter } = gate;
      const { per, strategy } = meter.rule;
      const at = meter.eligibleAt(1, now);
      return Object.freeze({
        ...scheduler.snapshot(),
        limit: meter.rule.limit,
        effectiveLimit: meter.limit,
        ...(adaptation && { adaptive: adaptation.snapshot() }),
        per,
        strategy,
        generation: limit.generation,
        availableCredits: meter.available(now),
        spentCredits: gate.spentCredits,
        ...(meter.quota === undefined
          ? {}
          : {
              quota: Object.freeze({
                balance: meter.quota.balance(now),
                capacity: meter.quota.capacity,
              }),
            }),
        nextStartIn:
          at === Infinity ? undefined : (Math.max(0, at - now) as Duration),
      });
    },
  });
}

/** Refuses a quota that nothing could ever fill up again. */
function requireShareable(rule: ThroughputRule): void {
  if (rule.quota?.type === "manual") {
    throw new TypeError(
      'quota.type "manual" cannot be used with synchronization, because adjustQuota() does not reach the shared balance yet. Use "refill" or "reset".',
    );
  }
}

const settle = <E extends Readonly<{ type: string }>>(
  error: E | undefined,
): LimitfulPromise<void, E> =>
  settledResult(
    error === undefined ? succeed(undefined) : fail(libraryError(error)),
  );

const messageOf = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

function invalidAdjustment(
  type: unknown,
  credits: unknown,
): string | undefined {
  if (type !== "add" && type !== "subtract" && type !== "set") {
    return `type must be "add", "subtract" or "set". Received ${String(type)}.`;
  }
  return Number.isSafeInteger(credits) && (credits as number) >= 0
    ? undefined
    : `credits must be a whole number of at least 0. Received ${String(credits)}.`;
}
