import type { ThroughputRule } from "../../throughput-rule.js";
import { QuotaLedger } from "./quota-ledger.js";
import { createStrategyMeter, type StrategyMeter } from "./strategy-meter.js";

/** The share of a limit from which it can be what holds work back. */
const MOST = 0.8;

/** What a meter hands over when its rule is replaced. */
type Carried = Readonly<{
  strategy: StrategyMeter;
  quota: QuotaLedger | undefined;
  lastStart: number;
  pacedFrom: number;
  lastCost: number;
}>;

/** Timers fire at whole milliseconds, so a start can be late by nearly one. */
const TIMER_STEP = 1;

/**
 * Everything that decides when a job may start under a {@link ThroughputRule}:
 * the strategy, smooth pacing, minimum spacing and the quota. The strictest wins.
 */
export class ThroughputMeter {
  readonly rule: ThroughputRule;
  #limit: number;
  #strategy: StrategyMeter;
  #quota: QuotaLedger | undefined;
  #lastStart = -Infinity;
  /** The time the last start counts as for the pace. */
  #pacedFrom = -Infinity;
  #lastCost = 0;

  constructor(
    rule: ThroughputRule,
    now: number,
    limit = rule.limit,
    carried?: Carried,
  ) {
    this.rule = rule;
    this.#limit = limit;
    this.#strategy = createStrategyMeter(
      { ...rule, limit },
      now,
      carried?.strategy,
    );
    this.#quota =
      rule.quota === undefined
        ? undefined
        : (carried?.quota?.continueAs(rule.quota, now) ??
          new QuotaLedger(rule.quota, now, undefined, carried?.lastStart));
    if (carried !== undefined) {
      this.#lastStart = carried.lastStart;
      this.#pacedFrom = carried.pacedFrom;
      this.#lastCost = carried.lastCost;
    }
  }

  /** The most one job may cost. A higher cost could never start. */
  get maxCost(): number {
    return maxCostOf(this.rule);
  }

  /** The limit in force, which adaptation may hold below the rule's own. */
  get limit(): number {
    return this.#limit;
  }

  get quota(): QuotaLedger | undefined {
    return this.#quota;
  }

  /** Takes over what is left of the same quota elsewhere, if that is less. */
  restoreQuota(left: QuotaLedger, now: number): void {
    if (this.#quota === undefined) return;
    if (left.balance(now) < this.#quota.balance(now)) this.#quota = left;
  }

  /** As {@link QuotaLedger.takeIn}, for a quota that this meter has. */
  takeInQuota(gone: QuotaLedger, now: number, isNew: boolean): void {
    this.#quota = this.#quota?.takeIn(gone, now, isNew);
  }

  /**
   * Never NaN: a time that cannot be worked out is not one to start at.
   * `quotaCost` differs from `cost` if the limit cannot hold all of a job.
   */
  eligibleAt(cost: number, now: number, quotaCost = cost): number {
    const at = Math.max(
      this.#strategy.eligibleAt(cost, now),
      this.#quota?.eligibleAt(quotaCost, now) ?? -Infinity,
      this.#pacedUntil,
      this.#lastStart + (this.rule.minimumStartSpacing ?? 0),
    );
    return Number.isNaN(at) ? Infinity : at;
  }

  spend(cost: number, now: number, quotaCost = cost): void {
    if (quotaCost > 0) this.#quota?.spend(quotaCost, now);
    if (cost <= 0) return;
    this.#strategy.spend(cost, now);
    this.#lastStart = now;
    this.#pacedFrom = this.#paceFrom(cost, now);
    this.#lastCost = cost;
  }

  /** Worked out from the limit as it is now, so a change of it counts at once. */
  get #pacedUntil(): number {
    return this.rule.smooth
      ? this.#pacedFrom + this.#paceOf(this.#lastCost)
      : -Infinity;
  }

  /**
   * The time a start at `now` counts as. A start that is late by less than a
   * timer step counts as on time, so the steps do not add up. One that is later
   * is not caught up. But if several starts fit in a step, those of one step
   * may follow at once, or there could never be more than one per timer.
   */
  #paceFrom(cost: number, now: number): number {
    if (!this.rule.smooth) return now;
    const late = now - this.#pacedUntil;
    if (late >= 0 && late < TIMER_STEP) return this.#pacedUntil;
    return late > 0 && this.#paceOf(cost) < TIMER_STEP ? now - TIMER_STEP : now;
  }

  #paceOf(cost: number): number {
    return (cost * this.rule.per) / this.#limit;
  }

  /**
   * Whether a job of this cost waits for the limit, and not for the quota or
   * minimum spacing. `rate` is what came back lately, in credits per period:
   * pacing and small buckets also spread out short bursts, far below the limit.
   */
  isLimiting(cost: number, rate: number, now: number): boolean {
    const at = Math.max(this.#strategy.eligibleAt(cost, now), this.#pacedUntil);
    if (at <= now || at < this.eligibleAt(cost, now)) return false;
    const counted = this.#strategy.usage(now).used + cost;
    return Math.max(counted, rate) >= this.#limit * MOST;
  }

  /**
   * Credits that come back bit by bit at the speed of the limit: what a bucket
   * lacks, or else what is left of the pace after the last start.
   */
  owed(now: number): number {
    if (this.rule.strategy.type === "token-bucket") {
      return this.#strategy.usage(now).used;
    }
    const left = Math.max(0, this.#pacedUntil - now);
    return (left * this.#limit) / this.rule.per;
  }

  /** The start at `spentAt` happened, so its credits are never taken back. */
  confirm(cost: number, spentAt: number): void {
    this.#strategy.confirm?.(cost, spentAt);
    this.#quota?.confirm(cost, spentAt);
  }

  /** Takes back the credits of a start that did not happen. Pacing is not undone. */
  refund(cost: number, spentAt: number, quotaCost = cost): void {
    if (cost > 0) this.#strategy.refund(cost, spentAt);
    if (quotaCost > 0) this.#quota?.refund(quotaCost, spentAt);
  }

  /** Whole credits a job could spend now under the strategy. */
  available(now: number): number {
    return Math.floor(this.#strategy.usage(now).available + 1e-9);
  }

  /** When a new meter for the same rule would allow nothing that this one does not. */
  freshAt(now: number): number {
    const { quota, strategy } = this.rule;
    const initialCredits =
      quota?.type === "reset" ? quota.credits : (quota?.initialCredits ?? 0);
    const initialTokens =
      (strategy.type === "token-bucket" ? strategy.initialTokens : undefined) ??
      this.#strategy.maxCost;
    // A new meter may let the starts of one timer step follow at once.
    const headStart = this.#paceOf(1) < TIMER_STEP ? TIMER_STEP : 0;
    return Math.max(
      this.#strategy.eligibleAt(initialTokens, now),
      this.#quota?.eligibleAt(initialCredits, now) ?? -Infinity,
      this.#pacedUntil + headStart,
      this.#lastStart + (this.rule.minimumStartSpacing ?? 0),
    );
  }

  /** What a raise adds above `freeUpTo` is held back, so that it causes no burst. */
  setLimit(limit: number, now: number, freeUpTo?: number): void {
    this.#limit = limit;
    this.#strategy.setLimit(limit, now, freeUpTo);
  }

  /**
   * A meter for a new rule. Starts already made keep counting, and a higher
   * limit creates no credit for time that has passed. `limit` is what to enforce
   * now, if adaptation holds it below the limit of the rule.
   */
  replaceRule(
    rule: ThroughputRule,
    now: number,
    limit = rule.limit,
  ): ThroughputMeter {
    return new ThroughputMeter(rule, now, limit, {
      strategy: this.#strategy,
      quota: this.#quota,
      lastStart: this.#lastStart,
      pacedFrom: this.#pacedFrom,
      lastCost: this.#lastCost,
    });
  }

  /** A meter for another rule as `replaceRule` makes it, while this one stays in use. */
  branch(rule: ThroughputRule, now: number): ThroughputMeter {
    const branch = this.replaceRule(rule, now);
    // A replacement takes over what does not change instead of copying it.
    if (branch.#strategy === this.#strategy) {
      branch.#strategy = this.#strategy.clone();
    }
    if (branch.#quota === this.#quota) branch.#quota = this.#quota?.clone();
    return branch;
  }

  /** An independent copy, to try starts on. */
  clone(now: number): ThroughputMeter {
    const copy = new ThroughputMeter(this.rule, now);
    copy.#limit = this.#limit;
    copy.#strategy = this.#strategy.clone();
    copy.#quota = this.#quota?.clone();
    copy.#lastStart = this.#lastStart;
    copy.#lastCost = this.#lastCost;
    copy.#pacedFrom = this.#pacedFrom;
    return copy;
  }
}

/** The most one job may cost under a rule. */
export const maxCostOf = ({ limit, quota, strategy }: ThroughputRule): number =>
  Math.min(
    strategy.type === "token-bucket" ? strategy.capacity : limit,
    quota?.capacity ?? Infinity,
  );
