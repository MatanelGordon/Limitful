import type { Quota, ThroughputRule } from "../../throughput-rule.js";
import { maxCostOf, ThroughputMeter } from "../throughput/meter.js";

/** Credits taken from a {@link SharedMeter}, as needed to give them back. */
export type Spend = Readonly<{ at: number; credits: number }>;

/**
 * Spends the credits of one shared time limit, or this process's share of it.
 *
 * A share of 1/n is enforced by charging `weight` n for every credit. That
 * divides limits, bursts and quotas alike, without rounding.
 */
export class SharedMeter {
  #meter: ThroughputMeter;
  #epoch: number;
  /** Later than the meter says, for what a weighted charge adds. */
  #heldUntil = -Infinity;

  constructor(rule: ThroughputRule, epoch: number, now: number) {
    this.#meter = new ThroughputMeter(rule, now);
    this.#epoch = epoch;
  }

  get limit(): number {
    return this.#meter.rule.limit;
  }

  /**
   * Switches to a changed rule, unless it is older than the one in force. A
   * claimer with an older but stricter rule is held back by its own controller.
   */
  follow(rule: ThroughputRule, epoch: number, now: number): void {
    if (epoch < this.#epoch) return;
    this.#epoch = epoch;
    if (!isSame(rule, this.#meter.rule)) {
      this.#meter = this.#meter.replaceRule(rule, now);
    }
  }

  eligibleAt(cost: number, weight: number, now: number): number {
    const charge = Math.min(cost * weight, this.#mostAtOnce);
    return Math.max(this.#heldUntil, this.#meter.eligibleAt(charge, now));
  }

  spend(cost: number, weight: number, now: number): Spend {
    const { rule } = this.#meter;
    const charge = cost * weight;
    const credits = Math.min(charge, this.#mostAtOnce);
    this.#meter.spend(credits, now);
    this.#heldUntil = Math.max(
      this.#heldUntil,
      now + (rule.minimumStartSpacing ?? 0) * weight,
      // What does not fit in the limit at once is paid for with time.
      credits < charge ? now + timeToEarn(charge, rule) : -Infinity,
    );
    return { at: now, credits };
  }

  /** Counts a start that is already decided. It never goes into debt. */
  record(cost: number, weight: number, now: number): Spend {
    const meter = this.#meter;
    const credits = Math.min(
      cost * weight,
      meter.available(now),
      meter.quota?.balance(now) ?? Infinity,
    );
    if (credits > 0) meter.spend(credits, now);
    return { at: now, credits };
  }

  refund({ at, credits }: Spend): void {
    if (credits > 0) this.#meter.refund(credits, at);
  }

  /** True if a new meter would allow no more than this one does. */
  isIdle(now: number): boolean {
    const { quota, rule } = this.#meter;
    return (
      this.#heldUntil <= now &&
      this.#meter.eligibleAt(this.#mostAtOnce, now) <= now &&
      (quota === undefined || quota.balance(now) >= startingBalance(rule.quota))
    );
  }

  get #mostAtOnce(): number {
    const { rule } = this.#meter;
    return Math.min(
      maxCostOf(rule),
      rule.quota?.type === "reset" ? rule.quota.credits : Infinity,
    );
  }
}

const startingBalance = (quota: Quota | undefined): number =>
  quota === undefined
    ? 0
    : quota.type === "reset"
      ? quota.credits
      : quota.initialCredits;

function timeToEarn(
  credits: number,
  { limit, per, quota }: ThroughputRule,
): number {
  return Math.max(
    (credits / limit) * per,
    quota === undefined || quota.type === "manual"
      ? 0
      : (credits / quota.credits) * quota.every,
  );
}

/** Compares plain data. */
function isSame(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  if (typeof a !== "object" || typeof b !== "object" || !a || !b) return false;
  const left = Object.entries(a);
  return (
    left.length === Object.keys(b).length &&
    left.every(([key, value]) =>
      isSame(value, (b as Record<string, unknown>)[key]),
    )
  );
}
