import type { Quota, ThroughputRule } from "../../src/index.js";

type Start = Readonly<{ at: number; cost: number }>;

/** Absorbs rounding. A whole credit or millisecond is far more. */
const ROUNDING = 0.01;

const sum = (starts: readonly Start[]): number =>
  starts.reduce((total, { cost }) => total + cost, 0);

/**
 * Counts every start of one throughput limit by hand, from the rule alone. It
 * knows nothing about how the library counts.
 */
export class RateLedger {
  rule: ThroughputRule;
  readonly #starts: Start[] = [];
  /** A boundary of the fixed windows. */
  #anchor: number;
  /** A bucket answers for the starts from this one on. */
  #bucketFrom = 0;
  #quota: { balance: number; appliedAt: number } | undefined;

  constructor(rule: ThroughputRule, now: number) {
    this.rule = rule;
    this.#anchor = now;
    this.#quota = freshQuota(rule.quota, now);
  }

  get starts(): number {
    return this.#starts.length;
  }

  /** A new group for the same key: its windows and quota start over. */
  recreated(now: number): void {
    this.#anchor = now;
    this.#quota = freshQuota(this.rule.quota, now);
  }

  /** `next` has the same quota. */
  update(next: ThroughputRule, now: number): void {
    const before = this.rule;
    if (next.strategy.type === "fixed-window") {
      this.#anchor =
        before.strategy.type === "fixed-window"
          ? this.#windowStart(now, before.per)
          : now;
    }
    if (next.strategy.type === "token-bucket" && !sameBucket(before, next)) {
      this.#bucketFrom = this.#starts.length;
    }
    this.rule = next;
  }

  /** Records a start and returns what it breaks. */
  start(at: number, cost: number): string[] {
    const problems: string[] = [];
    const { limit, per, strategy, smooth, minimumStartSpacing } = this.rule;
    const last = this.#starts.at(-1);
    if (last !== undefined) {
      const gap = at - last.at;
      // Only a start that is late by less than 1 ms is caught up.
      if (smooth && gap < (last.cost * per) / limit - 1 - ROUNDING) {
        problems.push(`pace: ${gap} ms after a cost of ${last.cost}`);
      }
      if (gap < (minimumStartSpacing ?? 0)) {
        problems.push(`spacing: only ${gap} ms`);
      }
    }
    this.#starts.push({ at, cost });
    if (strategy.type === "sliding-window") {
      const recent = this.#starts.filter((start) => start.at > at - per);
      if (sum(recent) > limit) {
        problems.push(`sliding: ${sum(recent)} of ${limit} in ${per} ms`);
      }
    } else if (strategy.type === "fixed-window") {
      const from = this.#windowStart(at, per);
      const inWindow = this.#starts.filter((start) => start.at >= from);
      if (sum(inWindow) > limit) {
        problems.push(`fixed: ${sum(inWindow)} of ${limit} from ${from}`);
      }
    } else {
      let spent = 0;
      for (let i = this.#starts.length - 1; i >= this.#bucketFrom; i--) {
        const first = this.#starts[i];
        if (first === undefined) break;
        spent += first.cost;
        const allowed = strategy.capacity + ((at - first.at) * limit) / per;
        if (spent > allowed + ROUNDING) {
          problems.push(`bucket: ${spent} spent since ${first.at}`);
          break;
        }
      }
    }
    return [...problems, ...this.#spendQuota(at, cost)];
  }

  #windowStart(at: number, per: number): number {
    return this.#anchor + Math.floor((at - this.#anchor) / per) * per;
  }

  #spendQuota(at: number, cost: number): string[] {
    const { quota } = this.rule;
    const state = this.#quota;
    if (quota === undefined || quota.type === "manual" || !state) return [];
    while (at >= state.appliedAt + quota.every) {
      state.appliedAt += quota.every;
      state.balance =
        quota.type === "reset"
          ? quota.credits
          : Math.min(quota.capacity, state.balance + quota.credits);
    }
    state.balance -= cost;
    return state.balance < 0 ? [`quota: balance ${state.balance}`] : [];
  }
}

const freshQuota = (quota: Quota | undefined, now: number) =>
  quota === undefined || quota.type === "manual"
    ? undefined
    : {
        balance: quota.type === "reset" ? quota.credits : quota.initialCredits,
        appliedAt: now,
      };

const sameBucket = (a: ThroughputRule, b: ThroughputRule): boolean =>
  a.strategy.type === "token-bucket" &&
  b.strategy.type === "token-bucket" &&
  a.strategy.capacity === b.strategy.capacity &&
  a.per === b.per &&
  a.limit === b.limit;
