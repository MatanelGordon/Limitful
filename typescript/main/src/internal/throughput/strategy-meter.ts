import type { ThroughputRule } from "../../throughput-rule.js";

/** Credits already counted against a limit, and how many a job could still spend. */
export type Usage = Readonly<{ used: number; available: number }>;

/**
 * Counts credits for one strategy. Time is passed in and never read, so the
 * same calls always give the same answers.
 *
 * `limit` may be lowered and raised again below the rule's own limit. A job
 * that costs more than a lowered limit starts once nothing else counts.
 */
export interface StrategyMeter {
  /** The most one job may cost. */
  readonly maxCost: number;
  /** The earliest time a job of this cost fits, or a time that has passed. */
  eligibleAt(cost: number, now: number): number;
  spend(cost: number, now: number): void;
  /** Takes back credits of a start that did not happen. */
  refund(cost: number): void;
  usage(now: number): Usage;
  setLimit(limit: number, now: number): void;
  clone(): StrategyMeter;
}

const ALREADY = -Infinity;

/** Starts a meter. With `carried`, it continues from the usage of an earlier rule. */
export function createStrategyMeter(
  rule: Pick<ThroughputRule, "limit" | "per" | "strategy">,
  now: number,
  carried?: Usage,
): StrategyMeter {
  const { limit, per, strategy } = rule;
  switch (strategy.type) {
    case "fixed-window":
      return new FixedWindow(limit, per, now, carriedSpend(limit, carried));
    case "sliding-window": {
      const meter = new SlidingWindow(limit, per);
      const spent = carriedSpend(limit, carried);
      if (spent > 0) meter.spend(spent, now);
      return meter;
    }
    case "token-bucket": {
      const { capacity, initialTokens = capacity } = strategy;
      const tokens =
        carried === undefined
          ? initialTokens
          : Math.min(carried.available, capacity);
      return new TokenBucket(limit, per, capacity, now, tokens);
    }
  }
}

/**
 * What a new window counts as spent at its start. A raised limit gives nothing
 * back for starts already made, and a lowered one counts them in full.
 */
function carriedSpend(limit: number, carried: Usage | undefined): number {
  if (carried === undefined) return 0;
  const available = Math.min(carried.available, limit - carried.used);
  return limit - Math.max(0, available);
}

const fits = (cost: number, used: number, limit: number): boolean =>
  used + cost <= limit || used === 0;

class FixedWindow implements StrategyMeter {
  readonly maxCost: number;
  #limit: number;
  readonly #per: number;
  #start: number;
  #used: number;

  constructor(limit: number, per: number, start: number, used: number) {
    this.maxCost = limit;
    this.#limit = limit;
    this.#per = per;
    this.#start = start;
    this.#used = used;
  }

  eligibleAt(cost: number, now: number): number {
    this.#roll(now);
    return fits(cost, this.#used, this.#limit)
      ? ALREADY
      : this.#start + this.#per;
  }

  spend(cost: number, now: number): void {
    this.#roll(now);
    this.#used += cost;
  }

  refund(cost: number): void {
    this.#used = Math.max(0, this.#used - cost);
  }

  usage(now: number): Usage {
    this.#roll(now);
    return {
      used: this.#used,
      available: Math.max(0, this.#limit - this.#used),
    };
  }

  setLimit(limit: number): void {
    this.#limit = limit;
  }

  clone(): StrategyMeter {
    const copy = new FixedWindow(
      this.maxCost,
      this.#per,
      this.#start,
      this.#used,
    );
    copy.#limit = this.#limit;
    return copy;
  }

  /** Moves to the window that holds `now`. Skipped windows leave nothing behind. */
  #roll(now: number): void {
    // Rounding can leave one more boundary behind `now` after a large step.
    while (now >= this.#start + this.#per) {
      const windows = Math.floor((now - this.#start) / this.#per);
      this.#start += Math.max(1, windows) * this.#per;
      this.#used = 0;
    }
  }
}

type Spend = Readonly<{ at: number; cost: number }>;

/** Keeps one entry per distinct start time, so memory is bounded by `limit`. */
class SlidingWindow implements StrategyMeter {
  readonly maxCost: number;
  #limit: number;
  readonly #per: number;
  #spends: Spend[] = [];
  /** Entries before this index have expired. They are dropped in bulk. */
  #first = 0;
  #used = 0;

  constructor(limit: number, per: number) {
    this.maxCost = limit;
    this.#limit = limit;
    this.#per = per;
  }

  eligibleAt(cost: number, now: number): number {
    this.#expire(now);
    let used = this.#used;
    let at = ALREADY;
    for (
      let index = this.#first;
      !fits(cost, used, this.#limit) && index < this.#spends.length;
      index++
    ) {
      const spend = this.#spends[index] as Spend;
      used -= spend.cost;
      at = spend.at + this.#per;
    }
    return at;
  }

  spend(cost: number, now: number): void {
    this.#expire(now);
    this.#used += cost;
    const last = this.#spends.at(-1);
    if (last !== undefined && last.at === now) {
      this.#spends[this.#spends.length - 1] = {
        at: now,
        cost: last.cost + cost,
      };
    } else {
      this.#spends.push({ at: now, cost });
    }
  }

  refund(cost: number): void {
    let left = Math.min(cost, this.#used);
    this.#used -= left;
    while (left > 0) {
      const last = this.#spends.pop() as Spend;
      const taken = Math.min(left, last.cost);
      left -= taken;
      if (last.cost > taken) {
        this.#spends.push({ at: last.at, cost: last.cost - taken });
      }
    }
  }

  usage(now: number): Usage {
    this.#expire(now);
    return {
      used: this.#used,
      available: Math.max(0, this.#limit - this.#used),
    };
  }

  setLimit(limit: number): void {
    this.#limit = limit;
  }

  clone(): StrategyMeter {
    const copy = new SlidingWindow(this.maxCost, this.#per);
    copy.#limit = this.#limit;
    copy.#spends = this.#spends.slice(this.#first);
    copy.#used = this.#used;
    return copy;
  }

  #expire(now: number): void {
    for (;;) {
      const oldest = this.#spends[this.#first];
      if (oldest === undefined || oldest.at + this.#per > now) break;
      this.#used -= oldest.cost;
      this.#first++;
    }
    if (this.#first > 64 && this.#first * 2 > this.#spends.length) {
      this.#spends = this.#spends.slice(this.#first);
      this.#first = 0;
    }
  }
}

/**
 * Stores when the bucket will be full instead of a token count. That one number
 * changes only when tokens are spent, so waiting adds no rounding error.
 */
class TokenBucket implements StrategyMeter {
  readonly maxCost: number;
  readonly #per: number;
  #msPerToken: number;
  #fullAt: number;

  constructor(
    limit: number,
    per: number,
    capacity: number,
    now: number,
    tokens: number,
  ) {
    this.maxCost = capacity;
    this.#per = per;
    this.#msPerToken = per / limit;
    this.#fullAt = now + (capacity - tokens) * this.#msPerToken;
  }

  eligibleAt(cost: number, now: number): number {
    const at = this.#fullAt - (this.maxCost - cost) * this.#msPerToken;
    return at <= now ? ALREADY : at;
  }

  spend(cost: number, now: number): void {
    this.#fullAt = Math.max(this.#fullAt, now) + cost * this.#msPerToken;
  }

  refund(cost: number): void {
    this.#fullAt -= cost * this.#msPerToken;
  }

  usage(now: number): Usage {
    const used = Math.max(0, this.#fullAt - now) / this.#msPerToken;
    return { used, available: Math.max(0, this.maxCost - used) };
  }

  setLimit(limit: number, now: number): void {
    const { used } = this.usage(now);
    this.#msPerToken = this.#per / limit;
    this.#fullAt = now + used * this.#msPerToken;
  }

  clone(): StrategyMeter {
    const copy = new TokenBucket(1, this.#per, this.maxCost, 0, 0);
    copy.#msPerToken = this.#msPerToken;
    copy.#fullAt = this.#fullAt;
    return copy;
  }
}
