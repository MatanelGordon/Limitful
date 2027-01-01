import type { ThroughputRule } from "../../throughput-rule.js";
import { SpendLog } from "./spend-log.js";

/** Credits already counted against a limit, and how many a job could still spend. */
export type Usage = Readonly<{
  used: number;
  /** The part of `used` that no start has spent. A raised limit holds it back. */
  held: number;
  available: number;
}>;

type StrategyRule = Pick<ThroughputRule, "limit" | "per" | "strategy">;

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
  /** The earliest time a job of this cost fits, or -Infinity if it fits now. */
  eligibleAt(cost: number, now: number): number;
  spend(cost: number, now: number): void;
  /**
   * Takes back the credits of a start at `spentAt` that did not happen, unless
   * it was confirmed or is not known here.
   */
  refund(cost: number, spentAt: number): void;
  /** The start at `spentAt` happened. Left out by meters that do not need to know. */
  confirm?(cost: number, spentAt: number): void;
  usage(now: number): Usage;
  setLimit(limit: number, now: number): void;
  clone(): StrategyMeter;
}

const ALREADY = -Infinity;

/**
 * Starts a meter. With `previous`, earlier starts keep counting, and no credit
 * becomes available that was not available before. What a higher limit adds is
 * held back as if it had been spent at the moment of the change.
 */
export function createStrategyMeter(
  { limit, per, strategy }: StrategyRule,
  now: number,
  previous?: StrategyMeter,
): StrategyMeter {
  const before = previous?.usage(now);
  switch (strategy.type) {
    case "fixed-window": {
      const meter =
        previous instanceof FixedWindow
          ? previous.withRule(limit, per)
          : new FixedWindow(limit, per, now);
      return holdBack(meter, limit, before, now);
    }
    case "sliding-window": {
      const meter =
        previous instanceof SlidingWindow
          ? previous.withRule(limit, per)
          : new SlidingWindow(limit, per);
      return holdBack(meter, limit, before, now);
    }
    case "token-bucket": {
      const { capacity, initialTokens = capacity } = strategy;
      // Under an unchanged rule, earlier starts can still be refunded.
      if (
        previous instanceof TokenBucket &&
        previous.follows(limit, per, capacity)
      ) {
        return previous;
      }
      const tokens = Math.min(before?.available ?? initialTokens, capacity);
      return new TokenBucket(limit, per, capacity, now, tokens);
    }
  }
}

function holdBack(
  meter: FixedWindow | SlidingWindow,
  limit: number,
  before: Usage | undefined,
  now: number,
): StrategyMeter {
  if (before === undefined) return meter;
  // A meter of another kind knows only how much was used, so all of that is held.
  const known = meter.spentCredits(now);
  const spent = Math.max(known, before.used - before.held);
  const available = Math.max(0, Math.min(before.available, limit - spent));
  meter.hold(Math.max(0, limit - known - available), now);
  return meter;
}

const fits = (cost: number, used: number, limit: number): boolean =>
  used + cost <= limit || used === 0;

class FixedWindow implements StrategyMeter {
  readonly maxCost: number;
  #limit: number;
  readonly #per: number;
  #start: number;
  #spent = 0;
  #held = 0;

  constructor(limit: number, per: number, start: number) {
    this.maxCost = limit;
    this.#limit = limit;
    this.#per = per;
    this.#start = start;
  }

  eligibleAt(cost: number, now: number): number {
    return fits(cost, this.usage(now).used, this.#limit)
      ? ALREADY
      : this.#start + this.#per;
  }

  spend(cost: number, now: number): void {
    this.#roll(now);
    this.#spent += cost;
  }

  refund(cost: number, spentAt: number): void {
    if (spentAt >= this.#start) this.#spent = Math.max(0, this.#spent - cost);
  }

  usage(now: number): Usage {
    this.#roll(now);
    const used = this.#spent + this.#held;
    return {
      used,
      held: this.#held,
      available: Math.max(0, this.#limit - used),
    };
  }

  setLimit(limit: number): void {
    this.#limit = limit;
  }

  clone(): FixedWindow {
    const copy = this.withRule(this.maxCost, this.#per);
    copy.#limit = this.#limit;
    return copy;
  }

  /** The same window under another rule. */
  withRule(limit: number, per: number): FixedWindow {
    const next = new FixedWindow(limit, per, this.#start);
    next.#spent = this.#spent;
    next.#held = this.#held;
    return next;
  }

  /** Credits of real starts in the current window. */
  spentCredits(now: number): number {
    this.#roll(now);
    return this.#spent;
  }

  /** Makes `credits` unavailable until the window ends. */
  hold(credits: number): void {
    this.#held = credits;
  }

  /** Moves to the window that holds `now`. Skipped windows leave nothing behind. */
  #roll(now: number): void {
    // Rounding can leave one more boundary behind `now` after a large step.
    while (now >= this.#start + this.#per) {
      const windows = Math.floor((now - this.#start) / this.#per);
      this.#start += Math.max(1, windows) * this.#per;
      this.#spent = 0;
      this.#held = 0;
    }
  }
}

type Entry = Readonly<{ at: number; cost: number; held: boolean }>;

const isSpend = (entry: Entry | undefined, at: number): boolean =>
  entry !== undefined && entry.at === at && !entry.held;

/** Keeps one entry per distinct start time, so memory is bounded by `limit`. */
class SlidingWindow implements StrategyMeter {
  readonly maxCost: number;
  #limit: number;
  readonly #per: number;
  /** In order of time. */
  #entries: Entry[] = [];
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
      !fits(cost, used, this.#limit) && index < this.#entries.length;
      index++
    ) {
      const entry = this.#entries[index] as Entry;
      used -= entry.cost;
      at = entry.at + this.#per;
    }
    return at;
  }

  spend(cost: number, now: number): void {
    this.#expire(now);
    this.#append({ at: now, cost, held: false });
  }

  refund(cost: number, spentAt: number): void {
    let index = this.#entries.length - 1;
    while (index >= this.#first && !isSpend(this.#entries[index], spentAt)) {
      index--;
    }
    const entry = this.#entries[index];
    // An expired entry no longer counts, so there is nothing to give back.
    if (entry === undefined || index < this.#first) return;
    this.#used -= cost;
    if (entry.cost > cost) {
      this.#entries[index] = { ...entry, cost: entry.cost - cost };
    } else {
      this.#entries.splice(index, 1);
    }
  }

  usage(now: number): Usage {
    this.#expire(now);
    return {
      used: this.#used,
      held: this.#used - this.#countSpent(),
      available: Math.max(0, this.#limit - this.#used),
    };
  }

  setLimit(limit: number): void {
    this.#limit = limit;
  }

  clone(): SlidingWindow {
    const copy = this.withRule(this.maxCost, this.#per);
    copy.#limit = this.#limit;
    return copy;
  }

  /** The same starts under another rule. */
  withRule(limit: number, per: number): SlidingWindow {
    const next = new SlidingWindow(limit, per);
    next.#entries = this.#entries.slice(this.#first);
    next.#used = this.#used;
    return next;
  }

  /** Credits of real starts that still count. */
  spentCredits(now: number): number {
    this.#expire(now);
    return this.#countSpent();
  }

  #countSpent(): number {
    let spent = 0;
    for (let index = this.#first; index < this.#entries.length; index++) {
      const entry = this.#entries[index] as Entry;
      if (!entry.held) spent += entry.cost;
    }
    return spent;
  }

  /**
   * Makes `credits` unavailable for one period. Credits held by an earlier
   * change keep their time, so repeated changes cannot hold them forever.
   */
  hold(credits: number, now: number): void {
    const entries = this.#entries.slice(this.#first);
    this.#entries = [];
    this.#first = 0;
    this.#used = 0;
    let missing = credits;
    for (const entry of entries) {
      const cost = entry.held ? Math.min(entry.cost, missing) : entry.cost;
      if (entry.held) missing -= cost;
      if (cost > 0) this.#append({ ...entry, cost });
    }
    if (missing > 0) this.#append({ at: now, cost: missing, held: true });
  }

  #append(entry: Entry): void {
    this.#used += entry.cost;
    const last = this.#entries.at(-1);
    if (
      last !== undefined &&
      last.at === entry.at &&
      last.held === entry.held
    ) {
      this.#entries[this.#entries.length - 1] = {
        ...last,
        cost: last.cost + entry.cost,
      };
    } else {
      this.#entries.push(entry);
    }
  }

  #expire(now: number): void {
    for (;;) {
      const oldest = this.#entries[this.#first];
      if (oldest === undefined || oldest.at + this.#per > now) break;
      this.#used -= oldest.cost;
      this.#first++;
    }
    if (this.#first > 64 && this.#first * 2 > this.#entries.length) {
      this.#entries = this.#entries.slice(this.#first);
      this.#first = 0;
    }
  }
}

/** A microsecond, in milliseconds. It absorbs rounding, which is far smaller. */
const TOLERANCE = 1e-3;

/**
 * Stores when the bucket will be full instead of a token count. That one number
 * changes only when tokens are spent, so waiting adds no rounding error.
 */
class TokenBucket implements StrategyMeter {
  readonly maxCost: number;
  readonly #per: number;
  #msPerToken: number;
  /** Times are relative to this, because small numbers are more precise. */
  readonly #origin: number;
  #fullAt: number;
  readonly #log = new SpendLog<number>(
    (fullAt, cost, at) => Math.max(fullAt, at) + cost * this.#msPerToken,
  );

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
    this.#origin = now;
    this.#fullAt = (capacity - tokens) * this.#msPerToken;
  }

  eligibleAt(cost: number, now: number): number {
    const at = this.#fullAt - (this.maxCost - cost) * this.#msPerToken;
    return at <= now - this.#origin + TOLERANCE ? ALREADY : this.#origin + at;
  }

  spend(cost: number, now: number): void {
    const at = now - this.#origin;
    // Once the bucket is full, nothing that came before makes a difference.
    if (this.#fullAt <= at) this.#log.clear();
    this.#log.add(this.#fullAt, cost, at);
    this.#fullAt = Math.max(this.#fullAt, at) + cost * this.#msPerToken;
  }

  confirm(cost: number, spentAt: number): void {
    this.#log.confirm(cost, spentAt - this.#origin);
  }

  refund(cost: number, spentAt: number): void {
    this.#fullAt =
      this.#log.refund(cost, spentAt - this.#origin) ?? this.#fullAt;
  }

  follows(limit: number, per: number, capacity: number): boolean {
    return (
      this.maxCost === capacity &&
      this.#per === per &&
      this.#msPerToken === per / limit
    );
  }

  usage(now: number): Usage {
    const missing = Math.max(0, this.#fullAt - (now - this.#origin));
    const used = missing <= TOLERANCE ? 0 : missing / this.#msPerToken;
    return { used, held: 0, available: Math.max(0, this.maxCost - used) };
  }

  setLimit(limit: number, now: number): void {
    const { used } = this.usage(now);
    this.#msPerToken = this.#per / limit;
    this.#fullAt = now - this.#origin + used * this.#msPerToken;
    // The log cannot repeat spends at the old speed.
    this.#log.clear();
  }

  clone(): StrategyMeter {
    const copy = new TokenBucket(1, this.#per, this.maxCost, this.#origin, 0);
    copy.#msPerToken = this.#msPerToken;
    copy.#fullAt = this.#fullAt;
    return copy;
  }
}
