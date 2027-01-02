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
 * `limit` may be lowered and raised again below the rule's own limit. As with
 * a new rule, a raise holds back what it adds, but only above `freeUpTo`.
 * A job that costs more than a lowered limit starts once nothing else counts.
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
  /** What a raise adds up to `freeUpTo` can be spent at once. */
  setLimit(limit: number, now: number, freeUpTo?: number): void;
  /** A copy to try starts on, which is cheap. It is valid until this meter changes. */
  clone(): StrategyMeter;
  /**
   * Every start ever made, in order of time, also those that no longer count.
   * Older ones may be merged.
   */
  history(): readonly Entry[];
}

/** Credits that were spent at one time, or held back since then. */
type Entry = Readonly<{ at: number; cost: number; held: boolean }>;

const ALREADY = -Infinity;
const NO_STARTS: Entry = { at: -Infinity, cost: 0, held: false };

/**
 * Many starts as one, at the time of the last. A limit that counts them this
 * way counts them for too long, but never misses one.
 */
const merge = (entries: readonly Entry[]): Entry =>
  entries.reduce(
    (sum, { at, cost }) => ({ at, cost: sum.cost + cost, held: false }),
    NO_STARTS,
  );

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
          ? previous.withRule(limit, per, now)
          : FixedWindow.after(previous?.history() ?? [], limit, per, now, now);
      return holdBack(meter, limit, before, now);
    }
    case "sliding-window": {
      const meter =
        previous instanceof SlidingWindow
          ? previous.withRule(limit, per)
          : new SlidingWindow(limit, per, previous?.history());
      return holdBack(meter, limit, before, now);
    }
    case "token-bucket": {
      const { capacity, initialTokens = capacity } = strategy;
      // Under an unchanged rule, earlier starts can still be refunded. A changed
      // bucket does not know them: it refills, so it only lacks credits for a while.
      if (
        previous instanceof TokenBucket &&
        previous.follows(limit, per, capacity)
      ) {
        return previous;
      }
      const history = previous?.history() ?? [];
      const tokens = Math.min(
        before?.available ?? initialTokens,
        // A bucket hands over its tokens, so its starts are paid for already.
        previous instanceof TokenBucket
          ? capacity
          : tokensLeft(history, limit / per, capacity, now),
      );
      const past = merge(history);
      return new TokenBucket(limit, per, capacity, now, tokens, past);
    }
  }
}

/** What a bucket that was full before the first of these starts would hold now. */
function tokensLeft(
  history: readonly Entry[],
  perMs: number,
  capacity: number,
  now: number,
): number {
  let tokens = capacity;
  let last = -Infinity;
  for (const { at, cost } of [...history, { at: now, cost: 0 }]) {
    tokens = Math.min(capacity, tokens + (at - last) * perMs) - cost;
    last = at;
  }
  return Math.max(0, tokens);
}

function holdBack(
  meter: FixedWindow | SlidingWindow,
  limit: number,
  before: Usage | undefined,
  now: number,
): StrategyMeter {
  if (before === undefined) return meter;
  // A bucket may have used more than the starts of this period add up to.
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
  #lastSpendAt = -Infinity;
  /** The starts of earlier windows. */
  #past = NO_STARTS;

  constructor(limit: number, per: number, start: number) {
    this.maxCost = limit;
    this.#limit = limit;
    this.#per = per;
    this.#start = start;
  }

  /** A window from `start` on, which counts every start of the last period. */
  static after(
    history: readonly Entry[],
    limit: number,
    per: number,
    start: number,
    now: number,
  ): FixedWindow {
    const window = new FixedWindow(limit, per, start);
    const counts = ({ at }: Entry): boolean => at + per > now;
    const recent = merge(history.filter(counts));
    window.#spent = recent.cost;
    window.#lastSpendAt = recent.at;
    window.#past = merge(history.filter((entry) => !counts(entry)));
    return window;
  }

  eligibleAt(cost: number, now: number): number {
    return fits(cost, this.usage(now).used, this.#limit)
      ? ALREADY
      : this.#start + this.#per;
  }

  spend(cost: number, now: number): void {
    this.#roll(now);
    this.#spent += cost;
    this.#lastSpendAt = now;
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

  setLimit(limit: number, now: number, freeUpTo = 0): void {
    this.#limit = Math.max(this.#limit, Math.min(limit, freeUpTo));
    const before = this.usage(now);
    this.#limit = limit;
    holdBack(this, limit, before, now);
  }

  clone(): FixedWindow {
    const copy = this.#copy(this.maxCost, this.#per);
    copy.#limit = this.#limit;
    return copy;
  }

  history(): readonly Entry[] {
    const current = { at: this.#lastSpendAt, cost: this.#spent, held: false };
    return [this.#past, current].filter(({ cost }) => cost > 0);
  }

  /** The same window under another rule. A longer one also counts starts of earlier windows. */
  withRule(limit: number, per: number, now: number): FixedWindow {
    if (per <= this.#per) return this.#copy(limit, per);
    this.#roll(now);
    const next = FixedWindow.after(
      this.history(),
      limit,
      per,
      this.#start,
      now,
    );
    next.#held = this.#held;
    return next;
  }

  #copy(limit: number, per: number): FixedWindow {
    const copy = new FixedWindow(limit, per, this.#start);
    copy.#spent = this.#spent;
    copy.#held = this.#held;
    copy.#lastSpendAt = this.#lastSpendAt;
    copy.#past = this.#past;
    return copy;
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
    if (now < this.#start + this.#per) return;
    // Rounding can leave one more boundary behind `now` after a large step.
    while (now >= this.#start + this.#per) {
      const windows = Math.floor((now - this.#start) / this.#per);
      this.#start += Math.max(1, windows) * this.#per;
    }
    this.#held = 0;
    // After a change to a shorter period, the last starts can be in this window.
    if (this.#lastSpendAt >= this.#start) return;
    this.#past = merge(this.history());
    this.#spent = 0;
  }
}

/** Expired entries that stay exact, for an update with a longer period. */
const KEPT_EXPIRED = 64;

const isSpend = (entry: Entry, at: number): boolean =>
  entry.at === at && !entry.held;

/** Keeps one entry per distinct start time, so memory is bounded by `limit`. */
class SlidingWindow implements StrategyMeter {
  readonly maxCost: number;
  #limit: number;
  readonly #per: number;
  /** Entries that a copy shares with its original, and never changes. */
  #shared: readonly Entry[] = [];
  /** The entries after those. All of them are in order of time. */
  #entries: Entry[] = [];
  /** Entries before this index have expired. Most are dropped in bulk. */
  #first = 0;
  #used = 0;
  /** The part of `#used` that is not held. */
  #spent = 0;

  constructor(limit: number, per: number, history: readonly Entry[] = []) {
    this.maxCost = limit;
    this.#limit = limit;
    this.#per = per;
    for (const entry of history) this.#append(entry);
  }

  eligibleAt(cost: number, now: number): number {
    this.#expire(now);
    let used = this.#used;
    let at = ALREADY;
    for (let index = this.#first; !fits(cost, used, this.#limit); index++) {
      const entry = this.#entryAt(index);
      if (entry === undefined) break;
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
    let left = cost;
    // An expired entry no longer counts, so there is nothing to give back.
    for (let i = this.#entries.length - 1; left > 0 && i >= this.#first; i--) {
      const entry = this.#entries[i];
      if (entry === undefined || entry.at < spentAt) break;
      if (!isSpend(entry, spentAt)) continue;
      // Credits held since the same time can split the starts of that time.
      const part = Math.min(left, entry.cost);
      left -= part;
      this.#used -= part;
      this.#spent -= part;
      if (entry.cost > part) {
        this.#entries[i] = { ...entry, cost: entry.cost - part };
      } else {
        this.#entries.splice(i, 1);
      }
    }
  }

  usage(now: number): Usage {
    this.#expire(now);
    return {
      used: this.#used,
      held: this.#used - this.#spent,
      available: Math.max(0, this.#limit - this.#used),
    };
  }

  setLimit(limit: number, now: number, freeUpTo = 0): void {
    this.#limit = Math.max(this.#limit, Math.min(limit, freeUpTo));
    const before = this.usage(now);
    this.#limit = limit;
    holdBack(this, limit, before, now);
  }

  clone(): SlidingWindow {
    const copy = new SlidingWindow(this.maxCost, this.#per);
    copy.#limit = this.#limit;
    copy.#shared =
      this.#shared.length === 0
        ? this.#entries
        : [...this.#shared, ...this.#entries];
    copy.#first = this.#first;
    copy.#used = this.#used;
    copy.#spent = this.#spent;
    return copy;
  }

  history(): readonly Entry[] {
    // Merging only held entries leaves one without credits or a time.
    return this.#entries.filter(({ held, cost }) => !held && cost > 0);
  }

  /** The same entries under another rule. A longer period counts expired ones again. */
  withRule(limit: number, per: number): SlidingWindow {
    return new SlidingWindow(limit, per, this.#entries);
  }

  /** Credits of real starts that still count. */
  spentCredits(now: number): number {
    this.#expire(now);
    return this.#spent;
  }

  /**
   * Makes `credits` unavailable for one period. Credits held by an earlier
   * change keep their time, so repeated changes cannot hold them forever.
   */
  hold(credits: number, now: number): void {
    const more = credits - (this.#used - this.#spent);
    if (more >= 0) {
      if (more > 0) this.#append({ at: now, cost: more, held: true });
      return;
    }
    this.#entries = [...this.#shared, ...this.#entries];
    this.#shared = [];
    const entries = this.#entries.splice(this.#first);
    this.#used = 0;
    this.#spent = 0;
    let missing = credits;
    for (const entry of entries) {
      const cost = entry.held ? Math.min(entry.cost, missing) : entry.cost;
      if (entry.held) missing -= cost;
      if (cost > 0) this.#append({ ...entry, cost });
    }
  }

  #append(entry: Entry): void {
    this.#used += entry.cost;
    if (!entry.held) this.#spent += entry.cost;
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
      const oldest = this.#entryAt(this.#first);
      if (oldest === undefined || oldest.at + this.#per > now) break;
      this.#used -= oldest.cost;
      if (!oldest.held) this.#spent -= oldest.cost;
      this.#first++;
    }
    if (
      this.#first > KEPT_EXPIRED * 2 &&
      this.#first * 2 > this.#entries.length &&
      this.#shared.length === 0
    ) {
      const dropped = this.#entries.slice(0, this.#first - KEPT_EXPIRED);
      const kept = this.#entries.slice(this.#first - KEPT_EXPIRED);
      this.#entries = [merge(dropped.filter(({ held }) => !held)), ...kept];
      this.#first = KEPT_EXPIRED + 1;
    }
  }

  #entryAt(index: number): Entry | undefined {
    const own = index - this.#shared.length;
    return own < 0 ? this.#shared[index] : this.#entries[own];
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
  #past: Entry;
  /** The last start that an earlier meter has paid for. */
  readonly #takenOverAt: number;
  readonly #log = new SpendLog<number>(
    (fullAt, cost, at) => Math.max(fullAt, at) + cost * this.#msPerToken,
  );

  constructor(
    limit: number,
    per: number,
    capacity: number,
    now: number,
    tokens: number,
    past = NO_STARTS,
  ) {
    this.maxCost = capacity;
    this.#per = per;
    this.#msPerToken = per / limit;
    this.#origin = now;
    this.#fullAt = (capacity - tokens) * this.#msPerToken;
    this.#past = past;
    this.#takenOverAt = past.at;
  }

  eligibleAt(cost: number, now: number): number {
    const at = this.#fullAt - (this.maxCost - cost) * this.#msPerToken;
    return at <= now - this.#origin + TOLERANCE ? ALREADY : this.#origin + at;
  }

  spend(cost: number, now: number): void {
    const at = now - this.#origin;
    // Once the bucket is full, nothing that came before makes a difference.
    if (this.#fullAt <= at) this.#log.clear();
    // A refund names only a time, and must not give back what was not paid here.
    if (now !== this.#takenOverAt) this.#log.add(this.#fullAt, cost, at);
    this.#fullAt = Math.max(this.#fullAt, at) + cost * this.#msPerToken;
    this.#past = { at: now, cost: this.#past.cost + cost, held: false };
  }

  confirm(cost: number, spentAt: number): void {
    this.#log.confirm(cost, spentAt - this.#origin);
  }

  refund(cost: number, spentAt: number): void {
    const fullAt = this.#log.refund(cost, spentAt - this.#origin);
    if (fullAt === undefined) return;
    this.#fullAt = fullAt;
    this.#past = { ...this.#past, cost: this.#past.cost - cost };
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

  history(): readonly Entry[] {
    return this.#past.cost > 0 ? [this.#past] : [];
  }

  clone(): StrategyMeter {
    const copy = new TokenBucket(
      1,
      this.#per,
      this.maxCost,
      this.#origin,
      0,
      this.#past,
    );
    copy.#msPerToken = this.#msPerToken;
    copy.#fullAt = this.#fullAt;
    return copy;
  }
}
