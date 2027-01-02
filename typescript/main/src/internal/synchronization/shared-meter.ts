import type { ThroughputRule } from "../../throughput-rule.js";
import { maxCostOf, ThroughputMeter } from "../throughput/meter.js";
import type { QuotaLedger } from "../throughput/quota-ledger.js";
import { RecentMap } from "./recent-map.js";

type VersionedRule = Readonly<{ rule: ThroughputRule; epoch: number }>;

const REMEMBERED_CONTROLLERS = 1_024;
const REMEMBERED_SPENDS = 1_024;
const REMEMBERED_QUOTAS = 256;

/**
 * Spends the credits of one shared time limit, or this process's share of it.
 *
 * Every controller that takes part has a rule, and a start needs the consent of
 * all of them. Equal rules count as one, so the usual case has a single meter.
 */
export class SharedMeter {
  readonly #weightOf: (limit: number) => number;
  /** The rules that decide. The last one stays when its controller leaves. */
  #rules: EnforcedRule[] = [];
  /** The newest rule of every controller that takes part. */
  readonly #controllers = new Map<
    string,
    Readonly<{ rule: EnforcedRule; epoch: number }>
  >();
  /** What is left of quotas that no rule in force has, by the quota. */
  readonly #spent = new RecentMap<QuotaLedger>(REMEMBERED_QUOTAS);
  /** Controllers that have left. A claim of theirs may still be under way. */
  readonly #gone = new RecentMap<true>(REMEMBERED_CONTROLLERS);

  /**
   * A share of 1/n is enforced by charging `weightOf(limit)`, which is n, for
   * every credit. That divides limits, bursts and quotas alike, without rounding.
   */
  constructor(weightOf: (limit: number) => number) {
    this.#weightOf = weightOf;
  }

  /**
   * Learns the rule of a controller, unless a newer one is known. Returns
   * whether a rule is gone with it.
   */
  follow(
    controllerId: string,
    { epoch, rule }: VersionedRule,
    now: number,
  ): boolean {
    const known = this.#controllers.get(controllerId);
    if (known !== undefined && epoch <= known.epoch) return false;
    const isGone = this.#gone.get(controllerId) ?? false;
    if (isGone && this.#rules.length > 0) return false;
    const next =
      this.#rules.find((it) => isSame(it.meter.rule, rule)) ??
      this.#begin(rule, known?.rule, now);
    if (isGone) return false;
    next.users++;
    if (known !== undefined) known.rule.users--;
    this.#controllers.set(controllerId, { rule: next, epoch });
    const before = this.#rules.length;
    this.#dropUnused(now);
    return this.#rules.length < before;
  }

  /** Ends the part of a controller for good. Returns whether a rule is gone with it. */
  forget(controllerId: string, now: number): boolean {
    this.#gone.set(controllerId, true);
    const known = this.#controllers.get(controllerId);
    if (known === undefined) return false;
    this.#controllers.delete(controllerId);
    known.rule.users--;
    // Without the last rule, the starts that were made would be forgotten.
    if (known.rule.users > 0 || this.#rules.length === 1) return false;
    this.#dropUnused(now);
    return true;
  }

  /**
   * Spends `cost` under every rule if all of them allow it now. Otherwise it
   * spends nothing and returns when they will.
   */
  reserve(key: string, cost: number, now: number): number {
    const weights = this.#weights();
    const at = this.#rules.reduce(
      (latest, rule, index) =>
        Math.max(latest, rule.eligibleAt(cost, weights[index] ?? 1, now)),
      -Infinity,
    );
    if (at <= now) {
      for (const [index, rule] of this.#rules.entries()) {
        rule.spend(key, cost, weights[index] ?? 1, now);
      }
    }
    return at;
  }

  /** Counts a start that is already decided. It never goes into debt. */
  record(key: string, cost: number, now: number): void {
    const weights = this.#weights();
    for (const [index, rule] of this.#rules.entries()) {
      rule.record(key, cost, weights[index] ?? 1, now);
    }
  }

  refund(key: string): void {
    for (const rule of this.#rules) rule.refund(key);
  }

  /** When a new meter would allow nothing that this one does not. */
  freshAt(now: number): number {
    let at = -Infinity;
    for (const rule of this.#rules) at = Math.max(at, rule.freshAt(now));
    for (const quota of this.#spent.values()) {
      at = Math.max(at, quota.wholeAt(now));
    }
    return at;
  }

  /** Ends the rules that no controller has, but not what they spent of a quota. */
  #dropUnused(now: number): void {
    const gone = this.#rules.filter((it) => it.users <= 0);
    this.#rules = this.#rules.filter((it) => it.users > 0);
    for (const {
      meter: { quota },
    } of gone) {
      if (quota === undefined) continue;
      const staying = this.#sharing(quota.key);
      // A rule may have been charged less for a large job than one that goes.
      for (const meter of staying) {
        meter.takeInQuota(quota.clone(), now, false);
      }
      if (staying.length > 0) continue;
      const known = this.#spent.get(quota.key);
      const left = quota.clone();
      this.#spent.set(
        quota.key,
        known === undefined ? left : left.takeIn(known, now, false),
      );
    }
  }

  /** The meters of the rules in force that have this quota. */
  #sharing(key: string): ThroughputMeter[] {
    return this.#rules.flatMap(({ meter }) =>
      meter.quota?.key === key ? [meter] : [],
    );
  }

  /** Worked out before anything changes, because `share` is user code. */
  #weights(): number[] {
    return this.#rules.map(({ meter }) => this.#weightOf(meter.rule.limit));
  }

  /**
   * Starts to enforce a rule. Earlier starts count under it, and it allows no
   * more at once than the rule it follows: the previous one of its controller,
   * or for a new controller the one that allows the least now.
   */
  #begin(
    rule: ThroughputRule,
    previous: EnforcedRule | undefined,
    now: number,
  ): EnforcedRule {
    let source = previous;
    if (source === undefined) {
      for (const it of this.#rules) {
        if (source === undefined || it.available(now) < source.available(now)) {
          source = it;
        }
      }
    }
    const next =
      source?.continueAs(rule, now, source === previous ? 1 : 0) ??
      new EnforcedRule(new ThroughputMeter(rule, now));
    this.#takeOver(next.meter, now);
    this.#rules.push(next);
    return next;
  }

  /**
   * A new rule has no more left of its quota than a rule that is in force, or
   * one that went before it.
   */
  #takeOver(meter: ThroughputMeter, now: number): void {
    const key = meter.quota?.key;
    if (key === undefined) return;
    for (const { quota } of this.#sharing(key)) {
      if (quota !== undefined) meter.restoreQuota(quota.clone(), now);
    }
    const spent = this.#spent.get(key);
    if (spent === undefined) return;
    this.#spent.delete(key);
    meter.takeInQuota(spent, now, true);
  }
}

/** Credits taken under one rule, as needed to give them back. */
type Spend = Readonly<{ at: number; credits: number; ofQuota: number }>;

/** One rule and what has been spent under it. */
class EnforcedRule {
  readonly meter: ThroughputMeter;
  /** Controllers that have this rule. */
  users = 0;
  /** Later than the meter says, for what a weighted charge adds. */
  #heldUntil: number;
  readonly #spends: RecentMap<Spend>;

  constructor(
    meter: ThroughputMeter,
    heldUntil = -Infinity,
    spends = new RecentMap<Spend>(REMEMBERED_SPENDS),
  ) {
    this.meter = meter;
    this.#heldUntil = heldUntil;
    this.#spends = spends;
  }

  /**
   * Enforces another rule as if it had been there for every start of this one.
   * So many users will leave this one for it.
   */
  continueAs(rule: ThroughputRule, now: number, leaving: number): EnforcedRule {
    const meter =
      this.users > leaving
        ? this.meter.branch(rule, now)
        : this.meter.replaceRule(rule, now);
    return new EnforcedRule(meter, this.#heldUntil, this.#spends.copy());
  }

  available(now: number): number {
    const { quota } = this.meter;
    return Math.min(this.meter.available(now), quota?.balance(now) ?? Infinity);
  }

  eligibleAt(cost: number, weight: number, now: number): number {
    const charge = cost * weight;
    return Math.max(
      this.#heldUntil,
      this.meter.eligibleAt(
        Math.min(charge, this.#mostAtOnce),
        now,
        Math.min(charge, this.#mostOfQuota),
      ),
    );
  }

  spend(key: string, cost: number, weight: number, now: number): void {
    const { rule } = this.meter;
    const charge = cost * weight;
    const credits = Math.min(charge, this.#mostAtOnce);
    // A limit that cannot hold all of a job does not make the quota forget it.
    const ofQuota = Math.min(charge, this.meter.quota?.balance(now) ?? charge);
    this.meter.spend(credits, now, ofQuota);
    this.#heldUntil = Math.max(
      this.#heldUntil,
      now + (rule.minimumStartSpacing ?? 0) * weight,
      // What does not fit in the limit at once is paid for with time.
      credits < charge ? now + timeToEarn(charge, rule) : -Infinity,
    );
    this.#spends.set(key, { at: now, credits, ofQuota });
  }

  record(key: string, cost: number, weight: number, now: number): void {
    const charge = cost * weight;
    const credits = Math.min(charge, this.meter.available(now));
    const ofQuota = Math.min(charge, this.meter.quota?.balance(now) ?? charge);
    this.meter.spend(credits, now, ofQuota);
    this.#spends.set(key, { at: now, credits, ofQuota });
  }

  refund(key: string): void {
    const spend = this.#spends.get(key);
    if (spend === undefined) return;
    this.#spends.delete(key);
    this.meter.refund(spend.credits, spend.at, spend.ofQuota);
  }

  freshAt(now: number): number {
    return Math.max(this.#heldUntil, this.meter.freshAt(now));
  }

  get #mostAtOnce(): number {
    return Math.min(maxCostOf(this.meter.rule), this.#mostOfQuota);
  }

  /** The most that the quota can hold when it is whole. */
  get #mostOfQuota(): number {
    const { quota } = this.meter.rule;
    if (quota === undefined) return Infinity;
    return quota.type === "reset"
      ? Math.min(quota.capacity, quota.credits)
      : quota.capacity;
  }
}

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

/** Compares plain data. A property that is undefined counts as left out. */
function isSame(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  if (typeof a !== "object" || typeof b !== "object" || !a || !b) return false;
  const left = a as Readonly<Record<string, unknown>>;
  const right = b as Readonly<Record<string, unknown>>;
  return Object.keys({ ...left, ...right }).every((key) =>
    isSame(left[key], right[key]),
  );
}
