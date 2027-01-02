import type { Quota } from "../../throughput-rule.js";
import { SpendLog } from "./spend-log.js";

type Ledger = Readonly<{
  balance: number;
  /** The last refill or reset that has been applied. */
  appliedAt: number;
}>;

/** A stored allowance. Refills and resets are worked out when it is read, not by a timer. */
export class QuotaLedger {
  readonly #quota: Quota;
  #ledger: Ledger;
  readonly #log = new SpendLog<Ledger>((ledger, cost, at) =>
    subtract(bringUpTo(at, ledger, this.#quota), cost),
  );

  #lastSpendAt: number;
  /** The last start from before the balance was taken over or adjusted. */
  #takenOverAt: number;

  constructor(
    quota: Quota,
    now: number,
    balance = initialBalance(quota),
    lastSpendAt = -Infinity,
  ) {
    this.#quota = quota;
    this.#lastSpendAt = lastSpendAt;
    this.#takenOverAt = lastSpendAt;
    this.#ledger = {
      balance: Math.min(balance, quota.capacity),
      appliedAt: now,
    };
  }

  get capacity(): number {
    return this.#quota.capacity;
  }

  /** Equal quotas give equal text. The initial credits do not matter. */
  get key(): string {
    const quota = this.#quota;
    return quota.type === "manual"
      ? `${quota.type}|${quota.capacity}`
      : `${quota.type}|${quota.capacity}|${quota.credits}|${quota.every}`;
  }

  /** When it holds as much as a new one. Infinity for a spent manual quota. */
  wholeAt(now: number): number {
    return this.eligibleAt(initialBalance(this.#quota), now);
  }

  balance(now: number): number {
    return this.#apply(now).balance;
  }

  /** When the balance covers `cost`. Infinity if only `adjustQuota` can make that happen. */
  eligibleAt(cost: number, now: number): number {
    const { appliedAt, balance } = this.#apply(now);
    const missing = cost - balance;
    if (missing <= 0) return -Infinity;
    const quota = this.#quota;
    switch (quota.type) {
      case "manual":
        return Infinity;
      case "refill":
        return appliedAt + Math.ceil(missing / quota.credits) * quota.every;
      case "reset":
        return cost <= quota.credits ? appliedAt + quota.every : Infinity;
    }
  }

  spend(cost: number, now: number): void {
    const ledger = this.#apply(now);
    // Once the quota is full, nothing that came before makes a difference.
    if (ledger.balance >= this.capacity) this.#log.clear();
    // A refund names only a time, and must not give back what was not taken here.
    if (now !== this.#takenOverAt) this.#log.add(ledger, cost, now);
    this.#lastSpendAt = now;
    this.#ledger = subtract(ledger, cost);
  }

  confirm(cost: number, spentAt: number): void {
    this.#log.confirm(cost, spentAt);
  }

  /** Gives back what an unconfirmed start took, as far as no refill or reset has done so. */
  refund(cost: number, spentAt: number): void {
    this.#ledger = this.#log.refund(cost, spentAt) ?? this.#ledger;
  }

  /** A ledger for a new quota with the same balance. An unchanged interval keeps its rhythm. */
  continueAs(quota: Quota, now: number): QuotaLedger {
    const old = this.#quota;
    // Under an unchanged quota, earlier starts can still be refunded.
    if (isSameQuota(quota, old)) return this;
    const { appliedAt, balance } = this.#apply(now);
    const keepsInterval =
      quota.type !== "manual" &&
      old.type === quota.type &&
      old.every === quota.every;
    return new QuotaLedger(
      quota,
      keepsInterval ? appliedAt : now,
      balance,
      this.#lastSpendAt,
    );
  }

  /**
   * Takes in what a rule that is gone had left of the same quota: the least
   * balance, and the later refill or reset. A ledger that `isNew` has not been
   * in force, so its own time does not delay what has less left.
   */
  takeIn(gone: QuotaLedger, now: number, isNew: boolean): QuotaLedger {
    const own = this.#apply(now);
    const other = gone.#apply(now);
    const isLess = other.balance < own.balance;
    const least = isLess ? gone : this;
    const appliedAt =
      isLess && isNew
        ? other.appliedAt
        : Math.max(own.appliedAt, other.appliedAt);
    const { balance, appliedAt: kept } = least.#ledger;
    if (this.#quota.type === "manual" || appliedAt === kept) return least;
    // A new ledger, as the refunds of the old one cannot move to another time.
    return new QuotaLedger(this.#quota, appliedAt, balance, least.#lastSpendAt);
  }

  add(credits: number): void {
    this.set(this.#ledger.balance + credits);
  }

  set(balance: number): void {
    this.#ledger = {
      ...this.#ledger,
      balance: Math.min(this.capacity, balance),
    };
    // The log cannot repeat an adjustment.
    this.#log.clear();
    this.#takenOverAt = this.#lastSpendAt;
  }

  clone(): QuotaLedger {
    const { appliedAt, balance } = this.#ledger;
    return new QuotaLedger(this.#quota, appliedAt, balance, this.#lastSpendAt);
  }

  #apply(now: number): Ledger {
    return (this.#ledger = bringUpTo(now, this.#ledger, this.#quota));
  }
}

/** Applies every refill or reset that is due. */
function bringUpTo(now: number, ledger: Ledger, quota: Quota): Ledger {
  if (quota.type === "manual" || now < ledger.appliedAt + quota.every) {
    return ledger;
  }
  let { appliedAt, balance } = ledger;
  // Rounding can leave one more boundary behind `now` after a large step.
  while (now >= appliedAt + quota.every) {
    const times = Math.max(1, Math.floor((now - appliedAt) / quota.every));
    appliedAt += times * quota.every;
    balance =
      quota.type === "reset"
        ? quota.credits
        : Math.min(quota.capacity, balance + times * quota.credits);
  }
  return { appliedAt, balance };
}

const subtract = (ledger: Ledger, cost: number): Ledger => ({
  ...ledger,
  balance: ledger.balance - cost,
});

/** The initial credits do not matter once a quota is in use. */
const isSameQuota = (a: Quota, b: Quota): boolean =>
  a.capacity === b.capacity &&
  (a.type === "manual"
    ? b.type === "manual"
    : a.type === b.type && a.credits === b.credits && a.every === b.every);

const initialBalance = (quota: Quota): number =>
  quota.type === "reset" ? quota.credits : quota.initialCredits;
