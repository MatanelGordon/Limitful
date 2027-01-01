import type { Quota } from "../../throughput-rule.js";

/** A stored allowance. Refills and resets are worked out when it is read, not by a timer. */
export class QuotaLedger {
  readonly #quota: Quota;
  #balance: number;
  /** The last refill or reset that has been applied. */
  #appliedAt: number;

  constructor(quota: Quota, now: number, balance = initialBalance(quota)) {
    this.#quota = quota;
    this.#balance = Math.min(balance, quota.capacity);
    this.#appliedAt = now;
  }

  get capacity(): number {
    return this.#quota.capacity;
  }

  balance(now: number): number {
    this.#apply(now);
    return this.#balance;
  }

  /** When the balance covers `cost`. Infinity if only `adjustQuota` can make that happen. */
  eligibleAt(cost: number, now: number): number {
    this.#apply(now);
    const missing = cost - this.#balance;
    if (missing <= 0) return -Infinity;
    const quota = this.#quota;
    switch (quota.type) {
      case "manual":
        return Infinity;
      case "refill":
        return (
          this.#appliedAt + Math.ceil(missing / quota.credits) * quota.every
        );
      case "reset":
        return cost <= quota.credits ? this.#appliedAt + quota.every : Infinity;
    }
  }

  spend(cost: number, now: number): void {
    this.#apply(now);
    this.#balance -= cost;
  }

  /** Gives back what a start at `spentAt` took, unless a reset has done so already. */
  refund(cost: number, spentAt: number): void {
    if (this.#quota.type !== "reset" || spentAt >= this.#appliedAt) {
      this.add(cost);
    }
  }

  /** A ledger for a new quota with the same balance. An unchanged interval keeps its rhythm. */
  continueAs(quota: Quota, now: number): QuotaLedger {
    const balance = this.balance(now);
    const old = this.#quota;
    const keepsInterval =
      quota.type !== "manual" &&
      old.type === quota.type &&
      old.every === quota.every;
    return new QuotaLedger(
      quota,
      keepsInterval ? this.#appliedAt : now,
      balance,
    );
  }

  add(credits: number): void {
    this.#balance = Math.min(this.capacity, this.#balance + credits);
  }

  set(balance: number): void {
    this.#balance = Math.min(this.capacity, balance);
  }

  clone(): QuotaLedger {
    return new QuotaLedger(this.#quota, this.#appliedAt, this.#balance);
  }

  #apply(now: number): void {
    const quota = this.#quota;
    if (quota.type === "manual") return;
    // Rounding can leave one more boundary behind `now` after a large step.
    while (now >= this.#appliedAt + quota.every) {
      const times = Math.max(
        1,
        Math.floor((now - this.#appliedAt) / quota.every),
      );
      this.#appliedAt += times * quota.every;
      this.#balance =
        quota.type === "reset"
          ? quota.credits
          : Math.min(quota.capacity, this.#balance + times * quota.credits);
    }
  }
}

const initialBalance = (quota: Quota): number =>
  quota.type === "reset" ? quota.credits : quota.initialCredits;
