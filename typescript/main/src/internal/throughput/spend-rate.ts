type Mark = Readonly<{ at: number; total: number }>;

/** Marks kept per period. More would measure finer and use more memory. */
const MARKS = 16;

/** So many jobs of average cost show how high demand is, if nominal could start them. */
const ENOUGH_JOBS = 20;

/** What was spent until now. */
export type Spent = Readonly<{
  credits: number;
  /** How many jobs spent them. */
  jobs: number;
  /** The part that has not come back yet, where credits come back bit by bit. */
  owed: number;
}>;

/** All in credits per period. */
export type Spending = Readonly<{
  /** Spent during the last period, or estimated from the time since a restart or raise. */
  used: number;
  /** Whether `used` covers too little time for an estimate. */
  isEarly: boolean;
  /** Spent during the last period, without an estimate. */
  counted: number;
  /** What came back since the last sample. It equals the limit if that was in use all the time. */
  returned: number;
}>;

/**
 * Measures how many credits are spent during a period. Unlike the strategies'
 * own counters, it gives the same answer for every strategy.
 */
export class SpendRate {
  #marks: Mark[] = [];
  /** Spending from before this says little about the demand now. */
  #settlesFrom: Mark = { at: -Infinity, total: 0 };
  /** The last sample. Its total leaves out what was owed. */
  #sampled: Mark = { at: -Infinity, total: 0 };

  /** Work arrived after a time without samples. */
  resume(spent: Spent, per: number, now: number): void {
    this.#sampled = returnedBy(spent, now);
    // After a shorter time than `per`, the last period still says something.
    if (now - (this.#marks.at(-1)?.at ?? -Infinity) < per) return;
    this.#settlesFrom = { at: now, total: spent.credits };
    this.#marks = [this.#settlesFrom];
  }

  /**
   * The limit has changed. After a raise more can be spent, so what was spent
   * until now was less than wanted.
   */
  limitChanged(spent: Spent, isRaise: boolean, now: number): void {
    this.#sampled = returnedBy(spent, now);
    if (isRaise) this.#settlesFrom = { at: now, total: spent.credits };
  }

  /** `nominal` is the normal limit. */
  sample(spent: Spent, per: number, nominal: number, now: number): Spending {
    const counted = this.#countPeriod(spent.credits, per, now);
    const returned = returnedBy(spent, now);
    const since = this.#sampled;
    this.#sampled = returned;
    const settling = now - this.#settlesFrom.at;
    const perJob = spent.jobs === 0 ? 1 : spent.credits / spent.jobs;
    const isEarly =
      settling < per * Math.min(1, (ENOUGH_JOBS * perJob) / nominal);
    const isEstimate = !isEarly && settling < per;
    return {
      used: isEstimate
        ? Math.max(
            counted,
            ((spent.credits - this.#settlesFrom.total) * per) / settling,
          )
        : counted,
      isEarly,
      counted,
      returned:
        now > since.at
          ? ((returned.total - since.total) * per) / (now - since.at)
          : 0,
    };
  }

  /** Credits spent in the period before `now`. */
  #countPeriod(total: number, per: number, now: number): number {
    // The first mark is the youngest one that is a full period old, if any is.
    while ((this.#marks[1]?.at ?? Infinity) <= now - per) this.#marks.shift();
    const first = this.#marks[0] ?? { at: now, total };
    const spent = total - first.total;
    const elapsed = now - first.at;
    if (now - (this.#marks.at(-1)?.at ?? -Infinity) >= per / MARKS) {
      this.#marks.push({ at: now, total });
    }
    return elapsed > per ? (spent * per) / elapsed : spent;
  }
}

const returnedBy = ({ credits, owed }: Spent, at: number): Mark => ({
  at,
  total: credits - owed,
});
