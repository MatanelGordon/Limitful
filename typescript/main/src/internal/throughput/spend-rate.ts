type Mark = Readonly<{ at: number; total: number }>;

/** Marks kept per period. More would measure finer and use more memory. */
const MARKS = 16;

/**
 * Measures how many credits were spent during the last period. Unlike the
 * strategies' own counters, it gives the same answer for every strategy.
 */
export class SpendRate {
  #marks: Mark[] = [];

  /** Forgets everything before `now`. `total` is what was spent until then. */
  restart(total: number, now: number): void {
    this.#marks = [{ at: now, total }];
  }

  /** Credits spent in the period before `now`. */
  measure(total: number, per: number, now: number): number {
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
