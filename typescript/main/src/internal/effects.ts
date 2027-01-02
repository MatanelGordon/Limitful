/**
 * Work that runs after a state change is complete: event delivery and calls
 * into user code. Effects run in the order they were committed, also when one
 * of them causes more.
 */
export class Effects {
  #pending: (() => void)[] = [];
  #flushing = false;
  #changes = 0;

  push(effect: () => void): void {
    this.#pending.push(effect);
  }

  /**
   * Runs a state change. No effect runs before the outermost change has
   * returned. What a change committed before it threw still runs.
   */
  change(apply: () => void): void {
    this.#changes++;
    try {
      apply();
    } finally {
      this.#changes--;
      this.flush();
    }
  }

  /**
   * Runs a part of a state change that reads the clock. If the clock throws,
   * the change goes on, so that nothing it holds is lost. The error is thrown
   * with the effects.
   */
  attempt(part: () => void): void {
    try {
      part();
    } catch (error) {
      this.push(() => {
        throw error;
      });
    }
  }

  /**
   * Like `attempt`, and tries once more if the part failed. It is for a part
   * that something waits for, such as the timer of a deadline. The part must be
   * safe to run again.
   */
  insist(part: () => void): void {
    try {
      part();
    } catch (error) {
      this.push(() => {
        throw error;
      });
      this.attempt(part);
    }
  }

  /** Runs all effects, also after one that throws, which only a broken clock makes it do. */
  flush(): void {
    if (this.#flushing || this.#changes > 0) return;
    this.#flushing = true;
    const failures: unknown[] = [];
    while (this.#pending.length > 0) {
      const batch = this.#pending;
      this.#pending = [];
      for (const effect of batch) {
        try {
          effect();
        } catch (error) {
          failures.push(error);
        }
      }
    }
    this.#flushing = false;
    if (failures.length > 0) throw failures[0];
  }
}
