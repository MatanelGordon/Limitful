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

  /** Runs all effects, also after one that throws. The first error is thrown at the end. */
  flush(): void {
    if (this.#flushing || this.#changes > 0) return;
    this.#flushing = true;
    const errors: unknown[] = [];
    while (this.#pending.length > 0) {
      const batch = this.#pending;
      this.#pending = [];
      for (const effect of batch) {
        try {
          effect();
        } catch (error) {
          errors.push(error);
        }
      }
    }
    this.#flushing = false;
    if (errors.length > 0) throw errors[0];
  }
}
