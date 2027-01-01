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

  /** Runs a state change. No effect runs before the outermost change has returned. */
  change(apply: () => void): void {
    this.#changes++;
    try {
      apply();
    } finally {
      this.#changes--;
    }
    this.flush();
  }

  flush(): void {
    if (this.#flushing || this.#changes > 0) return;
    this.#flushing = true;
    try {
      while (this.#pending.length > 0) {
        const batch = this.#pending;
        this.#pending = [];
        for (const effect of batch) effect();
      }
    } finally {
      this.#flushing = false;
    }
  }
}
