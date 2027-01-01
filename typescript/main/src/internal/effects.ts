/**
 * Work that runs after a state change is complete: event delivery and calls
 * into user code. Effects run in the order they were committed, also when one
 * of them causes more.
 */
export class Effects {
  #pending: (() => void)[] = [];
  #flushing = false;

  push(effect: () => void): void {
    this.#pending.push(effect);
  }

  flush(): void {
    if (this.#flushing) return;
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
