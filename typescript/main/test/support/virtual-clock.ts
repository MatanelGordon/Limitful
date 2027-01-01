import type { Clock, ClockTimer } from "../../src/index.js";

type Scheduled = {
  readonly at: number;
  readonly order: number;
  readonly callback: () => void;
};

/** A clock that moves only when a test tells it to. */
export class VirtualClock implements Clock {
  #now: number;
  #order = 0;
  readonly #timers = new Set<Scheduled>();

  constructor(start = 1_000_000) {
    this.#now = start;
  }

  /** Timers waiting to fire. Zero proves that nothing was leaked. */
  get pendingTimers(): number {
    return this.#timers.size;
  }

  now(): number {
    return this.#now;
  }

  setTimer(callback: () => void, delay: number): ClockTimer {
    const timer = { at: this.#now + delay, order: this.#order++, callback };
    this.#timers.add(timer);
    return { cancel: () => this.#timers.delete(timer) };
  }

  /** Moves time forward, firing every due timer at its own time. */
  async advance(ms: number): Promise<void> {
    const target = this.#now + ms;
    await settle();
    for (;;) {
      const next = [...this.#timers]
        .filter((timer) => timer.at <= target)
        .sort((a, b) => a.at - b.at || a.order - b.order)[0];
      if (next === undefined) break;
      this.#timers.delete(next);
      this.#now = Math.max(this.#now, next.at);
      next.callback();
      await settle();
    }
    this.#now = target;
  }

  /** Moves time without firing timers, like an event loop that was blocked. */
  skip(ms: number): void {
    this.#now += ms;
  }
}

/** Lets every pending promise callback run. */
export async function settle(): Promise<void> {
  for (let turn = 0; turn < 50; turn++) await Promise.resolve();
}
