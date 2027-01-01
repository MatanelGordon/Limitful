import type { Clock, ClockTimer } from "../clock.js";

/** One callback waiting in a {@link TimeQueue}. */
export type TimeEntry = {
  readonly at: number;
  readonly order: number;
  readonly run: () => void;
  /** Position in the heap, or -1 once removed. */
  index: number;
};

type Armed = { readonly at: number; readonly timer: ClockTimer };

/**
 * Any number of due times behind at most one clock timer.
 *
 * `onWake` runs when the timer fires and is expected to call `runDue()`. The
 * owner decides what else a wake-up does.
 */
export class TimeQueue {
  readonly #clock: Clock;
  readonly #onWake: () => void;
  readonly #background: boolean;
  readonly #heap: TimeEntry[] = [];
  #armed: Armed | undefined;
  #order = 0;

  constructor(
    clock: Clock,
    onWake: () => void,
    options: { background?: boolean } = {},
  ) {
    this.#clock = clock;
    this.#onWake = onWake;
    this.#background = options.background ?? false;
  }

  get size(): number {
    return this.#heap.length;
  }

  add(at: number, run: () => void): TimeEntry {
    const entry = { at, order: this.#order++, run, index: this.#heap.length };
    this.#heap.push(entry);
    this.#up(entry);
    this.#arm();
    return entry;
  }

  remove(entry: TimeEntry | undefined): void {
    if (entry === undefined || entry.index < 0) return;
    this.#detach(entry);
    this.#arm();
  }

  clear(): void {
    for (const entry of this.#heap) entry.index = -1;
    this.#heap.length = 0;
    this.#arm();
  }

  /** Runs every callback whose time has come, earliest first. */
  runDue(): void {
    for (;;) {
      const next = this.#heap[0];
      if (next === undefined || next.at > this.#clock.now()) break;
      this.#detach(next);
      next.run();
    }
    this.#arm();
  }

  #arm(): void {
    const next = this.#heap[0];
    if (next === undefined) {
      this.#armed?.timer.cancel();
      this.#armed = undefined;
      return;
    }
    // A timer that fires before the next entry only causes one harmless check.
    if (this.#armed !== undefined && this.#armed.at <= next.at) return;
    this.#armed?.timer.cancel();
    const delay = Math.max(0, Math.ceil(next.at - this.#clock.now()));
    this.#armed = {
      at: next.at,
      timer: this.#clock.setTimer(
        () => {
          this.#armed = undefined;
          this.#onWake();
          this.#arm();
        },
        delay,
        { background: this.#background },
      ),
    };
  }

  #detach(entry: TimeEntry): void {
    const last = this.#heap.pop() as TimeEntry;
    if (last !== entry) {
      last.index = entry.index;
      this.#heap[last.index] = last;
      this.#up(last);
      this.#down(last);
    }
    entry.index = -1;
  }

  #up(entry: TimeEntry): void {
    while (entry.index > 0) {
      const parent = this.#heap[(entry.index - 1) >> 1] as TimeEntry;
      if (!isBefore(entry, parent)) return;
      this.#swap(entry, parent);
    }
  }

  #down(entry: TimeEntry): void {
    for (;;) {
      const left = this.#heap[entry.index * 2 + 1];
      const right = this.#heap[entry.index * 2 + 2];
      const child =
        left !== undefined && right !== undefined && isBefore(right, left)
          ? right
          : left;
      if (child === undefined || !isBefore(child, entry)) return;
      this.#swap(child, entry);
    }
  }

  #swap(a: TimeEntry, b: TimeEntry): void {
    const index = a.index;
    a.index = b.index;
    b.index = index;
    this.#heap[a.index] = a;
    this.#heap[b.index] = b;
  }
}

const isBefore = (a: TimeEntry, b: TimeEntry): boolean =>
  a.at < b.at || (a.at === b.at && a.order < b.order);
