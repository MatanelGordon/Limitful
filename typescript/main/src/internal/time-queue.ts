import type { Clock, ClockTimer } from "../clock.js";
import { Heap } from "./heap.js";

/** One callback waiting in a {@link TimeQueue}. */
export type TimeEntry = {
  readonly at: number;
  readonly order: number;
  readonly run: () => void;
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
  readonly #heap = new Heap<TimeEntry>(isBefore);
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
    return this.#heap.size;
  }

  /** Throws if the clock does. Nothing is added then. */
  add(at: number, run: () => void): TimeEntry {
    const entry = { at, order: this.#order++, run, index: -1 };
    this.#heap.add(entry);
    try {
      this.#arm();
    } catch (error) {
      this.#heap.remove(entry);
      throw error;
    }
    return entry;
  }

  remove(entry: TimeEntry | undefined): void {
    if (entry !== undefined && this.#heap.remove(entry)) this.#arm();
  }

  clear(): void {
    this.#heap.clear();
    this.#arm();
  }

  /** Runs callbacks whose time has come, earliest first. Returns how many, at most `most`. */
  runDue(most = Infinity): number {
    let count = 0;
    for (; count < most; count++) {
      const next = this.#heap.first;
      if (next === undefined || next.at > this.#clock.now()) break;
      this.#heap.remove(next);
      next.run();
    }
    this.#arm();
    return count;
  }

  #arm(): void {
    const next = this.#heap.first;
    if (next === undefined) {
      this.#armed?.timer.cancel();
      this.#armed = undefined;
      return;
    }
    // A timer that fires before the next entry only causes one harmless check.
    if (this.#armed !== undefined && this.#armed.at <= next.at) return;
    const last = this.#armed;
    const delay = Math.max(0, Math.ceil(next.at - this.#clock.now()));
    this.#armed = {
      at: next.at,
      timer: this.#clock.setTimer(
        () => {
          this.#armed = undefined;
          try {
            this.#onWake();
          } finally {
            this.#arm();
          }
        },
        delay,
        { background: this.#background },
      ),
    };
    // Only now, because the clock may have thrown.
    last?.timer.cancel();
  }
}

const isBefore = (a: TimeEntry, b: TimeEntry): boolean =>
  a.at < b.at || (a.at === b.at && a.order < b.order);
