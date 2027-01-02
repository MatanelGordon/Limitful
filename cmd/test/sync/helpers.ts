// A virtual clock, schedulers that only move when a test says so, and a "world" that advances every
// provider's timers together in order. No real timers, no sleeping.

import type { Cancel, Scheduler, SyncProvider } from '../../src/sync/types.js';

export class ManualClock {
  now = 1_700_000_000_000;
}

interface Timer {
  at: number;
  readonly every?: number;
  readonly fn: () => void | Promise<void>;
  cancelled: boolean;
}

export class ManualScheduler implements Scheduler {
  private timers: Timer[] = [];
  /** Every delay that was asked for, in order: lets a test check a backoff. */
  readonly delays: number[] = [];

  constructor(readonly clock: ManualClock) {}

  now(): number {
    return this.clock.now;
  }

  after(ms: number, fn: () => void | Promise<void>): Cancel {
    this.delays.push(ms);
    const timer: Timer = { at: this.clock.now + ms, fn, cancelled: false };
    this.timers.push(timer);
    return () => {
      timer.cancelled = true;
    };
  }

  every(ms: number, fn: () => void | Promise<void>): Cancel {
    const timer: Timer = { at: this.clock.now + ms, every: ms, fn, cancelled: false };
    this.timers.push(timer);
    return () => {
      timer.cancelled = true;
    };
  }

  /** The time of the next timer that has not been cancelled. */
  nextDue(): number | undefined {
    this.timers = this.timers.filter((timer) => !timer.cancelled);
    return this.timers.reduce<number | undefined>(
      (soonest, timer) => (soonest === undefined || timer.at < soonest ? timer.at : soonest),
      undefined,
    );
  }

  pending(): number {
    this.nextDue();
    return this.timers.length;
  }

  /** Run the earliest timer if it is due by `limit`, and say whether one ran. */
  async runNext(limit: number): Promise<boolean> {
    const due = this.nextDue();
    if (due === undefined || due > limit) return false;
    const timer = this.timers.find((candidate) => candidate.at === due && !candidate.cancelled);
    if (timer === undefined) return false;
    if (this.clock.now < due) this.clock.now = due;
    if (timer.every === undefined) timer.cancelled = true;
    else timer.at += timer.every;
    await timer.fn();
    return true;
  }
}

/** Providers sharing one clock; `advance` runs their timers in time order. */
export class World {
  readonly clock = new ManualClock();
  private readonly schedulers = new Map<SyncProvider, ManualScheduler>();

  scheduler(): ManualScheduler {
    return new ManualScheduler(this.clock);
  }

  register<T extends SyncProvider>(provider: T, scheduler: ManualScheduler): T {
    this.schedulers.set(provider, scheduler);
    return provider;
  }

  /** Advance virtual time; providers in `skip` are frozen (a crashed machine sends no heartbeat). */
  async advance(ms: number, skip: readonly SyncProvider[] = []): Promise<void> {
    const target = this.clock.now + ms;
    for (;;) {
      let best: { scheduler: ManualScheduler; at: number } | undefined;
      for (const [provider, scheduler] of this.schedulers) {
        if (skip.includes(provider)) continue;
        const at = scheduler.nextDue();
        if (at !== undefined && at <= target && (best === undefined || at < best.at)) {
          best = { scheduler, at };
        }
      }
      if (best === undefined) break;
      await best.scheduler.runNext(target);
    }
    this.clock.now = target;
  }
}
