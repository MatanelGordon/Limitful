import { type Clock, systemClock } from "../../clock.js";
import type { CloseOptions } from "../../controller.js";
import { TimeQueue } from "../time-queue.js";

/** A probe, as the schedule it belongs to sees it. */
export type Member = Readonly<{
  /** Starts closing, or escalates a close. Resolves when nothing of the probe runs any more. */
  close(mode: NonNullable<CloseOptions["mode"]>): Promise<unknown>;
}>;

type Turn = Readonly<{ start: () => void }>;

/**
 * The one timer and the places for reads that a group of probes shares.
 *
 * A turn is held by one read, from its start until it has really ended. It is
 * not held between two attempts.
 */
export class ProbeSchedule {
  readonly clock: Clock;
  /**
   * Wall time, for noticing that the computer slept while the system clock stood
   * still. An injected clock is trusted, so it has none.
   */
  readonly wallNow: () => number;
  /** Everything here runs in the background: it never keeps a process alive. */
  readonly timers: TimeQueue;
  readonly #members = new Set<Member>();
  readonly #maxReads: number;
  /** Turns of refreshes that have begun, whose time is running. They go first. */
  readonly #urgent = new Set<Turn>();
  readonly #line = new Set<Turn>();
  #reads = 0;
  #serving = false;
  #open = true;

  constructor(clock: Clock, maxReads: number) {
    this.clock = clock;
    this.wallNow = clock === systemClock ? () => Date.now() : () => 0;
    this.#maxReads = maxReads;
    this.timers = new TimeQueue(clock, () => this.timers.runDue(), {
      background: true,
    });
  }

  join(member: Member): void {
    if (!this.#open) {
      throw new Error("The probe scheduler is closed. Create a new one.");
    }
    this.#members.add(member);
  }

  leave(member: Member): void {
    this.#members.delete(member);
  }

  /** False if a new turn has to wait until a read has ended. */
  get hasRoom(): boolean {
    return this.#reads + this.#urgent.size + this.#line.size < this.#maxReads;
  }

  /** Calls `start` in a later microtask, once there is room for a read. Returns a function that gives the turn up before that. */
  takeTurn(start: () => void, urgent = false): () => void {
    const turn: Turn = { start };
    const line = urgent ? this.#urgent : this.#line;
    line.add(turn);
    this.#serve();
    return () => {
      line.delete(turn);
    };
  }

  endTurn(): void {
    this.#reads--;
    this.#serve();
  }

  async close(mode: NonNullable<CloseOptions["mode"]>): Promise<void> {
    this.#open = false;
    await Promise.all(Array.from(this.#members, (it) => it.close(mode)));
  }

  #serve(): void {
    if (this.#serving) return;
    this.#serving = true;
    queueMicrotask(() => {
      this.#serving = false;
      while (this.#reads < this.#maxReads) {
        const line = this.#urgent.size > 0 ? this.#urgent : this.#line;
        const [next] = line;
        if (next === undefined) return;
        line.delete(next);
        this.#reads++;
        next.start();
      }
    });
  }
}
