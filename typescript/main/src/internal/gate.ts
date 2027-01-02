import type { GateTrial } from "./start-order.js";

/**
 * The limit a scheduler enforces. Every method is synchronous and called only
 * by the scheduler.
 *
 * A start is `reserve` then `confirm`. With a synchronization scope an answer
 * from outside comes between the two, and a denial calls `rollback` instead.
 */
export interface Gate {
  /**
   * The earliest time a job of this cost may start, as far as is known now.
   * A time that has passed means it may start. Infinity means that something
   * other than time has to change first.
   */
  eligibleAt(lane: number, cost: number, now: number): number;
  reserve(lane: number, cost: number, now: number): void;
  /** The start reserved at `reservedAt` happens. */
  confirm(lane: number, cost: number, reservedAt: number): void;
  /** Undoes a `reserve` made at `reservedAt`. */
  rollback(lane: number, cost: number, reservedAt: number): void;
  /** The task's promise has settled. */
  release(lane: number, cost: number): void;
  /**
   * A copy of the current state to try starts on. Left out if starts do not
   * depend on time. `atCeiling` uses the highest limit adaptation may ever set,
   * and only has to tell the earliest time at which a job could start. Without
   * it, undefined means that the time cannot be told.
   */
  trial?(now: number, atCeiling?: boolean): GateTrial | undefined;
}
