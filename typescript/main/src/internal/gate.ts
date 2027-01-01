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
  confirm(lane: number, cost: number): void;
  rollback(lane: number, cost: number): void;
  /** The task's promise has settled. */
  release(lane: number, cost: number): void;
  /**
   * When the last of these costs would start, if they start in order and
   * nothing else happens. Undefined if that cannot be computed. May stop early
   * and return any time at or after `giveUpAt` once that is certain.
   */
  project?(
    lane: number,
    costs: Iterable<number>,
    now: number,
    giveUpAt: number,
  ): number | undefined;
}
