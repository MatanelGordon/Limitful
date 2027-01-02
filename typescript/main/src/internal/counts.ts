import type { JobTotals } from "../controller.js";

/**
 * Running sums of what one controller does. All of its schedulers keep the same
 * ones, so a snapshot costs the same for any number of groups.
 */
export class Counts {
  readonly totals: { -readonly [Name in keyof JobTotals]: number } = {
    accepted: 0,
    started: 0,
    succeeded: 0,
    failed: 0,
    rejected: 0,
    cancelled: 0,
    timedOut: 0,
  };
  inFlight = 0;
  queued = 0;
  /** Callers that wait for room in a queue. */
  waiting = 0;
}
