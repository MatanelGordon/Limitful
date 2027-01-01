import type { Gate } from "./gate.js";
import type { Job } from "./job.js";
import type { Lane } from "./lane.js";

/** Every eighth start goes to the oldest job, so no priority starves. */
const FAIR_START_INTERVAL = 8;

/** Decides which queued job starts next. */
export class StartOrder {
  #startsSinceFair = 0;

  /**
   * Picks the next job, or reports when the earliest one could start. A lane
   * whose first job does not fit is skipped. Jobs behind that one never overtake it.
   */
  next(
    lanes: readonly Lane[],
    gate: Gate,
    now: number,
  ): { job: Job | undefined; wakeAt: number } {
    const fair = this.#startsSinceFair + 1 >= FAIR_START_INTERVAL;
    let best: Job | undefined;
    let wakeAt = Infinity;
    for (const lane of lanes) {
      const job = fair ? lane.oldest() : lane.highest();
      if (job === undefined) continue;
      const eligibleAt = Math.max(
        lane.blockedUntil,
        gate.eligibleAt(lane.index, job.cost, now),
      );
      if (eligibleAt > now) wakeAt = Math.min(wakeAt, eligibleAt);
      else if (best === undefined || goesFirst(job, best, fair)) best = job;
    }
    return { job: best, wakeAt };
  }

  countStart(): void {
    this.#startsSinceFair = (this.#startsSinceFair + 1) % FAIR_START_INTERVAL;
  }
}

const goesFirst = (job: Job, other: Job, fair: boolean): boolean =>
  fair || job.band === other.band
    ? job.sequence < other.sequence
    : job.band > other.band;
