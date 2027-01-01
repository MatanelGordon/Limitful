import type { Gate } from "./gate.js";
import type { Job } from "./job.js";
import type { Lane } from "./lane.js";

/** Every eighth start goes to the oldest job, so no priority starves. */
const FAIR_START_INTERVAL = 8;

/** Decides which queued job starts next. */
export class StartOrder {
  #startsSinceFair = 0;
  /** The oldest job, if its turn came while its own lane was full. It goes next once it can. */
  #owed: Job | undefined;

  /**
   * Picks the next job, or reports when the earliest one could start. A lane
   * whose first job does not fit is skipped. Jobs behind that one never overtake it.
   */
  next(
    lanes: readonly Lane[],
    gate: Gate,
    now: number,
  ): { job: Job | undefined; wakeAt: number } {
    const fair = this.#isFairTurn;
    let best: Job | undefined;
    let wakeAt = Infinity;
    for (const lane of lanes) {
      const isOwed = this.#owed?.list !== undefined && laneOf(this.#owed, lane);
      const job = isOwed ? this.#owed : fair ? lane.oldest() : lane.highest();
      if (job === undefined) continue;
      const eligibleAt = Math.max(
        lane.blockedUntil(job.cost),
        gate.eligibleAt(lane.index, job.cost, now),
      );
      if (eligibleAt > now) wakeAt = Math.min(wakeAt, eligibleAt);
      else if (isOwed) return { job, wakeAt };
      else if (best === undefined || goesFirst(job, best, fair)) best = job;
    }
    return { job: best, wakeAt };
  }

  /** Records that `job`, still in its lane, is starting now. */
  countStart(job: Job, lanes: readonly Lane[]): void {
    if (job === this.#owed) {
      this.#owed = undefined;
      return;
    }
    if (this.#isFairTurn) {
      const oldest = oldestOf(lanes.map((lane) => lane.oldest()));
      if (oldest !== job) this.#owed = oldest;
    }
    this.#startsSinceFair = (this.#startsSinceFair + 1) % FAIR_START_INTERVAL;
  }

  /**
   * When a new job with this band and cost would start in a lane, if every job
   * ahead of it keeps its place. Jobs that expire first are left out. May stop
   * early and return a time at or after `giveUpAt` once that is certain.
   */
  rehearse(
    lane: Lane,
    call: Readonly<{ band: number; cost: number }>,
    trial: GateTrial,
    now: number,
    giveUpAt: number,
  ): number {
    const heads = lane.heads();
    let turn = this.#startsSinceFair;
    let at = now;
    for (;;) {
      const fair = turn + 1 >= FAIR_START_INTERVAL;
      const job = fair ? oldestOf(heads) : highestOf(heads, call.band);
      const startAt = Math.max(
        at,
        trial.eligibleAt(job?.cost ?? call.cost, at),
      );
      if (job === undefined) return startAt;
      heads[job.band] = job.next;
      if (startAt >= job.expiresAt) {
        // Until then it held up everything behind it.
        at = Math.max(at, job.expiresAt);
      } else {
        if (startAt === Infinity || startAt >= giveUpAt) return startAt;
        trial.spend(job.cost, startAt);
        at = startAt;
        turn = (turn + 1) % FAIR_START_INTERVAL;
      }
    }
  }

  get #isFairTurn(): boolean {
    return this.#startsSinceFair + 1 >= FAIR_START_INTERVAL;
  }
}

/** A copy of a gate's state that can be spent without consequences. */
export type GateTrial = Readonly<{
  eligibleAt: (cost: number, now: number) => number;
  spend: (cost: number, now: number) => void;
}>;

const laneOf = (job: Job, lane: Lane): boolean =>
  job.request.lane === lane.index;

const oldestOf = (jobs: readonly (Job | undefined)[]): Job | undefined => {
  let oldest: Job | undefined;
  for (const job of jobs) {
    if (job !== undefined && job.sequence < (oldest?.sequence ?? Infinity)) {
      oldest = job;
    }
  }
  return oldest;
};

/** The first job of the highest band, down to `lowest`. */
function highestOf(
  heads: readonly (Job | undefined)[],
  lowest: number,
): Job | undefined {
  for (let band = heads.length - 1; band >= lowest; band--) {
    if (heads[band] !== undefined) return heads[band];
  }
  return undefined;
}

const goesFirst = (job: Job, other: Job, fair: boolean): boolean =>
  fair || job.band === other.band
    ? job.sequence < other.sequence
    : job.band > other.band;
