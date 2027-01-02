import type { Gate } from "./gate.js";
import type { Job } from "./job.js";
import type { Lane } from "./lane.js";

/** Every eighth start goes to the oldest job, so no priority starves. */
const FAIR_START_INTERVAL = 8;

/** How many queued jobs a rehearsal looks at. The default queue fits. */
const MOST_REHEARSED = 1_024;

/**
 * Decides which queued job starts next.
 *
 * Turns are counted for each lane and for all of them together. With only the
 * common count, a lane that is full whenever its turn comes would miss it every
 * time. With only the lanes' own, a lane of low priorities could wait forever
 * for a limit that all lanes share.
 */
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
    const fair = isFairTurn(this.#startsSinceFair);
    let best: { job: Job; rank: Job } | undefined;
    let wakeAt = Infinity;
    for (const lane of lanes) {
      const highest = lane.highest();
      if (highest === undefined) continue;
      const isOldestNext = fair || isFairTurn(lane.startsSinceFair);
      const job = (isOldestNext ? lane.oldest() : undefined) ?? highest;
      const eligibleAt = Math.max(
        lane.blockedUntil(job.cost),
        gate.eligibleAt(lane.index, job.cost, now),
      );
      // A lane's own turn changes its order, not its place among the others.
      const rank = fair ? job : highest;
      if (eligibleAt > now) wakeAt = Math.min(wakeAt, eligibleAt);
      else if (best === undefined || goesFirst(rank, best.rank, fair)) {
        best = { job, rank };
      }
    }
    return { job: best?.job, wakeAt };
  }

  /** Records that `job`, still in its lane, is starting now. */
  countStart(job: Job, lane: Lane): void {
    const fair = isFairTurn(this.#startsSinceFair);
    job.hasFairTurn = fair || isFairTurn(lane.startsSinceFair);
    lane.startsSinceFair = job.hasFairTurn ? 0 : lane.startsSinceFair + 1;
    this.#startsSinceFair = fair ? 0 : this.#startsSinceFair + 1;
  }

  /** A synchronization scope denied the start. Without this, every fair turn could be lost. */
  returnTurn(job: Job, lane: Lane): void {
    if (!job.hasFairTurn) return;
    lane.startsSinceFair = FAIR_START_INTERVAL - 1;
    this.#startsSinceFair = FAIR_START_INTERVAL - 1;
  }

  /**
   * When a new job with this band and cost would start in a lane, if every job
   * ahead of it keeps its place. Jobs that expire first are left out. May stop
   * early and return a time at or after `giveUpAt` once that is certain.
   * Undefined if too many jobs are ahead to tell.
   */
  rehearse(
    lane: Lane,
    call: Readonly<{ band: number; cost: number }>,
    trial: GateTrial,
    now: number,
    giveUpAt: number,
  ): number | undefined {
    const heads = lane.heads();
    let turn = this.#startsSinceFair;
    let at = now;
    for (let looked = 0; looked < MOST_REHEARSED; looked++) {
      const fair = isFairTurn(turn);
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
        // A job that may start later than this may also expire first.
        if (!trial.isLowerBound || job.expiresAt === Infinity) {
          trial.spend(job.cost, startAt);
        }
        at = startAt;
        turn = fair ? 0 : turn + 1;
      }
    }
    return undefined;
  }
}

const isFairTurn = (startsSince: number): boolean =>
  startsSince + 1 >= FAIR_START_INTERVAL;

/** A copy of a gate's state that can be spent without consequences. */
export type GateTrial = Readonly<{
  /** Something that is not known here may make every start later. */
  isLowerBound?: boolean;
  eligibleAt: (cost: number, now: number) => number;
  spend: (cost: number, now: number) => void;
}>;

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
