import type { Gate } from "./gate.js";
import type { Job } from "./job.js";
import type { Lane } from "./lane.js";
import type { RoundedRehearsal } from "./rounded-rehearsal.js";

/** So many starts go by priority before one goes to the oldest job. Then no priority starves. */
const STARTS_BY_PRIORITY = 7;

/** How many queued jobs a rehearsal looks at. The default queue fits. */
const MOST_REHEARSED = 1_024;

/**
 * Decides which queued job starts next.
 *
 * Turns are counted for each lane. Lanes that share a limit also count them
 * together, because a lane of low priorities could otherwise wait forever for
 * that limit. A common turn goes to the lane with the oldest job. The lane pays
 * for it with its own turns, so none gives more than its share to old jobs.
 */
export class StartOrder {
  readonly #sharesLimit: boolean;
  #startsSinceFair = 0;
  /** Where the last rehearsal stopped because it could not tell. */
  #horizon: Readonly<{ lane: Lane; band: number; at: number }> | undefined;

  constructor(sharesLimit: boolean) {
    this.#sharesLimit = sharesLimit;
  }

  /**
   * Picks the next job, or reports when the earliest one could start. A lane
   * whose first job does not fit is skipped. Jobs behind that one never overtake it.
   */
  next(
    lanes: readonly Lane[],
    gate: Gate,
    now: number,
  ): { job: Job | undefined; wakeAt: number } {
    const fair = this.#isCommonTurn;
    let best: { job: Job; rank: Job } | undefined;
    let wakeAt = Infinity;
    for (const lane of lanes) {
      const highest = lane.highest();
      if (highest === undefined) continue;
      const isOldestNext = isFairStart(lane, fair);
      const job = (isOldestNext ? lane.oldest() : undefined) ?? highest;
      const eligibleAt = Math.max(
        lane.blockedUntil(job.cost),
        gate.eligibleAt(lane.index, job.cost, now),
      );
      // A lane's own turn changes its order, not its place among the others.
      const rank = (fair ? lane.oldest() : undefined) ?? highest;
      if (eligibleAt > now) wakeAt = Math.min(wakeAt, eligibleAt);
      else if (best === undefined || goesFirst(rank, best.rank, fair)) {
        best = { job, rank };
      }
    }
    return { job: best?.job, wakeAt };
  }

  /** Records that `job`, still in its lane, is starting now. */
  countStart(job: Job, lane: Lane): void {
    const fair = this.#isCommonTurn;
    const inLane = stepOf(isFairStart(lane, fair));
    const inAll = stepOf(fair);
    job.turn = { inLane, inAll };
    lane.startsSinceFair += inLane;
    this.#startsSinceFair += inAll;
  }

  /** The start did not happen after all. Other jobs may have started since. */
  uncountStart(job: Job, lane: Lane): void {
    lane.startsSinceFair -= job.turn.inLane;
    this.#startsSinceFair -= job.turn.inAll;
  }

  /**
   * Whether an earlier rehearsal showed that the jobs ahead make it impossible
   * to tell. A job that came later can only add to them.
   */
  isBeyondHorizon(lane: Lane, band: number, giveUpAt: number): boolean {
    const horizon = this.#horizon;
    return (
      horizon?.lane === lane && band <= horizon.band && giveUpAt > horizon.at
    );
  }

  /** To be called when a job leaves its queue, or the gate changes. */
  forgetHorizon(): void {
    this.#horizon = undefined;
  }

  /**
   * When a new job with this band and cost would start in a lane, if every job
   * ahead of it keeps its place. Jobs that expire first are left out. May stop
   * early and return a time at or after `giveUpAt` once that is certain. For a
   * trial that is a lower bound, so is the result.
   *
   * Undefined if too many jobs are ahead to tell, or if one of them expires
   * because of a timer that is a little late, which can let others start earlier.
   */
  rehearse(
    lane: Lane,
    call: Readonly<{ band: number; cost: number }>,
    trial: GateTrial,
    rounded: RoundedRehearsal,
    now: number,
    giveUpAt: number,
  ): number | undefined {
    const heads = lane.heads();
    let turn = lane.startsSinceFair;
    let at = now;
    for (let looked = 0; looked < MOST_REHEARSED; looked++) {
      // A lower bound takes no turns: they may not come about.
      const fair = !trial.isLowerBound && isFairTurn(turn);
      const job = fair ? oldestOf(heads) : highestOf(heads, call.band);
      if (job !== undefined) heads[job.band] = job.next;
      // Nor does it count a job that may expire and leave its capacity.
      if (trial.isLowerBound && job && job.expiresAt !== Infinity) continue;
      // The costs ahead may go in another order, so room for one credit is enough.
      const needed =
        job === undefined ? call.cost : trial.isLowerBound ? 1 : job.cost;
      const startAt = Math.max(at, trial.eligibleAt(needed, at));
      if (job === undefined) return startAt;
      const { cost, expiresAt } = job;
      if (startAt >= expiresAt) {
        // Until then it held up everything behind it.
        at = Math.max(at, expiresAt);
        rounded.expire(expiresAt);
        continue;
      }
      if (startAt === Infinity || startAt >= giveUpAt) return startAt;
      at = startAt;
      turn += stepOf(fair);
      if (!trial.isLowerBound && !rounded.start(cost, expiresAt)) break;
      trial.spend(cost, startAt);
    }
    this.#horizon = { lane, band: call.band, at };
    return undefined;
  }

  get #isCommonTurn(): boolean {
    return this.#sharesLimit && isFairTurn(this.#startsSinceFair);
  }
}

const isFairTurn = (startsSince: number): boolean =>
  startsSince >= STARTS_BY_PRIORITY;

/** Whether a lane starts its oldest job next. It may take a turn early, but only one. */
const isFairStart = (lane: Lane, isCommonTurn: boolean): boolean =>
  isFairTurn(lane.startsSinceFair) ||
  (isCommonTurn && lane.startsSinceFair >= 0);

/** How a start changes a count, so that one in eight is fair in the long run. */
const stepOf = (isFair: boolean): number => (isFair ? -STARTS_BY_PRIORITY : 1);

/** A copy of a gate's state that can be spent without consequences. */
export type GateTrial = Readonly<{
  /**
   * Something that is not known here may make starts later, or let a job ahead
   * expire. Only what is certain to go first counts then.
   */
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
