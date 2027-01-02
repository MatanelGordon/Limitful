import type { Duration } from "../duration.js";
import type { Counts } from "./counts.js";
import { type LimitfulError, libraryError } from "../errors.js";
import type { ClaimDecision } from "../synchronization/types.js";
import { BANDS, type Job } from "./job.js";
import { JobList } from "./job-list.js";
import type { RoomSource } from "./mapper.js";
import { SHORTEST_DELAY } from "./synchronization/read-answer.js";

/** One bounded queue and its rules. Grouped controllers have one lane per group. */
export type LaneOptions = Readonly<{
  group?: string | undefined;
  maxQueued: number;
  /** Callers that may wait for queue room. Zero rejects at once. */
  maxWaiting: number;
  rejectsWhenFull: boolean;
  preAdmissionTimeout?: Duration | undefined;
  queueWaitTimeout?: Duration | undefined;
  executionTimeout?: Duration | undefined;
}>;

type Denial = Extract<ClaimDecision, Readonly<{ type: "denied" }>>;

/** When to ask again although no signal came, because a backend can lose one. */
const LONGEST_SILENCE = 5_000;

/** So many signals in one millisecond are followed at once although none led to a grant. */
const MANY_SIGNALS = 64;

/** Callers that wait for room, counted in the sums of the controller as well. */
class WaitingRoom extends JobList {
  readonly #counts: Counts;

  constructor(counts: Counts) {
    super();
    this.#counts = counts;
  }

  override append(job: Job): void {
    super.append(job);
    this.#counts.waiting++;
  }

  override remove(job: Job): void {
    if (job.list !== this) return;
    super.remove(job);
    this.#counts.waiting--;
  }
}

export class Lane {
  options: LaneOptions;
  readonly index: number;
  readonly waiting: JobList;
  readonly #counts: Counts;
  /** Lets gradual submitters follow the room in this queue. */
  readonly room: RoomSource = {
    hasRoom: () => this.hasRoom && this.waiting.length === 0,
    onRoom: (listener) => {
      const listeners = (this.#roomListeners ??= new Set());
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
  };
  // Most lanes never use these two, and a controller may have a lane per client.
  #roomListeners: Set<() => void> | undefined;
  #keys: Set<string> | undefined;
  /** When a synchronization scope may be asked again for a job of `#deniedCost` or more. */
  #askAgainAt = -Infinity;
  #deniedCost = 0;
  /** Signals at `#signalledAt` that came after a denial. */
  #signals = 0;
  #signalledAt = -Infinity;
  #isDenied = false;
  #queued = 0;
  /** The ones a scope is deciding on. They have a slot already, so the limit bounds them. */
  claiming = 0;
  #inFlight = 0;
  /** Starts by priority since the oldest job had its turn. Negative after a turn that came early. */
  startsSinceFair = 0;
  readonly #bands: (JobList | undefined)[] = Array.from({ length: BANDS });

  /** `counts` gets every change of `queued`, `inFlight` and `waiting`. */
  constructor(options: LaneOptions, index: number, counts: Counts) {
    this.options = options;
    this.index = index;
    this.waiting = new WaitingRoom(counts);
    this.#counts = counts;
  }

  /** Queued jobs, including the ones a scope is deciding on. */
  get queued(): number {
    return this.#queued;
  }

  set queued(queued: number) {
    this.#counts.queued += queued - this.#queued;
    this.#queued = queued;
  }

  get inFlight(): number {
    return this.#inFlight;
  }

  set inFlight(inFlight: number) {
    this.#counts.inFlight += inFlight - this.#inFlight;
    this.#inFlight = inFlight;
  }

  get hasRoom(): boolean {
    return this.queued - this.claiming < this.options.maxQueued;
  }

  /** Tells gradual submitters about room, until they have taken it. */
  offerRoom(): void {
    const listeners = this.#roomListeners;
    for (const listener of listeners ?? []) {
      if (!this.hasRoom) break;
      listeners?.delete(listener);
      listener();
    }
  }

  /** Deduplication keys of the queued jobs. */
  get keys(): Set<string> {
    return (this.#keys ??= new Set());
  }

  /** The error of a job whose key is queued already. */
  refuseDuplicate({ id, request }: Job): LimitfulError | undefined {
    const { key } = request;
    return key !== undefined && this.keys.has(key.unique)
      ? libraryError({ type: "already-queued", jobId: id, key: key.display })
      : undefined;
  }

  /** When a synchronization scope lets this lane ask for a job of this cost. */
  blockedUntil(cost: number): number {
    return cost < this.#deniedCost ? -Infinity : this.#askAgainAt;
  }

  /** Remembers a denial. A cheaper job may still be granted, so it is not held up. */
  block(cost: number, { retry }: Denial, now: number): void {
    this.#isDenied = true;
    if (this.#askAgainAt > now && cost > this.#deniedCost) return;
    this.#askAgainAt =
      now + (retry.type === "after" ? retry.delay : LONGEST_SILENCE);
    this.#deniedCost = cost;
  }

  /** Following signals has been worth it. */
  countGrant(): void {
    this.#signals = 0;
  }

  /** The scope may answer differently now. */
  unblock(now: number): void {
    // Some scopes signal after every denial. Following each of them never ends.
    if (this.#signalledAt !== now) this.#signals = 0;
    this.#signalledAt = now;
    if (this.#isDenied) this.#signals++;
    this.#isDenied = false;
    this.#askAgainAt =
      this.#signals > MANY_SIGNALS
        ? Math.min(this.#askAgainAt, now + SHORTEST_DELAY)
        : -Infinity;
  }

  append(job: Job): void {
    this.#band(job.band).append(job);
  }

  restore(job: Job): void {
    this.#band(job.band).restore(job);
  }

  /** The highest-priority job, oldest first within a priority. */
  highest(): Job | undefined {
    for (let band = BANDS - 1; band >= 0; band--) {
      const job = this.#bands[band]?.first;
      if (job !== undefined) return job;
    }
    return undefined;
  }

  oldest(): Job | undefined {
    let oldest: Job | undefined;
    for (const band of this.#bands) {
      const job = band?.first;
      if (job !== undefined && job.sequence < (oldest?.sequence ?? Infinity)) {
        oldest = job;
      }
    }
    return oldest;
  }

  /** The first job of every band. */
  heads(): (Job | undefined)[] {
    return this.#bands.map((band) => band?.first);
  }

  *jobs(): IterableIterator<Job> {
    for (let band = BANDS - 1; band >= 0; band--) {
      yield* this.#bands[band] ?? [];
    }
  }

  /** The highest cost of a job that has not started, or 0. */
  highestPendingCost(): number {
    let highest = 0;
    for (const jobs of [this.jobs(), this.waiting]) {
      for (const job of jobs) highest = Math.max(highest, job.cost);
    }
    return highest;
  }

  #band(index: number): JobList {
    return (this.#bands[index] ??= new JobList());
  }
}
