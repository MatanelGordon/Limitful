import type { Duration } from "../duration.js";
import { BANDS, type Job } from "./job.js";
import { JobList } from "./job-list.js";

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

export class Lane {
  options: LaneOptions;
  readonly index: number;
  readonly waiting = new JobList();
  readonly keys = new Set<string>();
  /** Callbacks that want to submit as soon as the queue has room. */
  readonly roomListeners = new Set<() => void>();
  /** A synchronization scope denied this lane until this time. */
  blockedUntil = 0;
  /** Queued jobs, including the ones a scope is deciding on. */
  queued = 0;
  inFlight = 0;
  readonly #bands: (JobList | undefined)[] = Array.from({ length: BANDS });

  constructor(options: LaneOptions, index: number) {
    this.options = options;
    this.index = index;
  }

  get hasRoom(): boolean {
    return this.queued < this.options.maxQueued;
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

  /** Costs that start before a new job in `band`. */
  *costsAhead(band: number): IterableIterator<number> {
    for (let index = BANDS - 1; index >= band; index--) {
      for (const job of this.#bands[index] ?? []) yield job.cost;
    }
  }

  #band(index: number): JobList {
    return (this.#bands[index] ??= new JobList());
  }
}
