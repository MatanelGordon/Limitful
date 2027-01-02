import type { LimitfulError } from "../errors.js";
import { LimitfulException } from "../result.js";
import { perform } from "./call-context.js";
import type { Effects } from "./effects.js";
import type { Job, JobOutcome } from "./job.js";
import { JobList } from "./job-list.js";
import type { Lane } from "./lane.js";
import { threw, timedOut } from "./outcomes.js";
import type { CallIdentity, JobEventBody, Reporter } from "./reporter.js";
import type { SchedulerOptions } from "./scheduler.js";
import type { SharedSignals } from "./shared-signals.js";
import type { TimeQueue } from "./time-queue.js";
import { unfinishedWork } from "./unfinished-work.js";

type JobRunnerOptions = Pick<
  SchedulerOptions,
  "gate" | "announces" | "onOutcome"
>;

/** The parts of a scheduler that its runner works with. */
type Parts = Readonly<{
  now: () => number;
  lanes: readonly Lane[];
  timers: TimeQueue;
  effects: Effects;
  reporter: Reporter;
  signals: SharedSignals<Job>;
  /** Called during the state change in which a job gives its capacity back. */
  onFreed: (job: Job) => void;
}>;

/** What events say about a job of this lane. */
export const identityOf = (job: Job, lane: Lane): CallIdentity => ({
  id: job.id,
  name: job.request.name,
  group: lane.options.group,
});

/**
 * Runs the jobs that a scheduler lets start, until their tasks have really
 * ended, and gives every job its one outcome.
 *
 * Its methods have to be called during a state change of the scheduler.
 */
export class JobRunner {
  readonly #options: JobRunnerOptions;
  readonly #parts: Parts;
  readonly #running = new JobList();

  constructor(options: JobRunnerOptions, parts: Parts) {
    this.#options = options;
    this.#parts = parts;
  }

  /** The jobs that hold capacity, also those whose caller has gone. */
  get running(): JobList {
    return this.#running;
  }

  /**
   * Commits the start. The task is called as an effect, or a microtask after it
   * if its caller has left already. It counts as started from here on.
   */
  launch(job: Job): void {
    const { effects, reporter, timers } = this.#parts;
    const lane = this.#laneOf(job);
    const now = this.#timeOr(job.reservedAt);
    this.#options.gate.confirm(lane.index, job.cost, job.reservedAt);
    job.stage = "executing";
    job.startedAt = now;
    this.#running.append(job);
    lane.inFlight++;
    reporter.countStarted();
    const timeout = lane.options.executionTimeout;
    if (timeout !== undefined) {
      effects.attempt(() => {
        job.timer = timers.add(now + timeout, () =>
          this.stop(job, timedOut(job.id, "execution")),
        );
      });
    }
    this.#emit(job, () => ({
      type: "job-started",
      queuedForMs: now - job.submittedAt,
    }));
    if (this.#options.announces === "slots") {
      this.#reportSlot(job, "slot-acquired");
    } else if (this.#options.announces === "credits") {
      this.#emit(job, () => ({ type: "credits-spent", cost: job.cost }));
    }
    effects.push(() => job.request.enter(() => this.#invoke(job)));
    job.request.onStart?.();
  }

  /** Releases the caller and asks the task to stop. The task keeps its slot until it does. */
  stop(job: Job, error: LimitfulError, abortReason?: unknown): void {
    this.settle(job, { ok: false, error });
    this.#parts.effects.push(() =>
      job.abort(abortReason ?? new LimitfulException(error)),
    );
  }

  /** Gives the caller its outcome, exactly once, and lets go of its signal and timer. */
  settle(job: Job, outcome: JobOutcome): void {
    if (job.settled) return;
    const { effects, reporter, signals, timers } = this.#parts;
    job.settled = true;
    effects.attempt(() => timers.remove(job.timer));
    job.timer = undefined;
    signals.remove(job.request.signal, job);
    const { startedAt } = job;
    reporter.finished(
      identityOf(job, this.#laneOf(job)),
      startedAt === undefined ? 0 : this.#timeOr(startedAt) - startedAt,
      outcome,
    );
    effects.attempt(() => job.request.onSettle(outcome));
    const { onOutcome } = this.#options;
    if (startedAt !== undefined && onOutcome !== undefined) {
      effects.push(() => onOutcome(outcome));
    }
  }

  #invoke(job: Job): void {
    if (job.settled) {
      // The job ended between its turn and this call. What it spent stays spent.
      this.#finish(job, { ok: true, value: undefined });
      return;
    }
    let returned: unknown;
    try {
      returned = job.request.run({
        jobId: job.id,
        get signal() {
          return job.signal;
        },
      });
    } catch (cause) {
      this.#finish(job, threw(job, cause));
      return;
    }
    Promise.resolve(returned)
      .then((value) => job.request.interpret(value))
      .then(
        (outcome) => perform(() => this.#end(job, outcome)),
        (cause: unknown) => perform(() => this.#end(job, threw(job, cause))),
      );
  }

  /** The task has settled, but a retried function in it may have left work running. */
  #end(job: Job, outcome: JobOutcome): void {
    const work = unfinishedWork(
      outcome.ok ? outcome.value : outcome.error,
      job.usedSignal,
    );
    if (work === undefined) {
      this.#finish(job, outcome);
      return;
    }
    this.#parts.effects.change(() => this.settle(job, outcome));
    void work.then(() => perform(() => this.#finish(job, outcome)));
  }

  /** The task has really ended, so its capacity is free again. */
  #finish(job: Job, outcome: JobOutcome): void {
    const lane = this.#laneOf(job);
    this.#parts.effects.change(() => {
      this.settle(job, outcome);
      this.#running.remove(job);
      lane.inFlight--;
      this.#options.gate.release(lane.index, job.cost);
      this.#parts.onFreed(job);
      if (this.#options.announces === "slots") {
        this.#reportSlot(job, "slot-released");
      }
    });
  }

  /** The time, or `otherwise` if the clock throws. */
  #timeOr(otherwise: number): number {
    let time = otherwise;
    this.#parts.effects.attempt(() => {
      time = this.#parts.now();
    });
    return time;
  }

  #emit(job: Job, body: () => JobEventBody): void {
    this.#parts.reporter.emitFor(identityOf(job, this.#laneOf(job)), body);
  }

  #reportSlot(job: Job, type: "slot-acquired" | "slot-released"): void {
    const inFlight = this.#running.length;
    this.#emit(job, () => ({ type, inFlight }));
  }

  #laneOf(job: Job): Lane {
    return this.#parts.lanes[job.request.lane] as Lane;
  }
}
