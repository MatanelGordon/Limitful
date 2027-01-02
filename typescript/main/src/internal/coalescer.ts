import type { CallOptions } from "../controller.js";
import { type LimitfulError, libraryError } from "../errors.js";
import type { Job, JobOutcome, JobRequest } from "./job.js";
import { cancelled, timedOut, waitingStageOf } from "./outcomes.js";
import type { Scheduler } from "./scheduler.js";
import { SharedSignals } from "./shared-signals.js";
import type { TimeEntry } from "./time-queue.js";

type Caller = {
  readonly id: string;
  readonly signal: AbortSignal | undefined;
  readonly settle: (outcome: JobOutcome) => void;
  /** Stops waiting because its signal aborted. */
  readonly leave: (reason: unknown) => void;
  readonly onStart: (() => void) | undefined;
  deadline: TimeEntry | undefined;
};

type SharedJob = { readonly callers: Set<Caller>; readonly job: Job };

/** One call that wants to share a job. */
export type SharedCall = Readonly<{
  key: string;
  id: string;
  name?: string | undefined;
  group?: string | undefined;
  lane: number;
  options: CallOptions;
  scheduler: Scheduler;
  /** Builds the job, if this call turns out to be the first with its key. */
  request: (
    hooks: Required<
      Pick<JobRequest, "isAborted" | "expiresAt" | "onStart" | "onSettle">
    >,
  ) => JobRequest;
  /** Called once this call occupies no queue position. */
  onLeftQueue?: (() => void) | undefined;
  /** Called when the shared job starts, or at once if it runs already. */
  onStart?: (() => void) | undefined;
  settle: (outcome: JobOutcome) => void;
}>;

/**
 * Lets concurrent calls with the same key share one job. Each caller keeps its
 * own id, start deadline and cancellation. The job is cancelled once nobody is
 * left waiting for it.
 */
export class Coalescer {
  readonly #jobs = new Map<string, SharedJob>();
  readonly #signals = new SharedSignals<Caller>((callers, reason) => {
    for (const caller of callers) caller.leave(reason);
  });

  call(call: SharedCall): void {
    const { scheduler } = call;
    scheduler.refresh();
    const shared = this.#jobs.get(call.key);
    const refusal = this.#refusal(call, shared);
    if (refusal !== undefined) {
      scheduler.report(call, refusal);
      call.settle({ ok: false, error: refusal });
      return;
    }
    if (shared === undefined) {
      this.#start(call);
      return;
    }
    this.#attach(shared, call);
    scheduler.announce({ ...call, id: shared.job.id }, () => ({
      type: "call-coalesced",
      callId: call.id,
    }));
    call.onLeftQueue?.();
    if (shared.job.stage === "executing") call.onStart?.();
  }

  #refusal(
    { id, lane, options, scheduler }: SharedCall,
    shared: SharedJob | undefined,
  ): LimitfulError | undefined {
    if (!scheduler.accepting) {
      return libraryError({ type: "controller-closed", jobId: id });
    }
    if (options.signal?.aborted) return cancelledBy(id, undefined);
    return shared === undefined &&
      scheduler.isDeadlineUnreachable(lane, options)
      ? libraryError({ type: "deadline-unreachable", jobId: id })
      : undefined;
  }

  #start(call: SharedCall): void {
    const { scheduler } = call;
    const callers = new Set<Caller>();
    const job = scheduler.createJob(
      call.request({
        isAborted: () => everyCallerAborted(callers),
        expiresAt: () => lastDeadlineOf(callers),
        onStart: () => {
          call.onLeftQueue?.();
          for (const caller of callers) {
            scheduler.timers.remove(caller.deadline);
            caller.onStart?.();
          }
        },
        onSettle: (outcome) => {
          this.#forget(call.key, shared);
          // First, because removing a timer may read the clock, which may throw.
          for (const caller of callers) caller.settle(outcome);
          for (const caller of callers) {
            this.#detach(shared, caller, scheduler);
          }
        },
      }),
    );
    const shared: SharedJob = { callers, job };
    const submittedAt = scheduler.now;
    this.#jobs.set(call.key, shared);
    const caller = this.#listen(shared, call);
    try {
      scheduler.submit(job);
    } catch (error) {
      // Only a broken clock throws here. Nobody may wait for a job that is not queued.
      if (job.stage === "submitted") this.#forget(call.key, shared);
      throw error;
    }
    // Only now is it known whether the job has to wait at all.
    if (callers.has(caller)) this.#limitWait(shared, caller, call, submittedAt);
  }

  #attach(shared: SharedJob, call: SharedCall): void {
    const caller = this.#listen(shared, call);
    this.#limitWait(shared, caller, call, call.scheduler.now);
  }

  #listen(shared: SharedJob, call: SharedCall): Caller {
    const { signal } = call.options;
    const caller: Caller = {
      id: call.id,
      signal,
      settle: call.settle,
      leave: (reason) => this.#leave(shared, caller, call, reason),
      onStart: call.onStart,
      deadline: undefined,
    };
    shared.callers.add(caller);
    this.#signals.add(signal, caller);
    return caller;
  }

  #limitWait(
    shared: SharedJob,
    caller: Caller,
    { key, options, scheduler }: SharedCall,
    from: number,
  ): void {
    const { startDeadline } = options;
    if (startDeadline === undefined || shared.job.stage === "executing") return;
    caller.deadline = scheduler.timers.add(
      from + startDeadline.duration,
      () => {
        this.#detach(shared, caller, scheduler);
        const stage = waitingStageOf(shared.job);
        caller.settle({ ok: false, error: timedOut(caller.id, stage) });
        if (shared.callers.size > 0) return;
        this.#forget(key, shared);
        scheduler.expire(shared.job);
      },
    );
  }

  #leave(
    shared: SharedJob,
    caller: Caller,
    call: SharedCall,
    reason: unknown,
  ): void {
    this.#detach(shared, caller, call.scheduler);
    caller.settle({ ok: false, error: cancelledBy(caller.id, shared.job) });
    if (shared.callers.size > 0) return;
    this.#forget(call.key, shared);
    call.scheduler.cancel(shared.job, "caller", reason);
  }

  #detach(shared: SharedJob, caller: Caller, scheduler: Scheduler): void {
    shared.callers.delete(caller);
    scheduler.timers.remove(caller.deadline);
    this.#signals.remove(caller.signal, caller);
  }

  #forget(key: string, shared: SharedJob): void {
    if (this.#jobs.get(key) === shared) this.#jobs.delete(key);
  }
}

function everyCallerAborted(callers: ReadonlySet<Caller>): boolean {
  for (const { signal } of callers) if (!signal?.aborted) return false;
  return true;
}

/** The job goes on until its last caller leaves. */
function lastDeadlineOf(callers: ReadonlySet<Caller>): number {
  let last = -Infinity;
  for (const { deadline } of callers) {
    last = Math.max(last, deadline?.at ?? Infinity);
  }
  return last;
}

function cancelledBy(jobId: string, job: Job | undefined): LimitfulError {
  const stage =
    job === undefined || job.stage === "submitted" || job.stage === "waiting"
      ? "pre-admission"
      : job.stage === "executing"
        ? "executing"
        : "queued";
  return cancelled(jobId, stage, "caller");
}
