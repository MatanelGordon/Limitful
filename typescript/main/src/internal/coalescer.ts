import type { CallOptions } from "../controller.js";
import { type LimitfulError, libraryError } from "../errors.js";
import type { Job, JobOutcome, JobRequest } from "./job.js";
import type { Scheduler } from "./scheduler.js";
import type { TimeEntry } from "./time-queue.js";

type Caller = {
  readonly id: string;
  readonly settle: (outcome: JobOutcome) => void;
  deadline: TimeEntry | undefined;
  stopListening: () => void;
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
    hooks: Required<Pick<JobRequest, "onStart" | "onSettle">>,
  ) => JobRequest;
  settle: (outcome: JobOutcome) => void;
}>;

/**
 * Lets concurrent calls with the same key share one job. Each caller keeps its
 * own id, start deadline and cancellation. The job is cancelled once nobody is
 * left waiting for it.
 */
export class Coalescer {
  readonly #jobs = new Map<string, SharedJob>();

  call(call: SharedCall): void {
    const { scheduler } = call;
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
  }

  #refusal(
    { id, lane, options, scheduler }: SharedCall,
    shared: SharedJob | undefined,
  ): LimitfulError | undefined {
    if (!scheduler.accepting) {
      return libraryError({ type: "controller-closed", jobId: id });
    }
    if (options.signal?.aborted) return cancelledBy(id, undefined);
    return shared === undefined && scheduler.isDeadlineUnreachable(lane, options)
      ? libraryError({ type: "deadline-unreachable", jobId: id })
      : undefined;
  }

  #start(call: SharedCall): void {
    const { scheduler } = call;
    const callers = new Set<Caller>();
    const job = scheduler.createJob(
      call.request({
        onStart: () => {
          for (const caller of callers) {
            scheduler.timers.remove(caller.deadline);
          }
        },
        onSettle: (outcome) => {
          this.#forget(call.key, shared);
          for (const caller of [...callers]) {
            this.#detach(shared, caller, scheduler);
            caller.settle(outcome);
          }
        },
      }),
    );
    const shared: SharedJob = { callers, job };
    this.#jobs.set(call.key, shared);
    this.#attach(shared, call);
    scheduler.submit(job);
  }

  #attach(shared: SharedJob, call: SharedCall): void {
    const { options, scheduler } = call;
    const caller: Caller = {
      id: call.id,
      settle: call.settle,
      deadline: undefined,
      stopListening: () => {},
    };
    shared.callers.add(caller);

    const { signal, startDeadline } = options;
    if (signal !== undefined) {
      const onAbort = (): void =>
        this.#leave(shared, caller, call, signal.reason);
      signal.addEventListener("abort", onAbort, { once: true });
      caller.stopListening = () =>
        signal.removeEventListener("abort", onAbort);
    }
    if (startDeadline !== undefined && shared.job.stage !== "executing") {
      caller.deadline = scheduler.timers.add(
        scheduler.now + startDeadline.duration,
        () => this.#expire(shared, caller, call),
      );
    }
  }

  #leave(
    shared: SharedJob,
    caller: Caller,
    call: SharedCall,
    reason: unknown,
  ): void {
    this.#detach(shared, caller, call.scheduler);
    caller.settle({ ok: false, error: cancelledBy(caller.id, shared.job) });
    this.#cancelIfAlone(shared, call, reason);
  }

  #expire(shared: SharedJob, caller: Caller, call: SharedCall): void {
    this.#detach(shared, caller, call.scheduler);
    const stage =
      shared.job.stage === "waiting" ? "pre-admission" : "queue-wait";
    caller.settle({
      ok: false,
      error: libraryError({ type: "timed-out", stage, jobId: caller.id }),
    });
    this.#cancelIfAlone(shared, call, undefined);
  }

  #cancelIfAlone(shared: SharedJob, call: SharedCall, reason: unknown): void {
    if (shared.callers.size > 0) return;
    this.#forget(call.key, shared);
    call.scheduler.cancel(shared.job, "caller", reason);
  }

  #detach(shared: SharedJob, caller: Caller, scheduler: Scheduler): void {
    shared.callers.delete(caller);
    scheduler.timers.remove(caller.deadline);
    caller.stopListening();
  }

  #forget(key: string, shared: SharedJob): void {
    if (this.#jobs.get(key) === shared) this.#jobs.delete(key);
  }
}

function cancelledBy(jobId: string, job: Job | undefined): LimitfulError {
  const stage =
    job === undefined || job.stage === "submitted" || job.stage === "waiting"
      ? "pre-admission"
      : job.stage === "executing"
        ? "executing"
        : "queued";
  return libraryError({ type: "cancelled", stage, reason: "caller", jobId });
}
