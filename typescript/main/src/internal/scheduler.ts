import type { Clock } from "../clock.js";
import type {
  CloseOptions,
  ControllerSnapshot,
  ControllerState,
  StartDeadline,
  StartEstimate,
} from "../controller.js";
import type { Duration } from "../duration.js";
import type { ClaimDecision } from "../synchronization/types.js";
import {
  type CancellationReason,
  type CloseError,
  type LimitfulError,
  libraryError,
} from "../errors.js";
import {
  deferResult,
  LimitfulException,
  type LimitfulPromise,
  succeed,
} from "../result.js";
import { type ClaimSource, requestClaim, returnClaim } from "./claims.js";
import { readCloseMode, waitUnlessAborted } from "./closing.js";
import { Effects } from "./effects.js";
import type { EventHub } from "./event-hub.js";
import type { Gate } from "./gate.js";
import {
  bandOf,
  type CallError,
  Job,
  type JobOutcome,
  type JobRequest,
} from "./job.js";
import { Lane, type LaneOptions } from "./lane.js";
import type { RoomSource } from "./mapper.js";
import { cancelled, threw, timedOut, waitingStageOf } from "./outcomes.js";
import {
  type CallIdentity,
  type EventBody,
  type JobEventBody,
  Reporter,
} from "./reporter.js";
import { StartOrder } from "./start-order.js";
import { type TimeEntry, TimeQueue } from "./time-queue.js";

// Shared by all schedulers, so that age can be compared between them.
let lastSequence = 0;

export type SchedulerOptions = Readonly<{
  controllerId: string;
  clock: Clock;
  gate: Gate;
  lanes: readonly LaneOptions[];
  events: EventHub<Readonly<{ type: string }>>;
  gracefulShutdownPeriod?: Duration | undefined;
  claims?: ClaimSource | undefined;
  /** What each start and end is announced as, next to the common events. */
  announces?: "slots" | "credits" | undefined;
  /** Starts committed before control returns to the event loop. Defaults to no limit. */
  dispatchBatch?: number;
  /** Receives the outcome of every job that started. */
  onOutcome?: ((outcome: JobOutcome) => void) | undefined;
}>;

/**
 * The bounded queue and state machine behind every controller.
 *
 * State changes are synchronous and finish before any outside code runs. Tasks
 * and event listeners run afterwards, as effects in commit order. They may call
 * back into the scheduler. So may the group and key selectors of `map` items,
 * which are the one kind of outside code that runs during a change.
 */
export class Scheduler {
  readonly lanes: readonly Lane[];
  /** Due times of this controller. All of them share one clock timer. */
  readonly timers: TimeQueue;
  readonly #options: SchedulerOptions;
  readonly #effects = new Effects();
  readonly #order = new StartOrder();
  readonly #running = new Set<Job>();
  readonly #reporter: Reporter;
  readonly #closed = deferResult<void, never>();
  readonly #closingListeners = new Set<() => void>();
  readonly #stopListening: (() => void) | undefined;
  #state: ControllerState = "running";
  #pumping = false;
  #drainScheduled = false;
  /** Something ended since queued jobs were last looked at. */
  #isStale = false;
  /** Waits for other work on the event loop before starting more. */
  #yielding = false;
  /** Jobs a synchronization scope is deciding on, also if their caller has left. */
  readonly #claiming = new Set<Job>();
  readonly #stopClaims = new AbortController();
  #pendingReleases = 0;
  #wakeUp: TimeEntry | undefined;

  constructor(options: SchedulerOptions) {
    this.#options = options;
    this.#reporter = new Reporter(
      options.controllerId,
      () => options.clock.now(),
      options.events,
      this.#effects,
    );
    this.lanes = options.lanes.map((lane, index) => new Lane(lane, index));
    this.timers = new TimeQueue(options.clock, () => this.wake());
    this.#stopListening = options.claims?.scope.onCapacity(() =>
      this.#change(() => this.#unblockLanes()),
    );
  }

  get accepting(): boolean {
    return this.#state === "running";
  }

  get inFlight(): number {
    return this.#running.size;
  }

  get now(): number {
    return this.#options.clock.now();
  }

  /** Lets gradual submitters follow the room in one queue. */
  roomIn(laneIndex: number): RoomSource {
    const lane = this.#lane(laneIndex);
    return {
      hasRoom: () => lane.hasRoom && lane.waiting.length === 0,
      onRoom: (listener) => {
        lane.roomListeners.add(listener);
        return () => lane.roomListeners.delete(listener);
      },
    };
  }

  /** Calls `listener` once, when closing begins. Returns an unsubscribe function. */
  onClosing(listener: () => void): () => void {
    this.#closingListeners.add(listener);
    return () => this.#closingListeners.delete(listener);
  }

  /** Re-examines the queue after something outside the scheduler changed. */
  wake(): void {
    this.#effects.change(() => this.#pump());
  }

  /** Changes something the scheduler depends on, such as its gate, and announces it. */
  reconfigure(apply: () => void, event: () => EventBody): void {
    this.#change(() => {
      apply();
      this.#reporter.emit(event);
    });
  }

  /** Changes the queue bound. Jobs already queued stay, even beyond a lower bound. */
  setMaxQueued(laneIndex: number, maxQueued: number): void {
    const lane = this.#lane(laneIndex);
    lane.options = { ...lane.options, maxQueued };
  }

  /** The highest cost of a job in this lane that has not started, or 0. */
  highestPendingCost(laneIndex: number): number {
    return this.#lane(laneIndex).highestPendingCost();
  }

  /** Lets queued jobs take capacity that has just been freed. */
  refresh(): void {
    if (this.#isStale) this.wake();
  }

  /** Gives a call its place in line. It is not known to the queue until `submit`. */
  createJob(request: JobRequest): Job {
    return new Job(request, ++lastSequence, this.now);
  }

  submit(job: Job): void {
    this.#effects.change(() => {
      // A slot may be free already, with queued jobs about to take it.
      this.refresh();
      if (job.settled) return;
      this.#admit(job, this.#laneOf(job));
    });
  }

  #admit(job: Job, lane: Lane): void {
    const refusal = this.#refusal(job, lane);
    if (refusal !== undefined) {
      this.#settle(job, { ok: false, error: refusal });
      return;
    }
    this.#listenForAbort(job);
    if (this.#options.claims === undefined && this.#canStart(lane, job.cost)) {
      this.#reporter.countAccepted();
      this.#reserve(job, lane, this.now);
      this.#launch(job);
    } else if (lane.hasRoom) {
      this.#enqueue(job, lane);
      this.#pump();
    } else {
      job.stage = "waiting";
      lane.waiting.append(job);
      this.#armPendingTimer(job, lane.options.preAdmissionTimeout);
    }
  }

  /** Counts and announces a call that ended before it became a job. */
  report(call: CallIdentity, error: CallError): void {
    this.#effects.change(() =>
      this.#reporter.finished(call, 0, { ok: false, error }),
    );
  }

  /** Emits an event without looking at the queue again. */
  emit(event: () => EventBody): void {
    this.#effects.change(() => this.#reporter.emit(event));
  }

  /** Emits an event about a call, in order with the other events. */
  announce(call: CallIdentity, body: () => JobEventBody): void {
    this.#effects.change(() => this.#reporter.emitFor(call, body));
  }

  /** Stops waiting for a job. Running work keeps its place until it really ends. */
  cancel(job: Job, reason: CancellationReason, abortReason?: unknown): void {
    if (job.settled) return;
    this.#effects.change(() => {
      this.#cancel(job, reason, abortReason);
      // One signal often cancels many jobs. None of them may start in between.
      this.#scheduleDrain();
    });
  }

  /** Ends a job that has not started because its time to do so is over. */
  expire(job: Job): void {
    if (job.settled) return;
    this.#effects.change(() =>
      this.#abandon(job, timedOut(job.id, waitingStageOf(job))),
    );
  }

  /** Why a call with this deadline cannot be accepted, if that is certain. */
  isDeadlineUnreachable(
    laneIndex: number,
    call: Readonly<{
      priority?: number | undefined;
      cost?: number | undefined;
      startDeadline?: StartDeadline | undefined;
    }>,
  ): boolean {
    if (call.startDeadline === undefined) return false;
    const lane = this.#lane(laneIndex);
    const cost = call.cost ?? 1;
    if (this.#canStart(lane, cost)) return false;
    const now = this.now;
    const deadlineAt = now + call.startDeadline.duration;
    if (deadlineAt <= now) return true;
    const band = bandOf(call.priority);
    const startAt = this.#projectStart(lane, band, cost, deadlineAt);
    // Infinity means that something other than time decides, such as `adjustQuota`.
    return (
      startAt !== undefined && Number.isFinite(startAt) && startAt >= deadlineAt
    );
  }

  canStartNow(laneIndex: number, cost = 1): boolean {
    return this.#canStart(this.#lane(laneIndex), cost);
  }

  estimateStart(
    laneIndex: number,
    call: Readonly<{
      priority?: number | undefined;
      cost?: number | undefined;
    }>,
  ): StartEstimate {
    const lane = this.#lane(laneIndex);
    const cost = call.cost ?? 1;
    if (this.#canStart(lane, cost)) return { type: "now" };
    if (!this.accepting) return { type: "unknown" };
    const startAt = this.#projectStart(lane, bandOf(call.priority), cost);
    return startAt === undefined || !Number.isFinite(startAt)
      ? { type: "unknown" }
      : {
          type: "at",
          startsIn: Math.max(0, startAt - this.now) as Duration,
          basis: "computed",
        };
  }

  snapshot(): ControllerSnapshot {
    let queued = 0;
    let waitingForQueue = 0;
    for (const lane of this.lanes) {
      queued += lane.queued;
      waitingForQueue += lane.waiting.length;
    }
    return {
      state: this.#state,
      inFlight: this.#running.size,
      queued,
      waitingForQueue,
      totals: this.#reporter.totals(),
      synchronization: this.#options.claims?.scope.snapshot() ?? {
        type: "none",
      },
    };
  }

  close(options: CloseOptions = {}): LimitfulPromise<void, CloseError> {
    const mode = readCloseMode(options);
    this.#change(() => {
      if (this.#state === "running") this.#beginClose(mode);
      else if (this.#state === "draining" && mode === "cancel-pending") {
        this.#escalate();
      }
    });
    return waitUnlessAborted(this.#closed.promise, options.signal);
  }

  /** Applies a state change, then starts whatever it made possible. */
  #change(apply: () => void): void {
    this.#effects.change(() => {
      apply();
      this.#pump();
    });
  }

  #refusal(job: Job, lane: Lane): LimitfulError | undefined {
    const { request } = job;
    const jobId = job.id;
    if (!this.accepting) {
      return libraryError({ type: "controller-closed", jobId });
    }
    if (request.signal?.aborted) {
      return cancelled(jobId, "pre-admission", "caller");
    }
    if (request.key !== undefined && lane.keys.has(request.key.unique)) {
      const { display: key } = request.key;
      return libraryError({ type: "already-queued", jobId, key });
    }
    if (this.isDeadlineUnreachable(lane.index, request)) {
      return libraryError({ type: "deadline-unreachable", jobId });
    }
    if (lane.hasRoom || this.#canStart(lane, job.cost)) return undefined;
    if (lane.options.rejectsWhenFull) {
      return libraryError({ type: "queue-full", jobId });
    }
    return lane.waiting.length >= lane.options.maxWaiting
      ? libraryError({ type: "waiting-room-full", jobId })
      : undefined;
  }

  /** True only when nothing that was here first could still want the capacity. */
  #canStart(lane: Lane, cost: number): boolean {
    const now = this.now;
    return (
      this.accepting &&
      !this.#pumping &&
      lane.queued === 0 &&
      lane.waiting.length === 0 &&
      !this.#yielding &&
      lane.blockedUntil <= now &&
      this.#options.gate.eligibleAt(lane.index, cost, now) <= now &&
      // Jobs of other lanes may be about to take the capacity that just freed.
      (!this.#isStale ||
        this.#order.next(this.lanes, this.#options.gate, now).job === undefined)
    );
  }

  #projectStart(
    lane: Lane,
    band: number,
    cost: number,
    giveUpAt = Infinity,
  ): number | undefined {
    if (this.#options.claims !== undefined) return undefined;
    // A call without a place in the queue has no place to count from.
    if (!lane.hasRoom || lane.waiting.length > 0) return undefined;
    const now = this.now;
    // Only the ceiling makes it certain that a deadline cannot be met.
    const trial = this.#options.gate.trial?.(now, giveUpAt < Infinity);
    return trial === undefined
      ? undefined
      : this.#order.rehearse(lane, { band, cost }, trial, now, giveUpAt);
  }

  #enqueue(job: Job, lane: Lane): void {
    job.stage = "queued";
    this.#reporter.countAccepted();
    lane.queued++;
    lane.append(job);
    if (job.request.key !== undefined) lane.keys.add(job.request.key.unique);
    this.#armPendingTimer(job, lane.options.queueWaitTimeout);
    this.#emitJob(job, () => ({ type: "job-queued", queueDepth: lane.queued }));
  }

  #pump(): void {
    if (this.#pumping) return;
    this.#pumping = true;
    this.#isStale = false;
    let wakeAt: number;
    try {
      wakeAt = this.#startEligible();
    } finally {
      // A clock that throws once must not stop the controller for good.
      this.#pumping = false;
    }
    this.#wakeAt(wakeAt);
    this.#finishClosing();
  }

  /** Starts every job that may start, and returns when the next one could. */
  #startEligible(): number {
    let budget = this.#options.dispatchBatch ?? Infinity;
    for (;;) {
      // A late timer must not let an expired job start.
      this.timers.runDue();
      this.#admitWaiting();
      if (this.#yielding) return Infinity;
      const now = this.now;
      const next = this.#order.next(this.lanes, this.#options.gate, now);
      if (next.job === undefined) return next.wakeAt;
      if (next.job.isAborted) {
        this.#cancel(next.job, "caller");
        continue;
      }
      if (budget-- <= 0) {
        // Its own clock timer: an entry in `timers` would be due at the next pump.
        this.#yielding = true;
        this.#options.clock.setTimer(() => {
          this.#yielding = false;
          this.wake();
        }, 0);
        return Infinity;
      }
      this.#start(next.job, now);
    }
  }

  #start(job: Job, now: number): void {
    const lane = this.#laneOf(job);
    this.#order.countStart(job, this.lanes);
    job.list?.remove(job);
    if (this.#options.claims !== undefined) {
      this.#claim(job, lane);
      return;
    }
    this.#reserve(job, lane, now);
    this.#leaveQueue(job, lane);
    this.#launch(job);
  }

  #reserve(job: Job, lane: Lane, now: number): void {
    job.reservedAt = now;
    this.#options.gate.reserve(lane.index, job.cost, now);
  }

  #rollBack(job: Job, lane: Lane): void {
    this.#options.gate.rollback(lane.index, job.cost, job.reservedAt);
  }

  /** Keeps one timer entry for the earliest time a queued job could start. */
  #wakeAt(at: number): void {
    if (this.#wakeUp?.at === at) return;
    this.timers.remove(this.#wakeUp);
    this.#wakeUp = undefined;
    if (!Number.isFinite(at)) return;
    this.#wakeUp = this.timers.add(at, () => {
      this.#wakeUp = undefined;
    });
    const waitMs = at - this.now;
    if (waitMs > 0 && this.#options.announces === "credits") {
      this.#reporter.emit(() => ({ type: "eligibility-delayed", waitMs }));
    }
  }

  /** Commits the start. The task itself runs as an effect. */
  #launch(job: Job): void {
    const lane = this.#laneOf(job);
    const now = this.now;
    this.#options.gate.confirm(lane.index, job.cost);
    job.stage = "executing";
    job.startedAt = now;
    this.#running.add(job);
    lane.inFlight++;
    this.#reporter.countStarted();
    const timeout = lane.options.executionTimeout;
    if (timeout !== undefined) {
      job.timer = this.timers.add(now + timeout, () =>
        this.#stopExecuting(job, timedOut(job.id, "execution")),
      );
    }
    this.#emitJob(job, () => ({
      type: "job-started",
      queuedForMs: now - job.submittedAt,
    }));
    if (this.#options.announces === "slots") {
      this.#reportSlot(job, "slot-acquired");
    } else if (this.#options.announces === "credits") {
      this.#emitJob(job, () => ({ type: "credits-spent", cost: job.cost }));
    }
    this.#effects.push(() => this.#invoke(job));
    job.request.onStart?.();
  }

  #invoke(job: Job): void {
    if (job.settled) {
      // An event listener cancelled the job before its task was called.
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
        (outcome) => this.#finish(job, outcome),
        (cause: unknown) => this.#finish(job, threw(job, cause)),
      );
  }

  /** The task has really ended, so its capacity is free again. */
  #finish(job: Job, outcome: JobOutcome): void {
    const lane = this.#laneOf(job);
    this.#effects.change(() => {
      this.#settle(job, outcome);
      this.#running.delete(job);
      lane.inFlight--;
      this.#options.gate.release(lane.index, job.cost);
      if (this.#options.claims?.heldWhileRunning) this.#returnClaim(job);
      if (this.#options.announces === "slots") {
        this.#reportSlot(job, "slot-released");
      }
      this.#scheduleDrain();
    });
  }

  /** Gives the caller its outcome, exactly once, and lets go of its signal and timer. */
  #settle(job: Job, outcome: JobOutcome): void {
    if (job.settled) return;
    job.settled = true;
    this.timers.remove(job.timer);
    job.timer = undefined;
    if (job.onAbort !== undefined) {
      job.request.signal?.removeEventListener("abort", job.onAbort);
      job.onAbort = undefined;
    }
    const { startedAt } = job;
    this.#reporter.finished(
      this.#identify(job),
      startedAt === undefined ? 0 : this.now - startedAt,
      outcome,
    );
    job.request.onSettle(outcome);
    const { onOutcome } = this.#options;
    if (startedAt !== undefined && onOutcome !== undefined) {
      this.#effects.push(() => onOutcome(outcome));
    }
  }

  #cancel(job: Job, reason: CancellationReason, abortReason?: unknown): void {
    if (job.stage === "executing") {
      const error = cancelled(job.id, "executing", reason);
      this.#stopExecuting(job, error, abortReason);
      return;
    }
    const stage = job.stage === "waiting" ? "pre-admission" : "queued";
    this.#abandon(job, cancelled(job.id, stage, reason));
  }

  /** Releases the caller and asks the task to stop. The task keeps its slot until it does. */
  #stopExecuting(job: Job, error: LimitfulError, abortReason?: unknown): void {
    this.#settle(job, { ok: false, error });
    this.#effects.push(() =>
      job.abort(abortReason ?? new LimitfulException(error)),
    );
  }

  /** Ends a job that has not started. It can never start afterwards. */
  #abandon(job: Job, error: LimitfulError): void {
    job.list?.remove(job);
    if (job.stage === "queued" || job.stage === "claiming") {
      this.#leaveQueue(job, this.#laneOf(job));
    }
    this.#settle(job, { ok: false, error });
  }

  #leaveQueue(job: Job, lane: Lane): void {
    lane.queued--;
    if (job.request.key !== undefined) lane.keys.delete(job.request.key.unique);
    this.timers.remove(job.timer);
    job.timer = undefined;
  }

  #listenForAbort(job: Job): void {
    const { signal } = job.request;
    if (signal === undefined) return;
    job.onAbort = () => this.cancel(job, "caller", signal.reason);
    signal.addEventListener("abort", job.onAbort, { once: true });
  }

  /** Ends the current waiting stage at its own timeout or the start deadline. */
  #armPendingTimer(job: Job, stageTimeout: Duration | undefined): void {
    this.timers.remove(job.timer);
    const at = Math.min(this.now + (stageTimeout ?? Infinity), job.deadlineAt);
    if (!Number.isFinite(at)) return;
    job.timer = this.timers.add(at, () => this.expire(job));
  }

  /** Moves waiting callers, then gradual submitters, into free queue positions. */
  #admitWaiting(): void {
    for (const lane of this.lanes) {
      while (lane.hasRoom && lane.waiting.first !== undefined) {
        const job = lane.waiting.first;
        lane.waiting.remove(job);
        this.timers.remove(job.timer);
        job.timer = undefined;
        const key = job.request.key;
        if (key !== undefined && lane.keys.has(key.unique)) {
          const error = libraryError({
            type: "already-queued",
            jobId: job.id,
            key: key.display,
          });
          this.#settle(job, { ok: false, error });
        } else {
          this.#enqueue(job, lane);
        }
      }
      for (const listener of lane.roomListeners) {
        if (!lane.hasRoom) break;
        lane.roomListeners.delete(listener);
        listener();
      }
    }
  }

  #claim(job: Job, lane: Lane): void {
    const claims = this.#options.claims as ClaimSource;
    job.stage = "claiming";
    this.#reserve(job, lane, this.now);
    this.#claiming.add(job);
    const attempt = ++job.claimAttempts;
    const request = claims.describe(
      { id: job.id, cost: job.cost, attempt },
      lane.index,
    );
    const { signal } = this.#stopClaims;
    // A cancelled job still waits for its answer: a grant has to be given back.
    void requestClaim(claims, request, signal, (operation, error) =>
      this.#reportClaimFailure(operation, error),
    ).then((decision) =>
      this.#change(() => this.#settleClaim(job, lane, decision)),
    );
  }

  #settleClaim(job: Job, lane: Lane, decision: ClaimDecision): void {
    this.#claiming.delete(job);
    if (decision.type === "denied") {
      this.#rollBack(job, lane);
      lane.blockedUntil =
        decision.retry.type === "after"
          ? this.now + decision.retry.delay
          : Infinity;
      if (!job.settled) {
        job.stage = "queued";
        lane.restore(job);
      }
    } else {
      job.claim = decision.claim;
      if (job.settled) {
        this.#rollBack(job, lane);
        this.#returnClaim(job);
      } else {
        this.#leaveQueue(job, lane);
        this.#launch(job);
      }
    }
  }

  #returnClaim(job: Job): void {
    const claims = this.#options.claims;
    const claim = job.claim;
    if (claims === undefined || claim === undefined) return;
    job.claim = undefined;
    this.#unblockLanes();
    this.#pendingReleases++;
    void returnClaim(claims, claim, (operation, error) =>
      this.#reportClaimFailure(operation, error),
    ).then(() => {
      this.#pendingReleases--;
      this.wake();
    });
  }

  #unblockLanes(): void {
    for (const lane of this.lanes) lane.blockedUntil = -Infinity;
  }

  #reportClaimFailure(operation: "claim" | "release", error: unknown): void {
    this.#effects.change(() =>
      this.#reporter.emit(() => ({
        type: "synchronization-failed",
        operation,
        error,
      })),
    );
  }

  #beginClose(mode: "drain" | "cancel-pending"): void {
    this.#enter(mode === "drain" ? "draining" : "cancelling");
    for (const lane of this.lanes) {
      for (const job of lane.waiting) this.#cancel(job, "shutdown");
    }
    for (const listener of this.#closingListeners) listener();
    this.#closingListeners.clear();
    if (mode === "cancel-pending") this.#cancelQueued();
    const period = this.#options.gracefulShutdownPeriod;
    if (period !== undefined) {
      this.timers.add(this.now + period, () => {
        if (this.#state === "draining") {
          this.#enter("cancelling");
          this.#cancelQueued();
        }
        this.#stopRunning();
      });
    } else if (mode === "cancel-pending") {
      this.#stopRunning();
    }
  }

  #escalate(): void {
    this.#enter("cancelling");
    this.#cancelQueued();
    // With a period, the one that started with the drain keeps counting.
    if (this.#options.gracefulShutdownPeriod === undefined) this.#stopRunning();
  }

  #cancelQueued(): void {
    for (const lane of this.lanes) {
      for (const job of lane.jobs()) this.#cancel(job, "shutdown");
    }
    for (const job of this.#claiming) {
      if (!job.settled) this.#cancel(job, "shutdown");
    }
    this.#stopClaims.abort();
  }

  #stopRunning(): void {
    for (const job of this.#running) {
      if (!job.settled) this.#cancel(job, "shutdown");
    }
  }

  #finishClosing(): void {
    if (
      (this.#state !== "draining" && this.#state !== "cancelling") ||
      this.#running.size > 0 ||
      this.#claiming.size > 0 ||
      this.#pendingReleases > 0 ||
      this.lanes.some((lane) => lane.queued > 0)
    ) {
      return;
    }
    this.#stopListening?.();
    this.timers.clear();
    this.#enter("closed");
    this.#closed.settle(succeed(undefined));
  }

  #enter(to: ControllerState): void {
    const from = this.#state;
    this.#state = to;
    this.#reporter.emit(() => ({ type: "controller-state-changed", from, to }));
  }

  #scheduleDrain(): void {
    this.#isStale = true;
    if (this.#drainScheduled) return;
    this.#drainScheduled = true;
    queueMicrotask(() => {
      this.#drainScheduled = false;
      this.wake();
    });
  }

  #emitJob(job: Job, body: () => JobEventBody): void {
    this.#reporter.emitFor(this.#identify(job), body);
  }

  #reportSlot(job: Job, type: "slot-acquired" | "slot-released"): void {
    const inFlight = this.#running.size;
    this.#emitJob(job, () => ({ type, inFlight }));
  }

  #identify(job: Job): CallIdentity {
    return {
      id: job.id,
      name: job.request.name,
      group: this.#laneOf(job).options.group,
    };
  }

  #laneOf(job: Job): Lane {
    return this.#lane(job.request.lane);
  }

  #lane(index: number): Lane {
    return this.lanes[index] as Lane;
  }
}
