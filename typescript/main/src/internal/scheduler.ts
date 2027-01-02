import type { Clock, ClockTimer } from "../clock.js";
import type {
  CloseOptions,
  ControllerSnapshot,
  ControllerState,
  StartEstimate,
} from "../controller.js";
import type { Duration } from "../duration.js";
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
import { cancelled, threw, timedOut, waitingStageOf } from "./outcomes.js";
import {
  type CallIdentity,
  type EventBody,
  type JobEventBody,
  Reporter,
} from "./reporter.js";
import { SharedSignals } from "./shared-signals.js";
import { StartOrder } from "./start-order.js";
import {
  ClaimDesk,
  type ClaimSource,
  type Permission,
} from "./synchronization/claim-desk.js";
import { type TimeEntry, TimeQueue } from "./time-queue.js";
import { unfinishedWork } from "./unfinished-work.js";

// Shared by all schedulers, so that age can be compared between them.
let lastSequence = 0;

export type SchedulerOptions = Readonly<{
  controllerId: string;
  clock: Clock;
  gate: Gate;
  lanes: readonly LaneOptions[];
  events: EventHub<Readonly<{ type: string }>>;
  /** Given to schedulers whose events and tasks must keep one common order. */
  effects?: Effects | undefined;
  gracefulShutdownPeriod?: Duration | undefined;
  claims?: ClaimSource | undefined;
  /** What each start and end is announced as, next to the common events. */
  announces?: "slots" | "credits" | undefined;
  /** Starts committed before control returns to the event loop. Defaults to no limit. */
  dispatchBatch?: number;
  /** Receives the outcome of every job that started. */
  onOutcome?: ((outcome: JobOutcome) => void) | undefined;
  /** Called during a state change: for a job that has to wait, and when the last work has ended. */
  onQueued?: (() => void) | undefined;
  onIdle?: (() => void) | undefined;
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
  readonly #effects: Effects;
  readonly #order = new StartOrder();
  readonly #running = new Set<Job>();
  readonly #reporter: Reporter;
  readonly #closed = deferResult<void, never>();
  readonly #closingListeners = new Set<() => void>();
  readonly #signals = new SharedSignals<Job>((jobs, reason) =>
    this.#effects.change(() => {
      for (const job of jobs) {
        if (!job.settled) this.#cancel(job, "caller", reason);
      }
      this.#scheduleDrain();
    }),
  );
  /** Asks a synchronization scope before every start. */
  readonly #claims: ClaimDesk | undefined;
  #state: ControllerState = "running";
  #pumping = false;
  #drainScheduled = false;
  /** Something ended since queued jobs were last looked at. */
  #isStale = false;
  /** A job was let in since `onIdle` was last called. */
  #hasWorked = false;
  /** Set while other work on the event loop goes first, before more jobs start. */
  #pause: ClockTimer | undefined;
  #wakeUp: TimeEntry | undefined;

  constructor(options: SchedulerOptions) {
    this.#options = options;
    this.#effects = options.effects ?? new Effects();
    this.#reporter = new Reporter(
      options.controllerId,
      () => options.clock.now(),
      options.events,
      this.#effects,
    );
    this.lanes = options.lanes.map((lane, index) => new Lane(lane, index));
    this.timers = new TimeQueue(options.clock, () => this.wake());
    this.#claims =
      options.claims &&
      new ClaimDesk(options.claims, this.#effects, {
        onCapacity: () => this.#change(() => this.#unblockLanes()),
        onAnswer: () => this.wake(),
        announce: (body) =>
          this.#effects.change(() => this.#reporter.emit(() => body)),
      });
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

  /** Nothing is queued, waiting or running, and no scope owes an answer. */
  get isIdle(): boolean {
    return !this.#hasJobs && !this.#claims?.isBusy;
  }

  get #hasJobs(): boolean {
    return (
      this.#running.size > 0 ||
      this.lanes.some((it) => it.queued > 0 || it.waiting.length > 0)
    );
  }

  /** When the local share of a scope is as good as a new one. */
  shareFreshAt(now: number): number {
    return this.#claims?.freshAt(now) ?? -Infinity;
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
      this.#claims?.forgetRule();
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
    return Math.max(
      this.#lane(laneIndex).highestPendingCost(),
      this.#claims?.highestPendingCost(laneIndex) ?? 0,
    );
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
    this.#hasWorked = true;
    this.#signals.add(job.request.signal, job);
    const canStart = this.#canStart(lane, job.cost);
    if (this.#claims === undefined && canStart) {
      this.#reporter.countAccepted();
      this.#reserve(job, lane, this.now);
      this.#launch(job);
    } else if (lane.hasRoom) {
      this.#enqueue(job, lane);
      if (canStart && (job.timer?.at ?? Infinity) <= this.now) {
        // Without a scope it would start now, so the answer may take its time.
        this.timers.remove(job.timer);
        job.isLastChance = true;
      }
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
    call: Pick<JobRequest, "priority" | "cost" | "startDeadline">,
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
    call: Pick<JobRequest, "priority" | "cost">,
  ): StartEstimate {
    const lane = this.#lane(laneIndex);
    const cost = call.cost ?? 1;
    // Only the scope knows what other controllers and processes have taken.
    if (this.#claims !== undefined) return { type: "unknown" };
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
      synchronization: this.#claims?.snapshot() ?? { type: "none" },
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
    const { id: jobId, request } = job;
    if (!this.accepting) {
      return libraryError({ type: "controller-closed", jobId });
    }
    if (request.signal?.aborted) {
      return cancelled(jobId, "pre-admission", "caller");
    }
    const duplicate = lane.refuseDuplicate(job);
    if (duplicate !== undefined) return duplicate;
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
      lane.queued === lane.claiming &&
      lane.waiting.length === 0 &&
      lane.blockedUntil(cost) <= now &&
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
    if (this.#claims !== undefined) return undefined;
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
    this.#options.onQueued?.();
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
    if (this.#hasWorked && this.isIdle) {
      this.#hasWorked = false;
      this.#options.onIdle?.();
    }
    this.#finishClosing();
  }

  /** Starts every job that may start, and returns when the next one could. */
  #startEligible(): number {
    let budget = this.#options.dispatchBatch ?? Infinity;
    for (;;) {
      // A late timer must not let an expired job start.
      this.timers.runDue();
      this.#admitWaiting();
      if (this.#pause !== undefined) return Infinity;
      const now = this.now;
      const next = this.#order.next(this.lanes, this.#options.gate, now);
      if (next.job === undefined) return next.wakeAt;
      if (next.job.isAborted) {
        this.#cancel(next.job, "caller");
        continue;
      }
      if (budget-- <= 0) {
        // Its own clock timer: an entry in `timers` would be due at the next pump.
        this.#pause = this.#options.clock.setTimer(() => {
          this.#pause = undefined;
          this.wake();
        }, 0);
        return Infinity;
      }
      this.#start(next.job, now);
    }
  }

  #start(job: Job, now: number): void {
    const lane = this.#laneOf(job);
    this.#order.countStart(job, lane);
    job.list?.remove(job);
    if (this.#claims !== undefined) {
      job.stage = "claiming";
      lane.claiming++;
      this.#reserve(job, lane, now);
      // A cancelled job still waits for its answer: a grant has to be given back.
      this.#claims.request(job, (permission) =>
        this.#change(() => this.#settleClaim(job, lane, permission)),
      );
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
    this.#options.gate.confirm(lane.index, job.cost, job.reservedAt);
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
    this.#effects.push(() => job.request.enter(() => this.#invoke(job)));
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
        (outcome) => this.#end(job, outcome),
        (cause: unknown) => this.#end(job, threw(job, cause)),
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
    this.#effects.change(() => this.#settle(job, outcome));
    void work.then(() => this.#finish(job, outcome));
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
    this.#signals.remove(job.request.signal, job);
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
    if (job.stage === "claiming") lane.claiming--;
    if (job.request.key !== undefined) lane.keys.delete(job.request.key.unique);
    this.timers.remove(job.timer);
    job.timer = undefined;
  }

  /** Ends the current waiting stage at its own timeout or the start deadline. */
  #armPendingTimer(job: Job, stageTimeout: Duration | undefined): void {
    this.timers.remove(job.timer);
    job.timer = undefined;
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
        const error = job.isAborted
          ? cancelled(job.id, "pre-admission", "caller")
          : lane.refuseDuplicate(job);
        if (error === undefined) this.#enqueue(job, lane);
        else this.#settle(job, { ok: false, error });
      }
      lane.offerRoom();
    }
  }

  #settleClaim(job: Job, lane: Lane, permission: Permission): void {
    // The answer may be late: a job that expired or was aborted must not start.
    this.timers.runDue();
    if (!job.settled && job.isAborted) this.#cancel(job, "caller");
    if (permission.type === "denied") {
      const { retry } = permission;
      const { now } = this;
      this.#options.gate.rollback(lane.index, job.cost, job.reservedAt);
      lane.block(
        job.cost,
        retry.type === "after" ? now + retry.delay : Infinity,
        now,
      );
      if (job.isLastChance) this.expire(job);
      if (job.settled) return;
      job.stage = "queued";
      lane.claiming--;
      lane.restore(job);
      this.#order.returnTurn(job, lane);
      return;
    }
    job.grant = permission.grant;
    if (job.settled) {
      this.#options.gate.rollback(lane.index, job.cost, job.reservedAt);
      this.#returnClaim(job);
    } else {
      this.#leaveQueue(job, lane);
      this.#launch(job);
    }
  }

  #returnClaim(job: Job): void {
    const { grant } = job;
    if (grant === undefined) return;
    job.grant = undefined;
    this.#unblockLanes();
    this.#claims?.giveBack(grant);
  }

  #unblockLanes(): void {
    for (const lane of this.lanes) lane.unblock();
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
    for (const job of this.#claims?.deciding ?? []) {
      if (!job.settled) this.#cancel(job, "shutdown");
    }
    this.#claims?.stop();
  }

  #stopRunning(): void {
    for (const job of this.#running) {
      if (!job.settled) this.#cancel(job, "shutdown");
    }
  }

  #finishClosing(): void {
    if (this.#state !== "draining" && this.#state !== "cancelling") return;
    if (this.#hasJobs || this.#claims?.finish() === false) return;
    this.#claims?.disconnect();
    this.timers.clear();
    this.#pause?.cancel();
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
