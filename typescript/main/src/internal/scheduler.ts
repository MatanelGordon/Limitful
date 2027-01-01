import type { Clock } from "../clock.js";
import type {
  CloseOptions,
  ControllerEvent,
  ControllerSnapshot,
  ControllerState,
  StartDeadline,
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
  fail,
  type LimitfulPromise,
  type LimitfulResult,
  LimitfulException,
  succeed,
  toLimitfulPromise,
} from "../result.js";
import { type ClaimSource, requestClaim, returnClaim } from "./claims.js";
import { Effects } from "./effects.js";
import type { EventHub } from "./event-hub.js";
import type { Gate } from "./gate.js";
import { bandOf, Job, type JobOutcome, type JobRequest } from "./job.js";
import { Lane, type LaneOptions } from "./lane.js";
import type { RoomSource } from "./mapper.js";
import { type TimeEntry, TimeQueue } from "./time-queue.js";

/** Every eighth start goes to the oldest job, so no priority starves. */
const FAIR_START_INTERVAL = 8;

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
  /** Called inside the state change, so the controller can emit its own events in order. */
  onStarted?: ((job: Job) => void) | undefined;
  onReleased?: ((job: Job) => void) | undefined;
  /** Starts committed before control returns to the event loop. Defaults to no limit. */
  dispatchBatch?: number;
}>;

type Totals = {
  -readonly [Name in keyof ControllerSnapshot["totals"]]: number;
};

/** What events say about the call they belong to. */
export type CallIdentity = Readonly<{
  id: string;
  name?: string | undefined;
  group?: string | undefined;
}>;

/** An event without the fields the scheduler fills in. */
type EventBody = WithoutKeys<ControllerEvent, "controllerId" | "occurredAt">;

/** Controllers add events of their own, which the scheduler passes through. */
type JobEventBody =
  | WithoutKeys<
      Extract<ControllerEvent, Readonly<{ jobId: string }>>,
      "controllerId" | "occurredAt" | "jobId" | "taskName" | "group"
    >
  | Readonly<{ type: "slot-acquired" | "slot-released"; inFlight: number }>;

/** `Omit` that keeps a union apart. */
type WithoutKeys<Union, Keys extends PropertyKey> = Union extends unknown
  ? Omit<Union, Keys>
  : never;

/**
 * The bounded queue and state machine behind every controller.
 *
 * State changes are synchronous and finish before any outside code runs. Tasks
 * and event listeners run afterwards, as effects in commit order. They may call
 * back into the scheduler.
 */
export class Scheduler {
  readonly lanes: readonly Lane[];
  /** Due times of this controller. All of them share one clock timer. */
  readonly timers: TimeQueue;
  readonly #options: SchedulerOptions;
  readonly #effects = new Effects();
  readonly #running = new Set<Job>();
  readonly #totals: Totals = {
    accepted: 0,
    started: 0,
    succeeded: 0,
    failed: 0,
    rejected: 0,
    cancelled: 0,
    timedOut: 0,
  };
  readonly #closed = deferResult<void, never>();
  readonly #stopListening: (() => void) | undefined;
  #state: ControllerState = "running";
  #pumping = false;
  #drainScheduled = false;
  #startsSinceFair = 0;
  /** Jobs a synchronization scope is deciding on, also if their caller has left. */
  readonly #claiming = new Set<Job>();
  readonly #stopClaims = new AbortController();
  #pendingReleases = 0;
  #wakeUp: TimeEntry | undefined;

  constructor(options: SchedulerOptions) {
    this.#options = options;
    this.lanes = options.lanes.map((lane, index) => new Lane(lane, index));
    this.timers = new TimeQueue(options.clock, () => this.wake());
    this.#stopListening = options.claims?.scope.onCapacity(() => {
      this.#unblockLanes();
      this.wake();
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

  /** Re-examines the queue after something outside the scheduler changed. */
  wake(): void {
    this.#pump();
    this.#effects.flush();
  }

  /** Runs `effect` after the current state change, in order with its events. */
  afterCommit(effect: () => void): void {
    this.#effects.push(effect);
    this.#effects.flush();
  }

  /** Gives a call its place in line. It is not known to the queue until `submit`. */
  createJob(request: JobRequest): Job {
    return new Job(request, ++lastSequence, this.now);
  }

  submit(job: Job): void {
    const lane = this.#laneOf(job);
    const refusal = this.#refusal(job, lane);
    if (refusal !== undefined) {
      this.#settle(job, { ok: false, error: refusal });
      this.#effects.flush();
      return;
    }

    this.#listenForAbort(job);
    if (
      this.#options.claims === undefined &&
      this.#canStart(lane, job.cost)
    ) {
      this.#totals.accepted++;
      this.#options.gate.reserve(lane.index, job.cost, job.submittedAt);
      this.#launch(job);
    } else if (lane.hasRoom) {
      this.#enqueue(job, lane);
      this.#pump();
    } else {
      job.stage = "waiting";
      lane.waiting.append(job);
      this.#armPendingTimer(job, lane.options.preAdmissionTimeout);
    }
    this.#effects.flush();
  }

  /** Counts and announces a call that ended before it became a job. */
  report(call: CallIdentity, error: LimitfulError): void {
    this.#count(call, 0, { ok: false, error });
    this.#effects.flush();
  }

  /** Stops waiting for a job. Running work keeps its place until it really ends. */
  cancel(job: Job, reason: CancellationReason, abortReason?: unknown): void {
    if (!job.settled) {
      this.#cancel(job, reason, abortReason);
      this.#pump();
    }
    this.#effects.flush();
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
    const startAt = this.#projectStart(
      lane,
      bandOf(call.priority),
      cost,
      deadlineAt,
    );
    return startAt !== undefined && startAt >= deadlineAt;
  }

  canStartNow(laneIndex: number, cost = 1): boolean {
    return this.#canStart(this.#lane(laneIndex), cost);
  }

  estimateStart(
    laneIndex: number,
    call: Readonly<{ priority?: number | undefined; cost?: number | undefined }>,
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
      totals: Object.freeze({ ...this.#totals }),
      synchronization: this.#options.claims?.scope.snapshot() ?? {
        type: "none",
      },
    };
  }

  /** Emits an event in commit order. `body` is only built if someone listens. */
  emit(body: () => EventBody): void {
    if (!this.#options.events.active) return;
    const event = {
      ...body(),
      controllerId: this.#options.controllerId,
      occurredAt: this.now,
    } as ControllerEvent;
    this.#effects.push(() => this.#options.events.emit(event));
  }

  close(options: CloseOptions = {}): LimitfulPromise<void, CloseError> {
    const mode = options.mode ?? "drain";
    if (mode !== "drain" && mode !== "cancel-pending") {
      throw new TypeError(
        `close mode must be "drain" or "cancel-pending". Received ${String(mode)}.`,
      );
    }
    if (this.#state === "running") this.#beginClose(mode);
    else if (this.#state === "draining" && mode === "cancel-pending") {
      this.#escalate();
    }
    this.#pump();
    this.#effects.flush();
    return waitUnlessAborted(this.#closed.promise, options.signal);
  }

  #refusal(job: Job, lane: Lane): LimitfulError | undefined {
    const { request } = job;
    const jobId = job.id;
    if (!this.accepting) {
      return libraryError({ type: "controller-closed", jobId });
    }
    if (request.signal?.aborted) {
      return cancelled(job, "pre-admission", "caller");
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
      !this.#drainScheduled &&
      lane.queued === 0 &&
      lane.waiting.length === 0 &&
      lane.blockedUntil <= now &&
      this.#options.gate.eligibleAt(lane.index, cost, now) <= now
    );
  }

  #projectStart(
    lane: Lane,
    band: number,
    cost: number,
    giveUpAt = Infinity,
  ): number | undefined {
    if (this.#options.claims !== undefined) return undefined;
    const costs = function* (): Generator<number> {
      yield* lane.costsAhead(band);
      yield cost;
    };
    return this.#options.gate.project?.(
      lane.index,
      costs(),
      this.now,
      giveUpAt,
    );
  }

  #enqueue(job: Job, lane: Lane): void {
    job.stage = "queued";
    this.#totals.accepted++;
    lane.queued++;
    lane.append(job);
    if (job.request.key !== undefined) lane.keys.add(job.request.key.unique);
    this.#armPendingTimer(job, lane.options.queueWaitTimeout);
    this.#emitJob(job, () => ({ type: "job-queued", queueDepth: lane.queued }));
  }

  #pump(): void {
    if (this.#pumping) return;
    this.#pumping = true;
    let budget = this.#options.dispatchBatch ?? Infinity;
    let wakeAt = Infinity;
    for (;;) {
      // A late timer must not let an expired job start.
      this.timers.runDue();
      this.#admitWaiting();
      const now = this.now;
      const next = this.#select(now);
      wakeAt = next.wakeAt;
      if (next.job === undefined) break;
      if (budget-- <= 0) {
        wakeAt = now;
        break;
      }
      this.#start(next.job, now);
    }
    this.#pumping = false;
    this.#wakeAt(wakeAt);
    this.#finishClosing();
  }

  /** Picks the next job to start, or reports when the earliest one could. */
  #select(now: number): { job: Job | undefined; wakeAt: number } {
    const fair = this.#startsSinceFair + 1 >= FAIR_START_INTERVAL;
    let best: Job | undefined;
    let wakeAt = Infinity;
    for (const lane of this.lanes) {
      const job = fair ? lane.oldest() : lane.highest();
      if (job === undefined) continue;
      const eligibleAt = Math.max(
        lane.blockedUntil,
        this.#options.gate.eligibleAt(lane.index, job.cost, now),
      );
      if (eligibleAt > now) wakeAt = Math.min(wakeAt, eligibleAt);
      else if (best === undefined || goesFirst(job, best, fair)) best = job;
    }
    return { job: best, wakeAt };
  }

  #start(job: Job, now: number): void {
    const lane = this.#laneOf(job);
    this.#startsSinceFair = (this.#startsSinceFair + 1) % FAIR_START_INTERVAL;
    job.list?.remove(job);
    if (this.#options.claims !== undefined) {
      this.#claim(job, lane);
      return;
    }
    this.#options.gate.reserve(lane.index, job.cost, now);
    this.#leaveQueue(job, lane);
    this.#launch(job);
  }

  /** Keeps one timer entry for the earliest time a queued job could start. */
  #wakeAt(at: number): void {
    if (this.#wakeUp?.at === at) return;
    this.timers.remove(this.#wakeUp);
    this.#wakeUp = Number.isFinite(at)
      ? this.timers.add(at, () => {
          this.#wakeUp = undefined;
        })
      : undefined;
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
    this.#totals.started++;
    const timeout = lane.options.executionTimeout;
    if (timeout !== undefined) {
      job.timer = this.timers.add(now + timeout, () =>
        this.#stopExecuting(job, timedOut(job, "execution")),
      );
    }
    this.#emitJob(job, () => ({
      type: "job-started",
      queuedForMs: now - job.submittedAt,
    }));
    this.#options.onStarted?.(job);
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
    this.#settle(job, outcome);
    this.#running.delete(job);
    lane.inFlight--;
    this.#options.gate.release(lane.index, job.cost);
    if (this.#options.claims?.heldWhileRunning) this.#returnClaim(job);
    this.#options.onReleased?.(job);
    this.#scheduleDrain();
    this.#effects.flush();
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
    this.#count(
      this.#identify(job),
      startedAt === undefined ? 0 : this.now - startedAt,
      outcome,
    );
    job.request.onSettle(outcome);
  }

  #count(call: CallIdentity, durationMs: number, outcome: JobOutcome): void {
    const error = outcome.ok ? undefined : outcome.error;
    const reason = error === undefined ? undefined : rejectionReason(error);
    if (reason !== undefined) {
      this.#totals.rejected++;
      this.emitFor(call, () => ({ type: "job-rejected", reason }));
      return;
    }
    const kind =
      error === undefined
        ? "succeeded"
        : error.type === "cancelled"
          ? "cancelled"
          : error.type === "timed-out"
            ? "timed-out"
            : "failed";
    this.#totals[kind === "timed-out" ? "timedOut" : kind]++;
    this.emitFor(call, () => ({
      type: "job-finished",
      outcome: kind,
      durationMs,
      ...(error === undefined ? {} : { error }),
    }));
  }

  #cancel(job: Job, reason: CancellationReason, abortReason?: unknown): void {
    if (job.stage === "executing") {
      const error = cancelled(job, "executing", reason);
      this.#stopExecuting(job, error, abortReason);
      return;
    }
    const stage = job.stage === "waiting" ? "pre-admission" : "queued";
    this.#abandon(job, cancelled(job, stage, reason));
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
    const stage = job.stage === "waiting" ? "pre-admission" : "queue-wait";
    job.timer = this.timers.add(at, () =>
      this.#abandon(job, timedOut(job, stage)),
    );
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
    this.#options.gate.reserve(lane.index, job.cost, this.now);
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
    ).then((decision) => {
      this.#claiming.delete(job);
      if (decision.type === "denied") {
        this.#options.gate.rollback(lane.index, job.cost);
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
          this.#options.gate.rollback(lane.index, job.cost);
          this.#returnClaim(job);
        } else {
          this.#leaveQueue(job, lane);
          this.#launch(job);
        }
      }
      this.wake();
    });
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
    for (const lane of this.lanes) lane.blockedUntil = 0;
  }

  #reportClaimFailure(operation: "claim" | "release", error: unknown): void {
    this.emit(() => ({ type: "synchronization-failed", operation, error }));
    this.#effects.flush();
  }

  #beginClose(mode: "drain" | "cancel-pending"): void {
    this.#enter(mode === "drain" ? "draining" : "cancelling");
    for (const lane of this.lanes) {
      for (const job of lane.waiting) this.#cancel(job, "shutdown");
      const listeners = [...lane.roomListeners];
      lane.roomListeners.clear();
      for (const listener of listeners) listener();
    }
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
      for (const job of [...lane.jobs()]) this.#cancel(job, "shutdown");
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
    this.emit(() => ({ type: "controller-state-changed", from, to }));
  }

  #scheduleDrain(): void {
    if (this.#drainScheduled) return;
    this.#drainScheduled = true;
    queueMicrotask(() => {
      this.#drainScheduled = false;
      this.wake();
    });
  }

  /** Emits an event from outside a state change. */
  announce(call: CallIdentity, body: () => JobEventBody): void {
    this.emitFor(call, body);
    this.#effects.flush();
  }

  /** Emits an event about one call, in commit order. */
  emitFor(call: CallIdentity, body: () => JobEventBody): void {
    this.emit(
      () =>
        ({
          ...body(),
          jobId: call.id,
          ...(call.name === undefined ? {} : { taskName: call.name }),
          ...(call.group === undefined ? {} : { group: call.group }),
        }) as EventBody,
    );
  }

  #emitJob(job: Job, body: () => JobEventBody): void {
    this.emitFor(this.#identify(job), body);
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

const goesFirst = (job: Job, other: Job, fair: boolean): boolean =>
  fair || job.band === other.band
    ? job.sequence < other.sequence
    : job.band > other.band;

const threw = (job: Job, cause: unknown): JobOutcome => ({
  ok: false,
  error: libraryError({ type: "task-threw", jobId: job.id, cause }),
});

const timedOut = (
  job: Job,
  stage: "pre-admission" | "queue-wait" | "execution",
): LimitfulError => libraryError({ type: "timed-out", stage, jobId: job.id });

const cancelled = (
  job: Job,
  stage: "pre-admission" | "queued" | "executing",
  reason: CancellationReason,
): LimitfulError =>
  libraryError({ type: "cancelled", stage, reason, jobId: job.id });

/** The errors that mean a call was never accepted. */
function rejectionReason(error: Readonly<{ type: string }>) {
  switch (error.type) {
    case "queue-full":
    case "waiting-room-full":
    case "deadline-unreachable":
    case "already-queued":
    case "invalid-call-options":
    case "controller-closed":
      return error.type;
    default:
      return undefined;
  }
}

/** Resolves with `closed`, or earlier with an error if the caller stops waiting. */
export function waitUnlessAborted(
  closed: Promise<LimitfulResult<void, never>>,
  signal: AbortSignal | undefined,
): LimitfulPromise<void, CloseError> {
  if (signal === undefined) return toLimitfulPromise(closed.then((it) => it));
  return toLimitfulPromise(
    new Promise<LimitfulResult<void, CloseError>>((resolve) => {
      const stop = (): void =>
        resolve(fail(libraryError({ type: "close-cancelled" })));
      if (signal.aborted) return stop();
      signal.addEventListener("abort", stop, { once: true });
      void closed.then((result) => {
        signal.removeEventListener("abort", stop);
        resolve(result);
      });
    }),
  );
}
