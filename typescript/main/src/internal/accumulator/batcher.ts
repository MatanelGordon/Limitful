import type {
  AccumulatorError,
  AccumulatorEvent,
  AccumulatorSnapshot,
  BatchFunction,
  BatchTrigger,
  FlushError,
} from "../../async-accumulator.js";
import type {
  CallOptions,
  CloseOptions,
  ControllerState,
} from "../../controller.js";
import {
  type CancellationReason,
  type CloseError,
  libraryError,
  type TaskFailed,
} from "../../errors.js";
import {
  deferResult,
  fail,
  type LimitfulPromise,
  settledResult,
  succeed,
} from "../../result.js";
import {
  invalidCallOptions,
  jobIdOf,
  readCallOptions,
} from "../call-options.js";
import {
  readCloseMode,
  stopWaitingOnAbort,
  waitUnlessAborted,
} from "../closing.js";
import { Effects } from "../effects.js";
import { EventHub } from "../event-hub.js";
import { createIdSource } from "../identity.js";
import { JobList } from "../job-list.js";
import type { Owner } from "../options.js";
import { SharedSignals } from "../shared-signals.js";
import { type TimeEntry, TimeQueue } from "../time-queue.js";
import { BatchRunner } from "./batch-runner.js";
import { FlushBarrier } from "./flush-barrier.js";
import type { Batch, Item, ItemOutcome } from "./items.js";
import type { AccumulatorSettings } from "./options.js";
import { AccumulatorReporter } from "./reporter.js";
import { ignoreRejection, textOf } from "../user-values.js";

type SubmitOptions = Pick<CallOptions, "id" | "signal">;
type ItemError = TaskFailed<object> | AccumulatorError;

/**
 * The queue and state machine of an accumulator. It decides which items form a
 * batch and when; {@link BatchRunner} runs it.
 *
 * All state changes are synchronous and go through `#change`. Events and user
 * functions run afterwards, so they always see a consistent state and may call
 * back.
 */
export class Batcher {
  readonly events: EventHub<AccumulatorEvent>;
  readonly #settings: AccumulatorSettings;
  readonly #owner: Owner;
  readonly #effects = new Effects();
  readonly #timers: TimeQueue;
  readonly #reporter: AccumulatorReporter;
  readonly #runner: BatchRunner;
  readonly #signals = new SharedSignals<Item>((items) =>
    this.#change(() => {
      for (const item of items) this.#cancel(item, "caller");
    }),
  );
  readonly #flushes = new FlushBarrier();
  readonly #queue = new JobList<Item>();
  /** Callers that wait for queue room. */
  readonly #waiting = new JobList<Item>();
  readonly #closed = deferResult<void, never>();
  readonly #createItemId = createIdSource("item");
  readonly #createBatchId = createIdSource("batch");
  #queuedWeight = 0;
  #lastSequence = 0;
  #state: ControllerState = "running";
  /**
   * Set while a batch waits for more items. It implies a free batch slot.
   * Without it, queued items start as soon as a slot is free.
   */
  #window: TimeEntry | undefined;
  #windowElapsed = false;
  #pumping = false;

  constructor(
    batch: BatchFunction<object, unknown, object>,
    settings: AccumulatorSettings,
    owner: Owner,
  ) {
    this.#settings = settings;
    this.#owner = owner;
    this.events = new EventHub(owner.onListenerError);
    this.#timers = new TimeQueue(owner.clock, () => this.#change(() => {}));
    this.#reporter = new AccumulatorReporter(
      () => this.#now,
      this.events,
      this.#effects,
    );
    this.#runner = new BatchRunner(batch, settings, {
      effects: this.#effects,
      timers: this.#timers,
      reporter: this.#reporter,
      now: () => this.#now,
      change: (apply) => this.#change(apply),
      settle: (item, outcome) => this.#settle(item, outcome),
      dropExpired: (items) => this.#dropExpired(items),
    });
  }

  submit(
    input: object,
    options?: SubmitOptions,
  ): LimitfulPromise<unknown, ItemError> {
    const call = readCallOptions(options);
    const id = jobIdOf(call, this.#createItemId);
    const reason =
      call.cost !== undefined ||
      call.priority !== undefined ||
      call.startDeadline !== undefined
        ? "submit accepts only id and signal."
        : invalidCallOptions(call, { maxCost: undefined });
    if (reason !== undefined) {
      const type = "invalid-call-options";
      return this.#refuse(libraryError({ type, jobId: id, reason }));
    }
    const early = this.#refusal(id, call.signal);
    if (early !== undefined) return this.#refuse(early);
    const weight = this.#weigh(id, input);
    if (typeof weight !== "number") return this.#refuse(weight);

    const { promise, settle } = deferResult<unknown, ItemError>();
    this.#change(() => {
      // A late timer may have made room, and the weight function may have closed the accumulator.
      this.#pump();
      const refusal =
        this.#refusal(id, call.signal) ?? this.#refusalForRoom(id);
      if (refusal !== undefined) {
        this.#report(refusal);
        settle(fail(refusal));
        return;
      }
      this.#admit({
        id,
        sequence: ++this.#lastSequence,
        input,
        weight,
        signal: call.signal,
        deliver: settle,
        epoch: this.#flushes.join(),
        stage: "queued",
        settled: false,
        batch: undefined,
        timer: undefined,
        previous: undefined,
        next: undefined,
        list: undefined,
      });
    });
    return promise;
  }

  flush(signal?: AbortSignal): LimitfulPromise<void, FlushError> {
    const flushed = this.#flushes.seal();
    this.#change(() => this.#closeWindow());
    return stopWaitingOnAbort(flushed, signal, { type: "flush-cancelled" });
  }

  snapshot(): AccumulatorSnapshot {
    return Object.freeze({
      state: this.#state,
      queued: this.#depth,
      queuedWeight: this.#queuedWeight + this.#runner.heldWeight,
      waitingForQueue: this.#waiting.length,
      inFlightBatches: this.#runner.running,
      totals: this.#reporter.totals(),
    });
  }

  close(options: CloseOptions = {}): LimitfulPromise<void, CloseError> {
    const mode = readCloseMode(options);
    this.#change(() => {
      if (this.#state === "running") this.#beginClose(mode);
      else if (this.#state === "draining" && mode === "cancel-pending") {
        this.#beginCancelling();
      }
    });
    return waitUnlessAborted(this.#closed.promise, options.signal);
  }

  get #now(): number {
    return this.#owner.clock.now();
  }

  /** Items that have not started, also those in a batch the controller holds back. */
  get #depth(): number {
    return this.#queue.length + this.#runner.heldItems;
  }

  get #hasRoom(): boolean {
    return this.#depth < this.#settings.queue.maxQueued;
  }

  get #hasFreeSlot(): boolean {
    return this.#runner.batches.size < this.#settings.maxConcurrentBatches;
  }

  /** Applies a state change, then starts whatever it made possible. */
  #change(apply: () => void): void {
    this.#effects.change(() => {
      apply();
      this.#pump();
    });
  }

  #refusal(
    jobId: string,
    signal: AbortSignal | undefined,
  ): AccumulatorError | undefined {
    if (this.#state !== "running") {
      return libraryError({ type: "controller-closed", jobId });
    }
    return signal?.aborted === true
      ? cancelled(jobId, "pre-admission", "caller")
      : undefined;
  }

  #refusalForRoom(jobId: string): AccumulatorError | undefined {
    const { maxWaiting, rejectsWhenFull } = this.#settings.queue;
    if (this.#hasRoom) return undefined;
    if (rejectsWhenFull) return libraryError({ type: "queue-full", jobId });
    return this.#waiting.length >= maxWaiting
      ? libraryError({ type: "waiting-room-full", jobId })
      : undefined;
  }

  #refuse(error: AccumulatorError): LimitfulPromise<never, AccumulatorError> {
    this.#effects.change(() => this.#report(error));
    return settledResult(fail(error));
  }

  /** Counts and announces a submission that never became an item. */
  #report(error: AccumulatorError): void {
    const jobId = "jobId" in error ? error.jobId : "";
    if (error.type === "cancelled") this.#reporter.finished(jobId, fail(error));
    else this.#reporter.rejected(jobId, error.type);
  }

  /** The weight function runs here and never again for this item. */
  #weigh(jobId: string, input: object): number | AccumulatorError {
    const { maxBatchWeight, overMax, weight: weigh } = this.#settings;
    if (weigh === undefined) return 1;
    let weight: number;
    try {
      weight = ignoreRejection(weigh(input));
    } catch (cause) {
      return libraryError({
        type: "invalid-weight",
        jobId,
        reason: "The weight function threw.",
        cause,
      });
    }
    if (!Number.isSafeInteger(weight) || weight < 1) {
      return libraryError({
        type: "invalid-weight",
        jobId,
        reason: `The weight must be a whole number of at least 1. Received ${textOf(weight)}.`,
      });
    }
    return weight > maxBatchWeight && overMax === "reject"
      ? libraryError({ type: "item-too-heavy", jobId, weight, maxBatchWeight })
      : weight;
  }

  #admit(item: Item): void {
    this.#signals.add(item.signal, item);
    if (!this.#hasRoom) {
      item.stage = "waiting";
      this.#waiting.append(item);
      this.#armTimer(item, this.#settings.queue.preAdmissionTimeout);
      return;
    }
    if (this.#queue.length === 0) this.#openWindow();
    this.#enqueue(item);
  }

  /** Lets the first items after a quiet time wait for others, unless a batch has to wait anyway. */
  #openWindow(): void {
    if (!this.#hasFreeSlot) return;
    const at = this.#now + this.#settings.accumulationInterval;
    this.#window = this.#timers.add(at, () => {
      this.#window = undefined;
      this.#windowElapsed = true;
    });
  }

  #enqueue(item: Item): void {
    item.stage = "queued";
    this.#queue.append(item);
    this.#queuedWeight += item.weight;
    this.#armTimer(item, this.#settings.queue.queueWaitTimeout);
    this.#reporter.accepted(item.id, this.#depth);
  }

  /** Ends the current waiting stage when its time is over. */
  #armTimer(item: Item, timeout: number | undefined): void {
    this.#timers.remove(item.timer);
    item.timer =
      timeout === undefined
        ? undefined
        : this.#timers.add(this.#now + timeout, () => this.#expire(item));
  }

  /** Does nothing during another pump, which goes on until nothing more can start. */
  #pump(): void {
    if (this.#pumping) return;
    this.#pumping = true;
    try {
      this.#startBatches();
    } finally {
      // A clock that throws once must not stop the accumulator for good.
      this.#pumping = false;
    }
    this.#finishClosing();
  }

  #startBatches(): void {
    // A late timer must not let an expired item start.
    this.#timers.runDue();
    const wasEmpty = this.#queue.length === 0;
    this.#admitWaiting();
    const { first } = this.#queue;
    // Callers that still wait are a backlog, and a flush does not wait for more items.
    if (
      wasEmpty &&
      first !== undefined &&
      !first.epoch.sealed &&
      this.#waiting.length === 0
    ) {
      this.#openWindow();
    }
    while (this.#queue.first !== undefined && this.#hasFreeSlot) {
      const { maxBatchSize, maxBatchWeight } = this.#settings;
      const isFull =
        this.#queue.length >= maxBatchSize ||
        this.#queuedWeight >= maxBatchWeight;
      if (this.#window !== undefined && !isFull) break;
      this.#startBatch(this.#queue.first);
      this.#admitWaiting();
    }
  }

  #admitWaiting(): void {
    while (this.#hasRoom && this.#waiting.first !== undefined) {
      const item = this.#waiting.first;
      if (item.signal?.aborted === true) {
        // Its abort listener has not run yet.
        this.#cancel(item, "caller");
      } else {
        this.#waiting.remove(item);
        this.#enqueue(item);
      }
    }
  }

  /** Commits the oldest items that fit into one batch. Nothing of them runs yet. */
  #startBatch(first: Item): void {
    const { maxBatchSize, maxBatchWeight } = this.#settings;
    const partial = this.#partialTrigger(first);
    this.#closeWindow();
    const items: Item[] = [];
    let weight = 0;
    let bound: BatchTrigger | undefined;
    while (bound === undefined && this.#queue.first !== undefined) {
      const item = this.#queue.first;
      if (item.signal?.aborted === true) {
        // Its abort listener has not run yet.
        this.#cancel(item, "caller");
      } else if (items.length > 0 && weight + item.weight > maxBatchWeight) {
        bound = "weight";
      } else {
        this.#dequeue(item);
        item.stage = "batched";
        items.push(item);
        weight += item.weight;
        if (items.length >= maxBatchSize) bound = "size";
        else if (weight >= maxBatchWeight) bound = "weight";
      }
    }
    if (items.length === 0) return;
    const batch: Batch = {
      id: this.#createBatchId(),
      trigger: bound ?? partial,
      items,
      pending: items.length,
      pendingWeight: weight,
      abort: new AbortController(),
      startedAt: undefined,
      run: undefined,
      ended: false,
      interruptedBy: undefined,
      timers: [],
    };
    for (const item of items) item.batch = batch;
    this.#runner.start(batch);
  }

  /** Why a batch that is not full may start. */
  #partialTrigger(first: Item): BatchTrigger {
    if (this.#windowElapsed) return "interval";
    if (this.#state !== "running") return "shutdown";
    return first.epoch.sealed ? "flush" : "backlog";
  }

  #closeWindow(): void {
    this.#timers.remove(this.#window);
    this.#window = undefined;
    this.#windowElapsed = false;
  }

  #dequeue(item: Item): void {
    this.#queue.remove(item);
    this.#queuedWeight -= item.weight;
  }

  #cancel(item: Item, reason: CancellationReason): void {
    if (item.settled) return;
    const stage =
      item.stage === "waiting"
        ? "pre-admission"
        : item.stage === "executing"
          ? "executing"
          : "queued";
    this.#abandon(item, cancelled(item.id, stage, reason));
  }

  #expire(item: Item): void {
    const stage = item.stage === "waiting" ? "pre-admission" : "queue-wait";
    const jobId = item.id;
    this.#abandon(item, libraryError({ type: "timed-out", stage, jobId }));
  }

  #dropExpired(items: readonly Item[]): void {
    this.#timers.runDue();
    for (const item of items) {
      if (item.signal?.aborted === true) this.#cancel(item, "caller");
    }
  }

  /** Releases a caller. An item that has not started never will; a running batch goes on. */
  #abandon(item: Item, error: AccumulatorError): void {
    if (item.stage === "waiting") this.#waiting.remove(item);
    else if (item.stage === "queued") {
      this.#dequeue(item);
      if (this.#queue.length === 0) this.#closeWindow();
    }
    this.#settle(item, fail(error));
  }

  /** Gives the caller its outcome, exactly once, and lets go of its signal and timer. */
  #settle(item: Item, outcome: ItemOutcome): void {
    if (item.settled) return;
    item.settled = true;
    // First, because reporting reads the clock, and a clock may throw.
    item.deliver(outcome);
    this.#flushes.leave(item.epoch);
    this.#timers.remove(item.timer);
    item.timer = undefined;
    this.#signals.remove(item.signal, item);
    this.#runner.leave(item);
    this.#reporter.finished(item.id, outcome);
  }

  #beginClose(mode: "drain" | "cancel-pending"): void {
    this.#closeWindow();
    for (const item of this.#waiting) this.#cancel(item, "shutdown");
    const { gracefulShutdownPeriod: period } = this.#owner;
    if (mode === "drain") this.#enter("draining");
    else this.#beginCancelling();
    if (period !== undefined) {
      this.#timers.add(this.#now + period, () => {
        if (this.#state === "draining") this.#beginCancelling();
        this.#stopRunning();
      });
    }
  }

  #beginCancelling(): void {
    this.#enter("cancelling");
    for (const item of this.#queue) this.#cancel(item, "shutdown");
    for (const batch of this.#runner.batches) {
      if (batch.startedAt !== undefined) continue;
      for (const item of batch.items) this.#cancel(item, "shutdown");
    }
    // With a period, running batches may go on until it ends.
    if (this.#owner.gracefulShutdownPeriod === undefined) this.#stopRunning();
  }

  #stopRunning(): void {
    for (const batch of this.#runner.batches) {
      if (batch.startedAt === undefined) continue;
      this.#runner.interrupt(batch, "shutdown", (item) =>
        cancelled(item.id, "executing", "shutdown"),
      );
    }
  }

  #finishClosing(): void {
    if (
      (this.#state !== "draining" && this.#state !== "cancelling") ||
      this.#queue.length > 0 ||
      this.#runner.batches.size > 0 ||
      this.#runner.compensating > 0
    ) {
      return;
    }
    this.#timers.clear();
    this.#enter("closed");
    this.#closed.settle(succeed(undefined));
  }

  #enter(to: ControllerState): void {
    const from = this.#state;
    this.#state = to;
    this.#reporter.emit(() => ({
      type: "accumulator-state-changed",
      from,
      to,
    }));
  }
}

const cancelled = (
  jobId: string,
  stage: "pre-admission" | "queued" | "executing",
  reason: CancellationReason,
): AccumulatorError =>
  libraryError({ type: "cancelled", stage, reason, jobId });
