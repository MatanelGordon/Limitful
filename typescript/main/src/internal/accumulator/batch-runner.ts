import type {
  AccumulatorError,
  BatchError,
  BatchFunction,
  BatchStoppedError,
  CompensationContext,
} from "../../async-accumulator.js";
import type { Duration } from "../../duration.js";
import { libraryError } from "../../errors.js";
import { fail, LimitfulException, succeed } from "../../result.js";
import { HomeContext } from "../call-context.js";
import type { Effects } from "../effects.js";
import type { TimeQueue } from "../time-queue.js";
import { unfinishedWork } from "../unfinished-work.js";
import { type Correlated, correlate } from "./correlate.js";
import type { Batch, Item, ItemOutcome } from "./items.js";
import type { AccumulatorSettings } from "./options.js";
import type { AccumulatorReporter } from "./reporter.js";
import { ignoreRejection } from "../user-values.js";

type Compensation = CompensationContext<object, unknown, object>;
type ControlledRun = (
  input: Readonly<{ batch: Batch }>,
  options: Readonly<{ id: string; signal: AbortSignal }>,
) => PromiseLike<
  Readonly<{ ok: true }> | Readonly<{ ok: false; error: object }>
>;

/** What the runner needs from the batcher that owns it. */
export type RunnerHost = Readonly<{
  effects: Effects;
  timers: TimeQueue;
  reporter: AccumulatorReporter;
  now: () => number;
  /** Applies a state change, then starts whatever it made possible. */
  change: (apply: () => void) => void;
  /** Gives a caller its outcome, unless it already has one. */
  settle: (item: Item, outcome: ItemOutcome) => void;
  /** Drops the items whose callers have left or ran out of time. */
  dropExpired: (items: readonly Item[]) => void;
}>;

/** Calls the batch function and follows each call until it has really ended. */
export class BatchRunner {
  /** Every batch that holds a slot, also before its function is called. */
  readonly batches = new Set<Batch>();
  /** Items in batches that the controller has not started yet, and their weight. */
  heldItems = 0;
  heldWeight = 0;
  /** Compensation functions that have not ended. */
  compensating = 0;
  readonly #call: BatchFunction<object, unknown, object>;
  readonly #settings: AccumulatorSettings;
  readonly #host: RunnerHost;
  readonly #controlled: ControlledRun | undefined;
  /**
   * Batches belong to the accumulator. The caller who completes one does not lend
   * it the context. Compensation follows its batch, so it stays at home too.
   */
  readonly #home = new HomeContext();

  constructor(
    call: BatchFunction<object, unknown, object>,
    settings: AccumulatorSettings,
    host: RunnerHost,
  ) {
    this.#call = call;
    this.#settings = settings;
    this.#host = host;
    this.#controlled = ignoreRejection(
      settings.controller?.wrap(
        ({ batch }: Readonly<{ batch: Batch }>, { signal }) =>
          this.#run(batch, signal),
      ),
    );
  }

  /** Batches whose function runs. */
  get running(): number {
    let running = 0;
    for (const { startedAt } of this.batches) {
      if (startedAt !== undefined) running++;
    }
    return running;
  }

  /** Takes a slot and calls the function, as soon as the controller allows it. */
  start(batch: Batch): void {
    this.batches.add(batch);
    this.heldItems += batch.pending;
    this.heldWeight += batch.pendingWeight;
    const controlled = this.#controlled;
    if (controlled === undefined) void this.#run(batch, batch.abort.signal);
    else {
      this.#host.effects.push(() => void this.#submit(controlled, batch));
    }
  }

  /** Notes that an item has its outcome. A batch that nobody waits for does not start. */
  leave({ batch, weight }: Item): void {
    if (batch === undefined) return;
    batch.pending--;
    batch.pendingWeight -= weight;
    if (batch.startedAt !== undefined) return;
    this.heldItems--;
    this.heldWeight -= weight;
    if (batch.pending === 0) {
      this.#abort(batch, { type: "batch-abandoned", batchId: batch.id });
    }
  }

  /** Releases every caller that still waits. The slot stays taken until the function ends. */
  interrupt(
    batch: Batch,
    by: BatchStoppedError["by"],
    errorOf: (item: Item) => AccumulatorError,
  ): void {
    batch.interruptedBy ??= by;
    for (const item of batch.items) {
      if (!item.settled) this.#host.settle(item, fail(errorOf(item)));
    }
    this.#abort(batch, { type: "batch-stopped", batchId: batch.id, by });
  }

  /** Asks the function to stop, or takes the batch back from the controller. */
  #abort(
    batch: Batch,
    error:
      | BatchStoppedError
      | Readonly<{ type: "batch-abandoned"; batchId: string }>,
  ): void {
    this.#host.effects.push(() =>
      batch.abort.abort(new LimitfulException(libraryError(error))),
    );
  }

  async #submit(controlled: ControlledRun, batch: Batch): Promise<void> {
    let cause: unknown;
    try {
      const result = await controlled(
        { batch },
        { id: batch.id, signal: batch.abort.signal },
      );
      cause = result.ok
        ? new Error("The controller reported success before the batch ended.")
        : result.error;
    } catch (error) {
      cause = error;
    }
    this.#giveUp(batch, cause);
  }

  /** Releases the callers of a batch that did not run to its end. */
  #giveUp(batch: Batch, cause: unknown): void {
    if (batch.ended) return;
    this.#host.change(() => {
      const error = batchFailed(batch, cause);
      if (batch.startedAt !== undefined) {
        // The controller stopped waiting, but the function may still run.
        this.interrupt(batch, "controller", () => error);
        return;
      }
      for (const item of batch.items) this.#host.settle(item, fail(error));
      batch.ended = true;
      this.batches.delete(batch);
    });
  }

  /**
   * Settles when the batch function has really ended, and rejects if the batch
   * failed, so that a controller sees what happened. A batch runs only once, also
   * if a controller calls this twice.
   */
  #run(batch: Batch, signal: AbortSignal): Promise<void> {
    if (batch.run !== undefined) return batch.run;
    let resolve!: () => void;
    let reject!: (cause: unknown) => void;
    batch.run = new Promise<void>((onEnd, onFailure) => {
      resolve = onEnd;
      reject = onFailure;
    });
    // This also covers a batch that could not begin.
    batch.run.catch((cause: unknown) => this.#giveUp(batch, cause));
    try {
      this.#host.change(() => {
        this.#begin(batch);
        this.#host.effects.push(() =>
          this.#home.run(() => {
            this.#invoke(batch, signal).then(resolve, reject);
          }),
        );
      });
    } catch (cause) {
      reject(cause);
    }
    return batch.run;
  }

  #begin(batch: Batch): void {
    const { now, reporter } = this.#host;
    const settings = this.#settings;
    this.#host.dropExpired(batch.items);
    batch.items = batch.items.filter((item) => !item.settled);
    if (batch.items.length === 0) return;
    const startedAt = now();
    batch.startedAt = startedAt;
    this.heldItems -= batch.pending;
    this.heldWeight -= batch.pendingWeight;
    for (const item of batch.items) {
      item.stage = "executing";
      this.#host.timers.remove(item.timer);
      item.timer = undefined;
    }
    const size = batch.items.length;
    const weight = batch.pendingWeight;
    reporter.emit(() => ({
      type: "batch-started",
      batchId: batch.id,
      size,
      weight,
      trigger: batch.trigger,
    }));
    const after = (delay: Duration | undefined, run: () => void) =>
      delay === undefined
        ? []
        : [this.#host.timers.add(startedAt + delay, run)];
    batch.timers = [
      ...after(settings.itemExecutionTimeout, () => {
        for (const item of batch.items) {
          if (!item.settled) {
            this.#host.settle(item, fail(timedOut(item, "execution")));
          }
        }
      }),
      ...after(settings.batchExecutionTimeout, () =>
        this.interrupt(batch, "batch-timeout", (item) =>
          timedOut(item, "batch-execution"),
        ),
      ),
    ];
  }

  /** Throws if the batch failed. */
  async #invoke(batch: Batch, signal: AbortSignal): Promise<void> {
    // Everyone may have left since the batch began, for example in an event listener.
    if (batch.pending === 0) {
      this.#host.change(() => this.#end(batch, undefined));
      return;
    }
    this.#host.reporter.batchCalled();
    const inputs = Object.freeze(batch.items.map((item) => item.input));
    let ending: Correlated;
    let work: Promise<unknown> | undefined;
    try {
      const returned = await this.#call(
        inputs,
        Object.freeze({ batchId: batch.id, signal }),
      );
      work = unfinishedWork(returned, signal);
      ending = correlate(inputs, returned, this.#settings.correlation);
    } catch (cause) {
      work ??= unfinishedWork(cause, signal);
      ending = { type: "failed", cause };
    }
    if (work !== undefined) await work;
    const error = batchErrorOf(batch, ending);
    this.#host.change(() => this.#end(batch, ending, error));
    if (error !== undefined) throw new LimitfulException(error);
  }

  /** `ending` is undefined if the function was not called after all. */
  #end(batch: Batch, ending: Correlated | undefined, error?: BatchError): void {
    batch.ended = true;
    this.batches.delete(batch);
    for (const timer of batch.timers) this.#host.timers.remove(timer);
    const { startedAt } = batch;
    if (startedAt === undefined) return;

    const results = ending?.type === "matched" ? ending.results : [];
    // Their callers gave up while the batch was running.
    const abandoned = batch.items.flatMap((item, index) =>
      item.settled
        ? [{ jobId: item.id, input: item.input, result: results[index] }]
        : [],
    );
    batch.items.forEach((item, index) => {
      this.#host.settle(
        item,
        error === undefined ? outcomeOf(batch, results[index]) : fail(error),
      );
    });
    this.#host.reporter.emit(() => ({
      type: "batch-finished",
      batchId: batch.id,
      durationMs: this.#host.now() - startedAt,
      ...(error === undefined ? {} : { error }),
    }));
    const { compensate } = this.#settings;
    if (
      ending === undefined ||
      compensate === undefined ||
      abandoned.length === 0
    ) {
      return;
    }
    this.compensating++;
    const context: Compensation = Object.freeze({
      batchId: batch.id,
      items: Object.freeze(abandoned.map((it) => Object.freeze(it))),
      interruptedBy: batch.interruptedBy,
      error,
    });
    this.#host.effects.push(() => void this.#compensate(compensate, context));
  }

  async #compensate(
    compensate: (context: Compensation) => unknown,
    context: Compensation,
  ): Promise<void> {
    let failure: { error: unknown } | undefined;
    try {
      await compensate(context);
    } catch (error) {
      failure = { error };
    }
    this.#host.change(() => {
      this.compensating--;
      if (failure === undefined) return;
      const { error } = failure;
      this.#host.reporter.emit(() => ({
        type: "compensation-failed",
        batchId: context.batchId,
        jobIds: context.items.map((it) => it.jobId),
        error,
      }));
    });
  }
}

const timedOut = (
  item: Item,
  stage: "execution" | "batch-execution",
): AccumulatorError =>
  libraryError({ type: "timed-out", stage, jobId: item.id });

const batchFailed = (batch: Batch, cause: unknown): BatchError =>
  libraryError({ type: "batch-failed", batchId: batch.id, cause });

const contractViolated = (batch: Batch, reason: string): BatchError =>
  libraryError({ type: "batch-contract-violated", batchId: batch.id, reason });

function batchErrorOf(
  batch: Batch,
  ending: Correlated,
): BatchError | undefined {
  switch (ending.type) {
    case "failed":
      return batchFailed(batch, ending.cause);
    case "violated":
      return contractViolated(batch, ending.reason);
    case "matched":
      return undefined;
  }
}

function outcomeOf(
  batch: Batch,
  result: Extract<Correlated, { type: "matched" }>["results"][number],
): ItemOutcome {
  if (result === undefined) {
    return fail(
      contractViolated(batch, "The batch returned no result for this item."),
    );
  }
  return result.ok
    ? succeed(result.value)
    : fail(libraryError({ type: "task-failed", cause: result.error }));
}
