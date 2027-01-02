/** An accumulator under test, the driver that ends its batches, and its invariants. */
import { expect } from "vitest";
import * as limitful from "../../src/index.js";
import { type Tracked, track } from "./hardening-faults.js";
import { settle, VirtualClock } from "./virtual-clock.js";

export type Entry = Readonly<{ id: number }>;
export type Failure = Readonly<{ id: number; why: string }>;
export type Results = readonly limitful.Result<number, Failure>[];
type Settled = limitful.Result<unknown, Readonly<{ type: string }>>;
export type Accumulator = limitful.AsyncAccumulator<Entry, number, Failure>;
export type Options = limitful.AsyncAccumulatorOptions<Entry, number, Failure>;

export const MAX_SIZE = 3;
export const MAX_BATCHES = 2;

export class AccumulatorHarness {
  readonly clock = new VirtualClock();
  readonly accumulator: Accumulator;
  readonly calls: Tracked<Settled>[] = [];
  readonly flushes: Tracked<unknown>[] = [];
  readonly events: limitful.AccumulatorEvent[] = [];
  readonly signal = new AbortController();
  readonly batches: (readonly Entry[])[] = [];
  /** The signal of each call of the batch function. */
  readonly signals: AbortSignal[] = [];
  /** Hears each signal as soon as the batch function has it. */
  onBatchSignal: ((signal: AbortSignal) => void) | undefined;
  /** How often each item was handed to the batch function. */
  readonly sent = new Map<number, number>();
  running = 0;
  peak = 0;
  #open: (() => void)[] = [];

  constructor(
    options: Partial<Options> = {},
    /** Replaces what a batch returns once it is over. */
    answer?: (
      results: Results,
      inputs: readonly Entry[],
      context: limitful.BatchContext,
    ) => unknown,
    readonly maxBatches = MAX_BATCHES,
  ) {
    const batch = async (
      inputs: readonly Entry[],
      context: limitful.BatchContext,
    ): Promise<Results> => {
      this.batches.push(inputs);
      this.signals.push(context.signal);
      this.onBatchSignal?.(context.signal);
      for (const { id } of inputs) {
        this.sent.set(id, (this.sent.get(id) ?? 0) + 1);
      }
      this.peak = Math.max(this.peak, ++this.running);
      await new Promise<void>((resolve) => this.#open.push(resolve));
      this.running--;
      const results: Results = inputs.map(({ id }) =>
        id % 5 === 0
          ? { ok: false, error: { id, why: "five" } }
          : { ok: true, value: id },
      );
      return (answer?.(results, inputs, context) ?? results) as Results;
    };
    this.accumulator = limitful.createAsyncAccumulator(batch, {
      maxBatchSize: MAX_SIZE,
      accumulationInterval: limitful.milliseconds(100),
      maxConcurrentBatches: maxBatches,
      maxQueued: 5,
      overflow: { type: "wait", maxWaiting: 3 },
      itemExecutionTimeout: limitful.milliseconds(2_000),
      batchExecutionTimeout: limitful.milliseconds(3_000),
      queueWaitTimeout: limitful.seconds(30),
      clock: this.clock,
      ...options,
    } as Options);
    this.accumulator.subscribe((event) => this.events.push(event));
  }

  submit(id: number, options?: Pick<limitful.CallOptions, "signal">): void {
    this.calls.push(
      track(
        (this.accumulator.submit as (...args: unknown[]) => Promise<Settled>)(
          { id },
          options,
        ),
      ),
    );
  }

  flush(): void {
    this.flushes.push(track(this.accumulator.flush()));
  }

  /** More items than fit, some behind the shared signal, and a flush. */
  submitAll(): void {
    for (let id = 1; id <= 14; id++) {
      const isShared = id % 4 === 2;
      this.submit(id, isShared ? { signal: this.signal.signal } : undefined);
    }
    this.flush();
  }

  get isSettled(): boolean {
    return [...this.calls, ...this.flushes].every((it) => it.settled > 0);
  }

  finishAll(): void {
    for (const resolve of this.#open.splice(0)) resolve();
  }

  async drive(until: () => boolean = () => this.isSettled): Promise<void> {
    for (let turn = 0; turn < 80; turn++) {
      await settle();
      if (until()) return;
      this.finishAll();
      await this.clock.advance(250);
    }
  }

  async verify(note: string): Promise<void> {
    await this.drive();
    await this.drive(() => this.running === 0);
    this.checkCalls(note);
    expect(this.peak, `${note}: too many batches`).toBeLessThanOrEqual(
      this.maxBatches,
    );
    for (const inputs of this.batches) {
      expect(inputs.length, `${note}: batch too large`).toBeLessThanOrEqual(
        MAX_SIZE,
      );
    }
    for (const times of this.sent.values()) {
      expect(times, `${note}: an item was sent twice`).toBe(1);
    }
    const snapshot = this.accumulator.snapshot();
    expect(
      [
        snapshot.queued,
        snapshot.queuedWeight,
        snapshot.waitingForQueue,
        snapshot.inFlightBatches,
      ],
      `${note}: something is left behind`,
    ).toEqual([0, 0, 0, 0]);

    if (snapshot.state === "running") {
      for (const id of [101, 102, 103, 104]) this.submit(id);
      this.flush();
      await this.drive();
      expect(
        this.calls
          .slice(-4)
          .map((it) => (it.value?.ok ? true : it.value?.error)),
        `${note}: capacity did not come back`,
      ).toEqual([true, true, true, true]);
    }
    await this.close(note);
  }

  async close(note: string): Promise<void> {
    const closed = track(this.accumulator.close());
    await this.drive(() => closed.settled > 0);
    expect(closed.settled, `${note}: close() did not resolve`).toBe(1);
    await this.clock.advance(60_000);
    expect(this.accumulator.snapshot().state, note).toBe("closed");
    expect(this.clock.pendingTimers, `${note}: a timer is left`).toBe(0);
  }

  checkCalls(note: string): void {
    expect(
      [...this.calls, ...this.flushes].map((it) => it.settled),
      `${note}: every call and flush settles once`,
    ).toEqual([...this.calls, ...this.flushes].map(() => 1));
    for (const { rejection } of this.calls) {
      expect(rejection, `${note}: a call rejected`).toBeUndefined();
    }
    const { totals } = this.accumulator.snapshot();
    expect(
      totals.rejected +
        totals.succeeded +
        totals.failed +
        totals.cancelled +
        totals.timedOut,
      `${note}: every item ends in exactly one outcome`,
    ).toBe(this.calls.length);
  }
}
