/**
 * Property test: random traffic against an accumulator, with and without
 * weights, with calls back from the batch function, listeners, the weight
 * function and compensation, and with `flush` and `close` at random moments.
 */
import { describe, expect, it } from "vitest";
import {
  type BatchContext,
  type CloseOptions,
  createAsyncAccumulator,
  createRateController,
  createThroughputController,
  milliseconds,
  type Result,
} from "../src/index.js";
import { diceFor } from "./support/hardening-random.js";
import { seedList, seedTimeout } from "./support/hardening-seeds.js";
import { listenedSignal } from "./support/hardening-signal.js";
import { SLIDING } from "./support/throughput.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

type Input = Readonly<{ n: number }>;
type Failed = Readonly<{ type: "no"; n: number }>;
type Outcome = Readonly<{
  ok: boolean;
  value?: unknown;
  error?: Readonly<{ type: string; stage?: string }>;
}>;

type Item = {
  readonly weight: number;
  readonly signal: AbortSignal | undefined;
  readonly afterClose: boolean;
  /** `submit` has returned. */
  joined: boolean;
  result: Outcome | undefined;
  settlements: number;
  batches: number;
};

type Variant = Readonly<{
  closes?: CloseOptions["mode"];
  controller?: "rate" | "throughput";
}>;

const MOST_ITEMS = 250;

const RAN = new Set(["executing", "execution", "batch-execution"]);

const NEVER_RAN = new Set([
  "queue-full",
  "waiting-room-full",
  "controller-closed",
  "item-too-heavy",
  "invalid-weight",
  "invalid-call-options",
]);

const isNeverRan = ({ error }: Outcome): boolean =>
  error !== undefined &&
  (NEVER_RAN.has(error.type) ||
    error.stage === "pre-admission" ||
    error.stage === "queued" ||
    error.stage === "queue-wait");

async function play(seed: number, variant: Variant): Promise<string[]> {
  const { closes, controller: kind } = variant;
  const dice = diceFor(seed);
  const clock = new VirtualClock(0);
  const problems: string[] = [];
  const problem = (text: string): void => {
    if (problems.length < 20) problems.push(`at ${clock.now()}: ${text}`);
  };

  const isWeighted = dice.oneIn(2);
  const maxSize = 1 + dice.below(5);
  const maxWeight = 4 + dice.below(8);
  const runsAlone = dice.oneIn(2);
  const slots = 1 + dice.below(3);
  const maxQueued = 1 + dice.below(8);
  const maxWaiting = dice.oneIn(2) ? 1 + dice.below(5) : 0;
  const interval = dice.pick([1, 30, 100]);
  const keyed = dice.oneIn(3);
  const compensates = dice.oneIn(2);
  const period = dice.oneIn(3) ? 90 : undefined;

  const items: Item[] = [];
  const signals = Array.from({ length: 6 }, listenedSignal);
  const ends = new Set<() => void>();
  /** Items whose callers gave up while their batch ran, per batch. */
  const called = new Map<string, readonly number[]>();
  const compensated = new Map<string, readonly number[]>();
  const closings: Promise<void>[] = [];
  let running = 0;
  let compensating = 0;
  let pending = 0;
  let closeAsked = false;
  let closeResolved = false;
  let quiet = false;
  let depth = 0;

  const rate = createRateController({ concurrency: 1, clock });
  const throughput = createThroughputController({
    limit: 3,
    per: milliseconds(100),
    strategy: SLIDING,
    clock,
  });

  const later = <Value>(value: () => Value): Promise<Value> =>
    new Promise((resolve, reject) => {
      const end = (): void => {
        if (!ends.delete(end)) return;
        try {
          resolve(value());
        } catch (error) {
          reject(error);
        }
      };
      ends.add(end);
    });

  const itemAt = (n: number): Item => {
    const item = items[n];
    if (item === undefined) throw new Error(`There is no item ${n}.`);
    return item;
  };

  const batch = (
    inputs: readonly Input[],
    context: BatchContext,
  ): Promise<readonly Result<string, Failed>[]> => {
    if (closeResolved) problem(`${context.batchId} ran after the close`);
    if (called.has(context.batchId)) problem(`${context.batchId} ran twice`);
    called.set(
      context.batchId,
      inputs.map(({ n }) => n),
    );
    for (const { n } of inputs) {
      const item = itemAt(n);
      item.batches++;
      if (item.result !== undefined && isNeverRan(item.result)) {
        problem(`item ${n} ran after its refusal`);
      }
    }
    running++;
    const most = kind === "rate" ? 1 : slots;
    if (running > most) problem(`${running} batches of ${most} run`);
    if (!isWeighted && inputs.length > maxSize) {
      problem(`${inputs.length} items of ${maxSize}`);
    }
    const weight = inputs.reduce((total, { n }) => total + itemAt(n).weight, 0);
    if (isWeighted && weight > maxWeight) {
      if (!runsAlone || inputs.length > 1) problem(`weight ${weight}`);
    }
    if (dice.oneIn(8)) reenter();
    const answer = (): readonly Result<string, Failed>[] => {
      if (dice.oneIn(10)) throw new Error("down");
      const results = inputs.map(({ n }) =>
        !keyed && dice.oneIn(9)
          ? ({ ok: false, error: { type: "no", n } } as const)
          : ({ ok: true, value: `done ${n}` } as const),
      );
      // Keyed results may come in any order.
      if (keyed) {
        return results.reduceRight<Result<string, Failed>[]>(
          (all, result) => [...all, result],
          [],
        );
      }
      return dice.oneIn(12) ? results.slice(0, -1) : results;
    };
    const how = dice.below(8);
    const done = how === 0 ? Promise.resolve().then(answer) : later(answer);
    if (how === 1) {
      context.signal.addEventListener("abort", () => {
        for (const end of ends) end();
      });
    }
    return done.finally(() => {
      running--;
    });
  };

  const accumulator = createAsyncAccumulator(batch, {
    ...(isWeighted
      ? {
          weight: ({ n }: Input) => {
            if (dice.oneIn(25)) reenter();
            if (dice.oneIn(40)) throw new Error("weigh");
            return itemAt(n).weight;
          },
          maxBatchWeight: maxWeight,
          overMax: { type: runsAlone ? "run-alone" : "reject" },
        }
      : { maxBatchSize: maxSize }),
    accumulationInterval: milliseconds(interval),
    maxConcurrentBatches: slots,
    maxQueued,
    overflow:
      maxWaiting === 0
        ? { type: "reject" }
        : {
            type: "wait",
            maxWaiting,
            preAdmissionTimeout: dice.oneIn(2) ? milliseconds(150) : undefined,
          },
    queueWaitTimeout: dice.oneIn(3) ? milliseconds(200) : undefined,
    itemExecutionTimeout: dice.oneIn(3) ? milliseconds(80) : undefined,
    batchExecutionTimeout: dice.oneIn(3) ? milliseconds(140) : undefined,
    gracefulShutdownPeriod:
      period === undefined ? undefined : milliseconds(period),
    correlation: keyed
      ? {
          type: "keyed",
          inputKey: ({ n }: Input) => `done ${n}`,
          outputKey: (value: string) => value,
        }
      : {
          type: "positional",
          mismatch: dice.oneIn(2) ? "fail-batch" : "fail-missing",
        },
    ...(compensates && {
      compensate: ({ batchId, items: abandoned }) => {
        if (compensated.has(batchId)) problem(`${batchId} compensated twice`);
        if (closeResolved) problem("compensation after the close");
        compensated.set(
          batchId,
          abandoned.map(({ input }) => input.n),
        );
        if (dice.oneIn(4)) reenter();
        if (dice.oneIn(5)) throw new Error("no way back");
        if (dice.oneIn(2)) return undefined;
        compensating++;
        return later(() => {
          compensating--;
        });
      },
    }),
    controller: kind === "rate" ? rate : kind && throughput,
    clock,
    onListenerError: () => {},
  });

  const check = (): void => {
    const { inFlightBatches, queued, state, waitingForQueue } =
      accumulator.snapshot();
    if (queued > maxQueued) problem(`${queued} of ${maxQueued} queued`);
    if (waitingForQueue > maxWaiting) problem(`${waitingForQueue} wait`);
    if (inFlightBatches > slots) problem(`${inFlightBatches} slots taken`);
    if (running > inFlightBatches) {
      problem(`${running} batches run, ${inFlightBatches} counted`);
    }
    if (!kind) {
      if (running !== inFlightBatches) {
        problem(`${inFlightBatches} counted, ${running} run`);
      }
      // A free slot and a full batch, or no window to wait for, is a stall.
      if (queued > 0 && running < slots) {
        if (!isWeighted && queued >= maxSize) problem("a full batch waits");
        if (clock.pendingTimers === 0) problem(`${queued} queued, no window`);
      }
    }
    if (waitingForQueue > 0 && queued < maxQueued) {
      problem(`${waitingForQueue} wait although there is room`);
    }
    if (state === "closed" && (queued > 0 || inFlightBatches > 0)) {
      problem("closed with work");
    }
    items.forEach((item, n) => {
      if (item.signal?.aborted && item.result === undefined) {
        problem(`item ${n} waits although it was aborted`);
      }
    });
  };

  const submit = (): void => {
    if (items.length >= MOST_ITEMS || quiet) return;
    const n = items.length;
    const item: Item = {
      weight: isWeighted && dice.oneIn(15) ? maxWeight + 3 : 1 + dice.below(4),
      signal: dice.oneIn(3) ? dice.pick(signals).signal : undefined,
      afterClose: closeAsked,
      joined: false,
      result: undefined,
      settlements: 0,
      batches: 0,
    };
    items.push(item);
    pending++;
    void accumulator.submit({ n }, { signal: item.signal }).then((result) => {
      pending--;
      item.settlements++;
      item.result = result;
    });
    item.joined = true;
  };

  const flush = (): void => {
    // An item whose submission is still being made is not before the flush.
    const before = items.filter((item) => item.joined);
    void accumulator.flush().then((result) => {
      if (!result.ok) return;
      const open = before.find((item) => item.result === undefined);
      if (open) problem(`flushed before item ${items.indexOf(open)}`);
    });
  };

  const close = (mode: CloseOptions["mode"]): void => {
    closeAsked = true;
    closings.push(
      Promise.resolve(accumulator.close({ mode })).then((result) => {
        if (!result.ok) return;
        closeResolved = true;
        if (running + compensating > 0) {
          problem(`closed while ${running} run, ${compensating} compensate`);
        }
      }),
    );
  };

  const reenter = (): void => {
    if (depth > 2 || quiet) return;
    depth++;
    const what = dice.below(10);
    if (what < 5) submit();
    else if (what === 5) dice.pick(signals).abort.abort();
    else if (what === 6) flush();
    else if (what === 7 && closes !== undefined && dice.oneIn(10)) {
      close(dice.oneIn(2) ? "drain" : "cancel-pending");
    } else if (what === 8) accumulator.snapshot();
    else [...ends][dice.below(ends.size + 1)]?.();
    depth--;
  };

  accumulator.subscribe(() => {
    if (dice.oneIn(20)) reenter();
    if (dice.oneIn(200)) throw new Error("listener");
  });

  const closeAt = closes === undefined ? Infinity : dice.below(250);
  for (let step = 0; step < 250; step++) {
    try {
      if (step === closeAt) close(closes);
      const what = dice.below(100);
      if (what < 45) submit();
      else if (what < 70) [...ends][dice.below(ends.size + 1)]?.();
      else if (what < 76) dice.pick(signals).abort.abort();
      else if (what < 88) {
        await clock.advance(dice.pick([0, 1, 10, 40, 100, 220]));
      } else if (what < 93) flush();
      else if (what < 95 && closeAsked) close("cancel-pending");
      else if (what >= 96) signals[dice.below(6)] = listenedSignal();
      if (dice.below(3) > 0) continue;
      await settle();
      check();
    } catch (error) {
      problem(`threw ${String(error)}`);
    }
  }

  quiet = true;
  await settle();
  for (let turn = 0; pending + ends.size > 0 && turn < 600; turn++) {
    for (const end of ends) end();
    await clock.advance(250);
    check();
  }
  if (pending > 0) return [...problems, `${pending} items stuck`];
  if (!closeAsked) close("drain");
  for (let turn = 0; turn < 20; turn++) {
    await clock.advance(250);
    for (const end of ends) end();
  }
  await Promise.race([Promise.all(closings), settle()]);

  const snapshot = accumulator.snapshot();
  if (snapshot.state !== "closed") problem(`stays ${snapshot.state}`);
  if (running + compensating + ends.size > 0) problem("user code still runs");
  if (snapshot.queued + snapshot.queuedWeight + snapshot.waitingForQueue > 0) {
    problem(`work stays: ${JSON.stringify(snapshot)}`);
  }
  if (clock.pendingTimers > 0) problem(`${clock.pendingTimers} timers stay`);
  if (rate.snapshot().inFlight + rate.snapshot().queued > 0) {
    problem("the controller keeps work");
  }
  const { succeeded, failed, cancelled, timedOut, rejected } = snapshot.totals;
  const total = succeeded + failed + cancelled + timedOut + rejected;
  if (total !== items.length) problem(`${total} of ${items.length} counted`);

  items.forEach((item, n) => {
    const { result, settlements, batches, afterClose } = item;
    if (settlements !== 1 || result === undefined) {
      problem(`item ${n} settled ${settlements} times`);
      return;
    }
    if (batches > 1) problem(`item ${n} is in ${batches} batches`);
    if (result.ok && (batches !== 1 || result.value !== `done ${n}`)) {
      problem(`item ${n} got ${String(result.value)} from ${batches}`);
    }
    if (isNeverRan(result) && batches > 0) {
      problem(`item ${n} ran and got ${result.error?.type}`);
    }
    if (afterClose && result.error?.type !== "controller-closed") {
      problem(`item ${n}, after close, got ${result.error?.type ?? "ok"}`);
    }
  });
  if (compensates) {
    for (const [batchId, ids] of called) {
      const gaveUp = ids.filter((n) =>
        RAN.has(itemAt(n).result?.error?.stage ?? ""),
      );
      const made = compensated.get(batchId) ?? [];
      if (String(gaveUp) !== String(made)) {
        problem(
          `${batchId} compensated [${String(made)}], not [${String(gaveUp)}]`,
        );
      }
    }
  }
  for (const it of signals) {
    if (!it.signal.aborted && it.held() !== 0) {
      problem(`a signal keeps ${it.held()} listeners`);
    }
  }
  return problems;
}

// AA and WAA: bounds, one batch per item, one outcome per call, close resolves
describe("random traffic on an accumulator", () => {
  it.each<[string, Variant]>([
    ["while it runs", {}],
    ["through a drain", { closes: "drain" }],
    ["through a cancelling close", { closes: "cancel-pending" }],
    ["behind a rate controller", { controller: "rate", closes: "drain" }],
    [
      "behind a throughput controller",
      { controller: "throughput", closes: "cancel-pending" },
    ],
  ])(
    "keeps every bound and loses no item %s",
    async (_, variant) => {
      for (const seed of seedList(25)) {
        const problems = await play(seed, variant);
        expect(problems.slice(0, 6), `seed ${seed}`).toEqual([]);
      }
    },
    seedTimeout(25),
  );
});
