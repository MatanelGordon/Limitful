/**
 * Property tests: `withRetry` around and inside a controller, and the deferred
 * retry queue, with aborts, closes and calls back from tasks and listeners.
 */
import { describe, expect, it } from "vitest";
import {
  type CloseOptions,
  type ControlledFunction,
  createDeferredRetryQueue,
  type DeferredRetryQueue,
  createRateController,
  createThroughputController,
  milliseconds,
  startWithin,
  type TaskContext,
  withRetry,
} from "../src/index.js";
import { diceFor } from "./support/hardening-random.js";
import { RateLedger } from "./support/hardening-ledger.js";
import { seedList, seedTimeout } from "./support/hardening-seeds.js";
import { SLIDING } from "./support/throughput.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

type Input = Readonly<{ n: number }>;
type Outcome = Readonly<{
  ok: boolean;
  error?: Readonly<{ type: string; errors?: readonly unknown[] }>;
}>;

type Call = {
  readonly signal: AbortSignal | undefined;
  result: Outcome | undefined;
  settlements: number;
  invocations: number;
  running: number;
};

type Shape = "around" | "inside" | "plain";

type Variant = Readonly<{
  /** The queue in front: the caller's own, or the deferred retry queue. */
  deferred?: boolean;
  shape: Shape;
  limit: "rate" | "throughput";
  closes?: CloseOptions["mode"] | undefined;
}>;

const MOST_CALLS = 120;

async function play(seed: number, variant: Variant): Promise<string[]> {
  const { closes, deferred = false, limit, shape } = variant;
  const dice = diceFor(seed);
  const clock = new VirtualClock(0);
  const problems: string[] = [];
  const problem = (text: string): void => {
    if (problems.length < 20) problems.push(`at ${clock.now()}: ${text}`);
  };

  const concurrency = 1 + dice.below(3);
  const attempts = 1 + dice.below(4);
  const maxQueued = 2 + dice.below(8);
  const period = dice.oneIn(3) ? 70 : undefined;
  const rule = {
    limit: 2 + dice.below(4),
    per: milliseconds(100),
    strategy: SLIDING,
  } as const;
  const owner = {
    clock,
    maxQueued,
    onListenerError: () => {},
    gracefulShutdownPeriod:
      period === undefined ? undefined : milliseconds(period),
    executionTimeout: dice.oneIn(3) ? milliseconds(90) : undefined,
    queueWaitTimeout: dice.oneIn(3) ? milliseconds(250) : undefined,
  };
  const controller =
    limit === "rate"
      ? createRateController({ ...owner, concurrency })
      : createThroughputController({ ...owner, ...rule });
  const ledger = new RateLedger(rule, 0);

  const calls: Call[] = [];
  const signals = Array.from({ length: 5 }, () => new AbortController());
  const ends = new Set<() => void>();
  let depth = 0;
  let quiet = false;
  let closeAsked = false;
  let queueClosed = false;
  let finished = 0;
  let accepted = 0;
  const closings: Promise<unknown>[] = [];

  const callAt = (n: number): Call => {
    const call = calls[n];
    if (call === undefined) throw new Error(`There is no call ${n}.`);
    return call;
  };

  const task = (
    { n }: Input,
    { signal }: TaskContext,
  ): Promise<string> | string => {
    const call = callAt(n);
    call.invocations++;
    call.running++;
    // Inside a controller, all attempts share the slot of one call.
    if (call.running > 1) problem(`call ${n} runs twice at once`);
    if (call.result !== undefined && !call.result.ok) {
      const { type } = call.result.error as { type: string };
      if (type !== "timed-out") problem(`call ${n} ran after ${type}`);
    }
    if (queueClosed) problem(`call ${n} ran after the queue closed`);
    if (dice.oneIn(12)) reenter();
    const how = dice.below(8);
    if (how === 0) {
      call.running--;
      throw new Error("sync");
    }
    return new Promise<string>((resolve, reject) => {
      const end = (): void => {
        if (!ends.delete(end)) return;
        call.running--;
        if (dice.oneIn(2)) reject(new Error("boom"));
        else resolve("ok");
      };
      ends.add(end);
      if (how === 1) signal.addEventListener("abort", end);
    });
  };

  const retry = {
    attempts,
    clock,
    ...(dice.oneIn(2)
      ? { delay: milliseconds(dice.pick([0, 20, 120])) }
      : {
          backoff: () => {
            if (dice.oneIn(20)) throw new Error("no delay");
            return milliseconds(dice.below(100));
          },
        }),
    onEvent: () => {
      if (dice.oneIn(8)) reenter();
      if (dice.oneIn(40)) throw new Error("listener");
    },
    onListenerError: () => {},
  };
  const priority =
    dice.oneIn(2) && shape === "around"
      ? {
          retryPriority: dice.oneIn(2)
            ? ({ type: "full" } as const)
            : ({ type: "probabilistic", probability: 0.5 } as const),
          random: () => dice.below(100) / 100,
        }
      : {};
  const wrapped = (shape === "around"
    ? withRetry(controller.wrap(task), { ...retry, ...priority })
    : shape === "inside"
      ? controller.wrapResult(withRetry(task, retry))
      : withRetry(task, retry)) as unknown as ControlledFunction<
    Input,
    string,
    object
  >;
  const { onEvent: _, ...queueRetry } = retry;
  const queue = (
    deferred
      ? createDeferredRetryQueue(
          // The queue sees at run time whether a controller wraps it.
          (shape === "around" ? controller.wrap(task) : task) as typeof task,
          {
            ...queueRetry,
            maxQueued,
            gracefulShutdownPeriod: owner.gracefulShutdownPeriod,
            onFinished: () => {
              finished++;
              if (dice.oneIn(6)) reenter();
              if (dice.oneIn(40)) throw new Error("listener");
            },
          },
        )
      : undefined
  ) as DeferredRetryQueue<Input, string, object> | undefined;
  queue?.subscribe(() => {
    if (dice.oneIn(12)) reenter();
  });

  controller.subscribe((event) => {
    if (event.type === "credits-spent") {
      for (const text of ledger.start(event.occurredAt, event.cost)) {
        problem(text);
      }
    }
    if (dice.oneIn(40)) reenter();
  });

  const newCall = (signal: AbortSignal | undefined): Input => {
    const n = calls.length;
    calls.push({
      signal,
      result: undefined,
      settlements: 0,
      invocations: 0,
      running: 0,
    });
    return { n };
  };
  const watch = (n: number, promise: PromiseLike<unknown>): void => {
    void promise.then((result) => {
      const call = callAt(n);
      call.settlements++;
      call.result = result as Outcome;
    });
  };
  const signalOf = (): AbortSignal | undefined =>
    dice.oneIn(3) ? dice.pick(signals).signal : undefined;

  const submit = (): void => {
    if (calls.length >= MOST_CALLS || quiet) return;
    const signal = signalOf();
    const input = newCall(signal);
    if (queue) {
      void queue.submit(input, { signal }).then((result) => {
        if (result.ok) {
          accepted++;
          watch(input.n, result.value.done);
        } else {
          const call = callAt(input.n);
          call.settlements++;
          call.result = result;
        }
      });
      return;
    }
    const extra =
      shape === "plain"
        ? {}
        : {
            priority: dice.oneIn(3) ? dice.below(5) : undefined,
            startDeadline: dice.oneIn(8)
              ? startWithin(milliseconds(dice.below(300)))
              : undefined,
          };
    watch(input.n, wrapped(input, { signal, ...extra }));
  };

  const map = (): void => {
    if (queue || calls.length + 8 > MOST_CALLS || quiet) return;
    const signal = signalOf();
    const first = calls.length;
    const inputs = Array.from({ length: 1 + dice.below(8) }, () =>
      newCall(signal),
    );
    wrapped
      .map(inputs, { signal })
      .forEach((promise, i) => watch(first + i, promise));
  };

  const close = (mode: CloseOptions["mode"]): void => {
    closeAsked = true;
    if (queue) {
      closings.push(
        Promise.resolve(queue.close({ mode })).then(() => {
          queueClosed = true;
        }),
      );
    } else if (shape !== "plain") {
      closings.push(Promise.resolve(controller.close({ mode })));
    }
  };

  const reenter = (): void => {
    if (depth > 2 || quiet) return;
    depth++;
    const what = dice.below(10);
    if (what < 4) submit();
    else if (what === 4) map();
    else if (what === 5) dice.pick(signals).abort();
    else if (what === 6 && closes !== undefined && dice.oneIn(10)) {
      close(dice.oneIn(2) ? "drain" : "cancel-pending");
    } else [...ends][dice.below(ends.size + 1)]?.();
    depth--;
  };

  const check = (): void => {
    const { inFlight, queued } = controller.snapshot();
    if (queued > maxQueued) problem(`${queued} of ${maxQueued} queued`);
    if (limit === "rate" && inFlight > concurrency) {
      problem(`${inFlight} of ${concurrency} in flight`);
    }
    if (limit === "rate" && shape !== "plain" && ends.size > concurrency) {
      problem(`${ends.size} tasks of ${concurrency}`);
    }
    if (shape !== "plain" && limit === "rate") {
      if (queued > 0 && inFlight < concurrency) problem("stalls");
    }
    if (queue) {
      const { running, waiting, totals } = queue.snapshot();
      if (running + waiting > maxQueued) {
        problem(`${running + waiting} of ${maxQueued} jobs held`);
      }
      const ended = totals.succeeded + totals.failed + totals.cancelled;
      if (ended + running + waiting !== totals.accepted) {
        problem(`lost a job: ${JSON.stringify(totals)}`);
      }
    }
    calls.forEach((call, n) => {
      if (call.signal?.aborted && call.result === undefined) {
        problem(`call ${n} waits although it was aborted`);
      }
    });
  };

  const closeAt = closes === undefined ? Infinity : dice.below(160);
  for (let step = 0; step < 160; step++) {
    try {
      if (step === closeAt) close(closes);
      const what = dice.below(100);
      if (what < 30) submit();
      else if (what < 35) map();
      else if (what < 65) [...ends][dice.below(ends.size + 1)]?.();
      else if (what < 72) dice.pick(signals).abort();
      else if (what < 92) {
        await clock.advance(dice.pick([0, 1, 20, 60, 130, 300]));
      } else if (what < 94 && closeAsked) close("cancel-pending");
      else if (what >= 96) signals[dice.below(5)] = new AbortController();
      if (dice.below(3) > 0) continue;
      await settle();
      check();
    } catch (error) {
      problem(`threw ${String(error)}`);
    }
  }

  quiet = true;
  await settle();
  const open = () => calls.filter((call) => call.result === undefined).length;
  for (let turn = 0; open() + ends.size > 0 && turn < 1_000; turn++) {
    for (const end of ends) end();
    await clock.advance(1_000);
    check();
  }
  if (open() > 0) return [...problems, `${open()} calls stuck`];
  if (!closeAsked && queue) close("drain");
  closings.push(Promise.resolve(controller.close()));
  let isAllClosed = false;
  void Promise.all(closings).then(() => {
    isAllClosed = true;
  });
  await clock.advance(5_000);
  if (!isAllClosed) problem("a close never resolves");
  if (clock.pendingTimers > 0) problem(`${clock.pendingTimers} timers stay`);
  const end = controller.snapshot();
  if (end.inFlight + end.queued > 0 || end.state !== "closed") {
    problem(`work stays: ${JSON.stringify(end)}`);
  }
  if (queue && finished !== accepted) {
    problem(`${accepted} accepted, ${finished} finished`);
  }
  calls.forEach((call, n) => {
    const { invocations, result, settlements } = call;
    if (settlements !== 1) problem(`call ${n} settled ${settlements} times`);
    if (invocations > attempts) {
      problem(`call ${n} made ${invocations} of ${attempts} attempts`);
    }
    if (result?.ok && invocations === 0) problem(`call ${n} succeeded unrun`);
    if ((result?.error?.errors?.length ?? 0) > attempts) {
      problem(`call ${n} reports too many errors`);
    }
  });
  return problems;
}

const CASES: readonly Variant[] = (
  [
    { shape: "around", limit: "rate" },
    { shape: "around", limit: "throughput" },
    { shape: "inside", limit: "rate" },
    { shape: "inside", limit: "throughput" },
    { shape: "plain", limit: "rate" },
    { shape: "around", limit: "rate", deferred: true },
    { shape: "around", limit: "throughput", deferred: true },
    { shape: "plain", limit: "rate", deferred: true },
  ] as const
).flatMap((it) =>
  ([undefined, "drain", "cancel-pending"] as const).map((closes) => ({
    ...it,
    closes,
  })),
);

// RD: attempts stay bounded, limits hold, every call ends once, close resolves
describe("random retries", () => {
  it.each(CASES)(
    "lose no call: %o",
    async (variant) => {
      for (const seed of seedList(8)) {
        const problems = await play(seed, variant);
        expect(problems.slice(0, 6), `seed ${seed}`).toEqual([]);
      }
    },
    seedTimeout(8),
  );
});
