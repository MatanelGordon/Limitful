// INV-12: every function that withRetry and the deferred retry queue take
// from their user, failing in every way or calling back into the library.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  type CallOptions,
  createDeferredRetryQueue,
  createRateController,
  type DeferredRetryQueue,
  exponentialBackoffPolicy,
  milliseconds,
  type RateController,
  type Result,
  type TaskContext,
  withRetry,
} from "../src/index.js";
import {
  GARBAGE,
  track,
  type Tracked,
  watchProcess,
  throwBare,
} from "./support/hardening-faults.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

let watch: ReturnType<typeof watchProcess>;
beforeEach(() => {
  watch = watchProcess();
});
afterEach(async () => {
  expect((await watch.stop()).map(String), "would crash Node").toEqual([]);
});

const boom = (): never => {
  throw new Error("boom");
};

type Settled = Result<unknown, Readonly<{ type: string }>>;
type Input = Readonly<{ id: number }>;
type Call = (input: Input, options?: CallOptions) => PromiseLike<Settled>;

/** Everything a case works with. */
type World = {
  readonly clock: VirtualClock;
  readonly calls: Tracked<Settled>[];
  readonly signal: AbortController;
  readonly controller: RateController | undefined;
  queue: DeferredRetryQueue<Input, unknown, object> | undefined;
  submit: (id: number) => void;
  isArmed: boolean;
  running: number;
  peak: number;
};

const REENTRIES: Readonly<Record<string, (world: World) => void>> = {
  "closes the controller with drain": (world) => void world.controller?.close(),
  "closes the controller with cancel-pending": (world) =>
    void world.controller?.close({ mode: "cancel-pending" }),
  "closes the retry queue with drain": (world) => void world.queue?.close(),
  "closes the retry queue with cancel-pending": (world) =>
    void world.queue?.close({ mode: "cancel-pending" }),
  "submits another call": (world) => {
    if (world.calls.length < 16) world.submit(200 + world.calls.length);
  },
  "aborts the shared signal": (world) => world.signal.abort(),
};

const FAULTS: Readonly<Record<string, () => unknown>> = {
  throws: boom,
  "throws what is no error": throwBare,
  rejects: () => Promise.reject(new Error("rejected")),
  ...Object.fromEntries(
    GARBAGE.map(({ name, value }) => [`returns ${name}`, () => value]),
  ),
};

const VOID_FAULTS: Readonly<Record<string, () => unknown>> = {
  throws: boom,
  "throws what is no error": throwBare,
  rejects: () => Promise.reject(new Error("rejected")),
};

type Name =
  | "task"
  | "classify"
  | "backoff"
  | "random"
  | "onEvent"
  | "onListenerError"
  | "onFinished"
  | "listener"
  | "abort listener";

const SHAPES = [
  "withRetry",
  "withRetry around a controller",
  "a retry queue",
  "a retry queue around a controller",
] as const;
type Shape = (typeof SHAPES)[number];

/** A shape without a controller, or a queue, has none to close. */
const reentriesOf = (shape: Shape): string[] =>
  Object.keys(REENTRIES).filter(
    (it) =>
      (!it.startsWith("closes the controller") ||
        shape.endsWith("controller")) &&
      (!it.startsWith("closes the retry queue") ||
        shape.startsWith("a retry queue")),
  );

/** Runs ten calls of one shape with one function of the user misbehaving. */
async function run(shape: Shape, name: Name, fault: string): Promise<void> {
  const note = `${shape}: ${name} ${fault}`;
  const clock = new VirtualClock();
  const isQueue = shape.startsWith("a retry queue");
  const controller = shape.endsWith("controller")
    ? createRateController({ concurrency: 2, maxQueued: 20, clock })
    : undefined;
  const open: (() => void)[] = [];
  const attempts = new Map<number, number>();
  const world: World = {
    clock,
    calls: [],
    signal: new AbortController(),
    controller,
    queue: undefined,
    submit: () => {},
    isArmed: true,
    running: 0,
    peak: 0,
  };

  let isActing = false;
  let called = 0;
  /** The user's version of one of the functions, if it is the one at fault. */
  const user =
    <Args extends unknown[]>(
      which: Name,
      real: (...args: Args) => unknown,
    ): ((...args: Args) => unknown) =>
    (...args) => {
      if (which !== name || !world.isArmed || isActing) return real(...args);
      called++;
      const reentry = REENTRIES[fault];
      if (reentry === undefined) {
        return { ...FAULTS, ...VOID_FAULTS }[fault]?.();
      }
      isActing = true;
      try {
        reentry(world);
        return real(...args);
      } finally {
        isActing = false;
      }
    };

  // Every call fails once, and every third one every time.
  const onAbort = user("abort listener", () => {});
  const work = user("task", async ({ id }: Input, context: TaskContext) => {
    context.signal.addEventListener("abort", () => onAbort());
    const attempt = (attempts.get(id) ?? 0) + 1;
    attempts.set(id, attempt);
    world.peak = Math.max(world.peak, ++world.running);
    await new Promise<void>((resolve) => open.push(resolve));
    world.running--;
    if (attempt === 1 || id % 3 === 0) throw new Error(`attempt ${attempt}`);
    return id;
  }) as (input: Input, context: TaskContext) => Promise<number>;
  const task = controller === undefined ? work : controller.wrap(work);

  const options = {
    attempts: 3,
    clock,
    random: user("random", () => 0.5) as () => number,
    backoff: user(
      "backoff",
      exponentialBackoffPolicy({
        base: milliseconds(100),
        max: milliseconds(400),
        jitter: true,
      }),
    ) as () => never,
    classify: user("classify", () => ({
      type: "transient-failure",
    })) as () => never,
    onListenerError: user("onListenerError", () => {}),
    ...(controller === undefined
      ? {}
      : {
          retryPriority: { type: "probabilistic", probability: 0.5 } as const,
        }),
  };
  const onEvent = user("onEvent", (_event?: unknown) => {
    if (name === "onListenerError") boom();
  });

  if (isQueue) {
    const queue = (createDeferredRetryQueue as (...args: unknown[]) => unknown)(
      task,
      { ...options, maxQueued: 20, onFinished: user("onFinished", () => {}) },
    ) as DeferredRetryQueue<Input, unknown, object>;
    world.queue = queue;
    queue.subscribe((event) => onEvent(event) as never);
    queue.subscribe(user("listener", () => {}));
    world.submit = (id) => {
      void queue
        .submit({ id }, id % 4 === 2 ? { signal: world.signal.signal } : {})
        .then((accepted) => {
          if (!accepted.ok) return;
          world.calls.push(track(accepted.value.done as PromiseLike<Settled>));
        });
    };
  } else {
    const retried = (withRetry as (...args: unknown[]) => Call)(task, {
      ...options,
      onEvent,
    });
    world.submit = (id) => {
      world.calls.push(
        track(
          retried(
            { id },
            id % 4 === 2 ? { signal: world.signal.signal } : undefined,
          ),
        ),
      );
    };
  }

  for (let id = 1; id <= 10; id++) world.submit(id);
  if (name === "abort listener") {
    await settle();
    world.signal.abort();
    void controller?.close({ mode: "cancel-pending" });
    void world.queue?.close({ mode: "cancel-pending" });
  }
  const drive = async (until: () => boolean): Promise<void> => {
    for (let turn = 0; turn < 80; turn++) {
      await settle();
      if (until()) return;
      for (const resolve of open.splice(0)) resolve();
      await clock.advance(250);
    }
  };
  const isSettled = () => world.calls.every((it) => it.settled > 0);
  await drive(isSettled);
  expect(
    world.calls.map((it) => it.settled),
    `${note}: every call settles once`,
  ).toEqual(world.calls.map(() => 1));
  for (const { rejection } of world.calls) {
    expect(rejection, `${note}: a call rejected`).toBeUndefined();
  }
  if (controller !== undefined) {
    expect(world.peak, `${note}: limit exceeded`).toBeLessThanOrEqual(2);
  }

  world.isArmed = false;
  await drive(() => world.running === 0);
  const isRunning =
    (world.queue?.snapshot().state ?? "running") === "running" &&
    (controller?.snapshot().state ?? "running") === "running";
  if (isRunning) {
    const before = world.calls.length;
    world.submit(101);
    world.submit(103);
    await drive(() => world.calls.length === before + 2 && isSettled());
    expect(
      world.calls.slice(before).map((it) => it.value?.ok),
      `${note}: capacity did not come back`,
    ).toEqual([true, true]);
  }
  for (const owner of [world.queue, controller]) {
    if (owner === undefined) continue;
    const closed = track(owner.close());
    await drive(() => closed.settled > 0);
    expect(closed.settled, `${note}: close() did not resolve`).toBe(1);
  }
  if (world.queue !== undefined) {
    const { running, waiting, totals } = world.queue.snapshot();
    expect([running, waiting], note).toEqual([0, 0]);
    expect(totals.succeeded + totals.failed + totals.cancelled, note).toBe(
      totals.accepted,
    );
  }
  await clock.advance(60_000);
  expect(clock.pendingTimers, `${note}: a timer is left`).toBe(0);
  expect(called, `${note}: the fault was never called`).toBeGreaterThan(0);
}

describe.each(SHAPES)("%s, an abort listener of a task", (shape) => {
  it.each(reentriesOf(shape))("that %s", async (fault) => {
    await run(shape, "abort listener", fault);
  });
});

describe.each(SHAPES)("%s", (shape) => {
  const isQueue = shape.startsWith("a retry queue");
  const functions: readonly Name[] = [
    "task",
    "classify",
    "backoff",
    "random",
    ...(isQueue ? (["onFinished", "listener"] as const) : []),
    "onEvent",
    "onListenerError",
  ];

  describe.each(functions)("%s", (name) => {
    const isVoid = /^on|listener/.test(name);
    const faults = [
      ...Object.keys(isVoid ? VOID_FAULTS : FAULTS),
      ...reentriesOf(shape),
    ];
    it.each(faults)("that %s", async (fault) => {
      await run(shape, name, fault);
    });
  });
});
