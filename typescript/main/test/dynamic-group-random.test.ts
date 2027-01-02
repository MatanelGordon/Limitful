import { describe, expect, it } from "vitest";
import {
  type CloseOptions,
  createDynamicGroupController,
  createInMemorySynchronization,
  type DynamicGroupConfiguration,
  type DynamicGroupEvent,
  milliseconds,
  type TaskContext,
} from "../src/index.js";
import { manualPolicy } from "./support/adaptive.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";
import { seedList, seedTimeout } from "./support/hardening-seeds.js";

type Input = Readonly<{ id: number; tenant: string; share: string }>;
type Random = (below: number) => number;
type Variant = Readonly<{
  globalConcurrency?: number;
  maxActiveGroups: number;
  mode?: CloseOptions["mode"];
  period?: number;
}>;

const TTL = 120;
const STEPS = 400;
const SEEDS = 12;

/** A small generator, so that a failure can be repeated. */
const randomFrom = (seed: number): Random => {
  let state = seed;
  return (below) => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    return Math.floor((state / 2_147_483_648) * below);
  };
};

const pick = <Item>(items: readonly Item[], random: Random): Item => {
  const item = items[random(items.length)];
  if (item === undefined) throw new Error("There is nothing to pick from.");
  return item;
};

const WINDOW = {
  limit: 2,
  per: milliseconds(100),
  strategy: { type: "sliding-window" },
  maxQueued: 3,
} as const;

/** Every way to configure a group, one for each key. */
const configurations = (
  clock: VirtualClock,
): ReadonlyMap<string, DynamicGroupConfiguration> => {
  const provider = createInMemorySynchronization({ clock });
  return new Map<string, DynamicGroupConfiguration>([
    ["one", { limit: 1, maxQueued: 2 }],
    [
      "waits",
      { limit: 2, maxQueued: 3, overflow: { type: "wait", maxWaiting: 2 } },
    ],
    [
      "__proto__",
      { limit: 2, maxQueued: 2, queueWaitTimeout: milliseconds(70) },
    ],
    ["", { limit: 1, maxQueued: 4, executionTimeout: milliseconds(90) }],
    ["window", WINDOW],
    ["late", { ...WINDOW, limit: 3, queueWaitTimeout: milliseconds(500) }],
    [
      "bucket",
      {
        ...WINDOW,
        per: milliseconds(150),
        strategy: { type: "token-bucket", capacity: 3, initialTokens: 1 },
        overflow: {
          type: "wait",
          maxWaiting: 3,
          preAdmissionTimeout: milliseconds(80),
        },
      },
    ],
    ["clock", { limit: 1, maxQueued: 3, clock }],
    ["adapts", { limit: 2, maxQueued: 3, adaptive: manualPolicy().policy }],
    [
      "shared",
      { limit: 2, maxQueued: 3, synchronization: provider.scope("shared") },
    ],
    [
      "shared window",
      { ...WINDOW, synchronization: provider.scope("shared window") },
    ],
  ]);
};

/** Random calls, also from inside listeners, resolvers and tasks, with every promise checked. */
async function play(seed: number, variant: Variant) {
  const { globalConcurrency, maxActiveGroups, mode, period } = variant;
  const random = randomFrom(seed);
  const clock = new VirtualClock();
  const groups = configurations(clock);
  const keys = Array.from(groups.keys());
  const problems: string[] = [];
  /** Running tasks, with how to end them. */
  const running = new Map<number, { key: string; end: () => void }>();
  const startsOf = new Map<string, number[]>();
  const live = new Set<string>();
  const queued = new Set<string>();
  const calls: Promise<unknown>[] = [];
  const keyOf = new Map<string, string>();
  let pending = 0;
  let started = 0;
  let announced = 0;
  /** Jobs that had their turn and whose task has not been called. */
  const uncalled = new Set<string>();
  /** Those that ended before it was. */
  let skipped = 0;
  let isClosing = false;
  const runningIn = (key: string): number =>
    Array.from(running.values()).filter((it) => it.key === key).length;

  const controller = createDynamicGroupController<Input>({
    groupBy: ({ id, tenant }) => {
      if (id % 53 === 7) throw new Error("no group");
      return tenant;
    },
    configureGroup: (key) => {
      const dice = random(12);
      if (dice === 0) throw new Error("no configuration");
      if (dice === 1) callAgain(pick(keys, random));
      if (dice === 2) callAgain(key);
      return groups.get(key) as DynamicGroupConfiguration;
    },
    idleTimeToLive: milliseconds(TTL),
    maxActiveGroups,
    clock,
    globalConcurrency,
    gracefulShutdownPeriod:
      period === undefined ? undefined : milliseconds(period),
  });

  const task = (
    { tenant: key }: Input,
    { jobId }: TaskContext,
  ): Promise<string> => {
    const turn = started++;
    if (!uncalled.delete(jobId)) problems.push(`${jobId} had no turn`);
    startsOf.set(key, [...(startsOf.get(key) ?? []), clock.now()]);
    if (random(15) === 0) callAgain(pick(keys, random));
    return new Promise((resolve, reject) => {
      const end = (): void => {
        running.delete(turn);
        if (random(6) === 0) reject(new Error("boom"));
        else resolve("ok");
      };
      running.set(turn, { key, end });
      const { limit, per } = groups.get(key) as DynamicGroupConfiguration;
      if (per === undefined && runningIn(key) > limit) {
        problems.push(`"${key}" runs ${runningIn(key)}`);
      }
      if (running.size > (globalConcurrency ?? Infinity)) {
        problems.push(`${running.size} run in all`);
      }
    });
  };
  const plain = controller.wrap(task);
  const sharing = controller.wrap(task, { shareJobBy: (it) => it.share });
  const unique = controller.wrap(task, { deduplicateBy: (it) => it.share });

  const nextInput = (tenant: string): Input => {
    const id = keyOf.size;
    keyOf.set(String(id), id % 53 === 7 ? "" : tenant);
    return { id, tenant, share: `s${random(3)}` };
  };
  const watch = (promise: PromiseLike<unknown>): void => {
    pending++;
    calls.push(Promise.resolve(promise).finally(() => pending--));
  };
  let depth = 0;
  const callAgain = (key: string): void => {
    if (depth > 2) return;
    depth++;
    const input = nextInput(key);
    watch(plain(input, { id: String(input.id) }));
    depth--;
  };

  controller.subscribe((event: DynamicGroupEvent) => {
    const { group } = event as { group?: string };
    if (event.type === "job-queued") queued.add(event.jobId);
    if (event.type === "job-started" || event.type === "job-finished") {
      queued.delete(event.jobId);
    }
    if (event.type === "job-started") {
      announced++;
      uncalled.add(event.jobId);
    } else if (event.type === "job-finished" && uncalled.has(event.jobId)) {
      // It ended between its turn and its task, so the stage must allow for both.
      const { error } = event;
      const stage = error && "stage" in error ? error.stage : undefined;
      if (stage !== "executing" && stage !== "execution") {
        problems.push(`${event.jobId} ended as ${stage} without its task`);
      }
      uncalled.delete(event.jobId);
      skipped++;
    }
    if (event.type === "group-created") {
      if (live.has(event.group)) problems.push(`"${group}" created twice`);
      live.add(event.group);
      if (live.size > maxActiveGroups) problems.push(`${live.size} groups`);
    } else if (event.type === "group-evicted") {
      if (!live.delete(event.group)) problems.push(`"${group}" evicted twice`);
      if (runningIn(event.group) > 0) problems.push(`"${group}" evicted busy`);
      if (event.idleForMs < TTL) problems.push(`idle for ${event.idleForMs}`);
    } else if (
      event.type === "job-queued" ||
      event.type === "job-started" ||
      event.type === "slot-acquired" ||
      event.type === "credits-spent"
    ) {
      const expected = keyOf.get(event.jobId);
      if (expected !== undefined && group !== expected) {
        problems.push(`${event.type} of "${expected}" names "${group}"`);
      }
      if (!isClosing && !live.has(group ?? "nobody")) {
        problems.push(`${event.type} while "${group}" does not exist`);
      }
    }
    if (random(40) === 0) callAgain(pick(keys, random));
  });

  const aborts: AbortController[] = [];
  const signal = (): AbortSignal => {
    const abort = random(4) === 0 ? aborts.at(-1) : undefined;
    if (abort === undefined) aborts.push(new AbortController());
    return (aborts.at(-1) as AbortController).signal;
  };
  const act = async (): Promise<void> => {
    const dice = random(100);
    if (dice < 38) {
      const input = nextInput(pick(keys, random));
      const options = { id: String(input.id), signal: signal() };
      const run = pick([plain, plain, plain, sharing, unique], random);
      const priority = random(4) === 0 ? random(11) - 5 : 0;
      watch(run(input, run === sharing ? options : { ...options, priority }));
    } else if (dice < 45) {
      const items = Array.from({ length: 1 + random(8) }, () => ({
        ...nextInput(pick(random(3) === 0 ? keys : keys.slice(0, 3), random)),
        id: 0,
      }));
      for (const it of plain.map(items, { signal: signal() })) watch(it);
    } else if (dice < 75) {
      if (running.size > 0) pick(Array.from(running.values()), random).end();
    } else if (dice < 82) {
      if (aborts.length > 0) pick(aborts, random).abort();
    } else if (dice < 92) {
      await clock.advance(pick([1, 10, 30, 60, 130, 400], random));
    } else {
      const group = pick(keys, random);
      controller.canStartNow({ group });
      controller.estimateStart({ group, priority: 1 });
    }
  };
  const check = (): void => {
    const snapshot = controller.snapshot();
    const { activeGroups, inFlight } = snapshot;
    if (activeGroups > maxActiveGroups) problems.push(`has ${activeGroups}`);
    if (inFlight !== running.size) {
      problems.push(`counts ${inFlight} of ${running.size} tasks`);
    }
    if (snapshot.queued !== queued.size) {
      problems.push(`counts ${snapshot.queued} of ${queued.size} queued`);
    }
  };

  const closeAt = mode === undefined ? Infinity : 200 + random(200);
  let isOpen = true;
  for (let step = 0; step < STEPS; step++) {
    if (step === closeAt) {
      isClosing = true;
      isOpen = false;
      void controller.close({ mode });
    }
    await act();
    if (random(3) > 0) continue;
    await settle();
    check();
  }
  // No more calls from user code: the last ones would never end.
  depth = Infinity;
  // Nothing but the end of the tasks and the passing of time is needed now.
  for (let turn = 0; pending + running.size > 0 && turn < 400; turn++) {
    for (const { end } of Array.from(running.values())) end();
    await clock.advance(250);
    check();
  }
  if (pending > 0) return { problems: [...problems, `${pending} stuck`] };
  if (isOpen) {
    await clock.advance(5_000);
    if (live.size > 0) problems.push(`${live.size} groups stay`);
    if (clock.pendingTimers > 0) problems.push("a timer stays while idle");
    isClosing = true;
    void controller.close();
  }
  await clock.advance(1_000);
  if (controller.snapshot().state !== "closed") problems.push("stays open");
  if (clock.pendingTimers > 0) problems.push("a timer stays after the close");
  expect(controller.snapshot()).toMatchObject({
    state: "closed",
    activeGroups: 0,
    inFlight: 0,
    queued: 0,
    waitingForQueue: 0,
    totals: { started: announced },
  });
  expect(started + skipped).toBe(announced);

  for (const [key, times] of startsOf) {
    const { limit, per, strategy } = groups.get(
      key,
    ) as DynamicGroupConfiguration;
    if (per === undefined || per === null) continue;
    const spread = strategy?.type === "token-bucket" ? strategy.capacity : 0;
    // A window allows `limit` starts per period, and a bucket also its capacity.
    for (const [first, start] of times.entries()) {
      const end = start + per;
      const count = times.slice(first).filter((at) => at < end).length;
      if (count > limit + spread) problems.push(`"${key}" starts ${count}`);
    }
  }
  return { problems };
}

describe("random traffic with calls from user code", () => {
  it.each<[string, Variant]>([
    ["no limit across groups", { maxActiveGroups: 5 }],
    ["a limit across groups", { maxActiveGroups: 5, globalConcurrency: 3 }],
    ["room for all groups", { maxActiveGroups: 20, globalConcurrency: 2 }],
    ["one group", { maxActiveGroups: 1 }],
    ["one slot", { maxActiveGroups: 2, globalConcurrency: 1 }],
    ["a drain", { maxActiveGroups: 6, globalConcurrency: 3, mode: "drain" }],
    [
      "a drain with a period",
      { maxActiveGroups: 6, mode: "drain", period: 300 },
    ],
    [
      "a cancelling close",
      { maxActiveGroups: 4, globalConcurrency: 2, mode: "cancel-pending" },
    ],
    [
      "a cancelling close with a period",
      {
        maxActiveGroups: 8,
        globalConcurrency: 4,
        mode: "cancel-pending",
        period: 200,
      },
    ],
  ])(
    "keeps limits, order and every job with %s",
    async (_, variant) => {
      for (const seed of seedList(SEEDS)) {
        const { problems } = await play(seed * 7, variant);
        expect(problems.slice(0, 5), `seed ${seed}`).toEqual([]);
      }
    },
    seedTimeout(SEEDS),
  );
});
