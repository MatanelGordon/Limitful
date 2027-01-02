import { describe, expect, it } from "vitest";
import {
  type AdaptiveCapacityPolicy,
  type AdaptiveEvent,
  type CapacityProposal,
  createAdaptivePolicy,
  createDefaultOverclockPolicy,
  createThroughputController,
  milliseconds,
  minutes,
  seconds,
  type ThroughputStrategy,
} from "../src/index.js";
import { recordEvents } from "./support/tasks.js";
import { VirtualClock } from "./support/virtual-clock.js";
import { seedList } from "./support/hardening-seeds.js";

/** A whole number from 0 up to `below`, the same every time for one seed. */
const randomFrom = (seed: number) => {
  let state = seed;
  return (below: number): number => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    // The low bits of this generator repeat quickly.
    return Math.floor((state / 2_147_483_648) * below);
  };
};
type Random = ReturnType<typeof randomFrom>;

const pick = <Value>(random: Random, values: readonly Value[]): Value =>
  values.at(random(values.length)) as Value;

const LIMIT = 30;
const NOMINAL = 10;
const CAPACITY = 12;

type Kind = Readonly<{
  name: string;
  strategy: ThroughputStrategy;
  smooth?: boolean;
}>;

const KINDS: readonly Kind[] = [
  { name: "sliding window", strategy: { type: "sliding-window" } },
  {
    name: "smooth sliding window",
    strategy: { type: "sliding-window" },
    smooth: true,
  },
  { name: "fixed window", strategy: { type: "fixed-window" } },
  {
    name: "token bucket",
    strategy: { type: "token-bucket", capacity: CAPACITY },
  },
];

const PERIODS = {
  "1 s": seconds(1),
  "10 s": seconds(10),
  "1 min": minutes(1),
  "1 h": minutes(60),
};

const proposalFrom = (random: Random): CapacityProposal => {
  const roll = random(10);
  if (roll < 2) return { type: "keep", reason: "steady" };
  if (roll < 3) return { type: "nominal", reason: "custom" };
  const capacity = roll < 7 ? LIMIT : random(450) / 10 - 2;
  return { type: "set", capacity, reason: "custom" };
};

function policyFrom(random: Random, per: number) {
  const timing = {
    every: milliseconds(per / pick(random, [4, 20, 50])),
    enterAfter: milliseconds(per / (random(20) + 1)),
    overclockFor: milliseconds((per * (random(12) + 1)) / 4),
    cooldown: milliseconds(per / (random(10) + 1)),
  };
  const policy: AdaptiveCapacityPolicy =
    random(2) === 0
      ? createDefaultOverclockPolicy({
          nominal: NOMINAL,
          exitAfter: milliseconds(per / 10),
          ...timing,
        })
      : createAdaptivePolicy({
          nominal: NOMINAL,
          ...timing,
          initialState: {},
          decide: (state) => ({ state, proposal: proposalFrom(random) }),
        });
  return { policy, ...timing };
}

type Start = Readonly<{ at: number; cost: number; effective: number }>;
type Change = Extract<AdaptiveEvent, { type: "capacity-changed" }>;
type Raise = Readonly<{ at: number; from: number; spent: number }>;

/** Runs one random history and records every start and change of capacity. */
async function simulate(
  { smooth = false, strategy }: Kind,
  per: number,
  random: Random,
  isOnTime: boolean,
) {
  const { policy, cooldown, overclockFor } = policyFrom(random, per);
  const clock = new VirtualClock(0);
  const controller = createThroughputController({
    limit: LIMIT,
    per: milliseconds(per),
    strategy,
    smooth,
    maxQueued: 100_000,
    clock,
    adaptive: policy,
  });
  const { events } = recordEvents(controller);
  const starts: Start[] = [];
  const submitted: number[] = [];
  // Events come in the order of the decisions. The task itself runs a moment
  // after its start, when the limit may have changed again.
  let effective = NOMINAL;
  controller.subscribe((event) => {
    if (event.type === "capacity-changed") effective = event.effectiveCapacity;
    if (event.type !== "credits-spent") return;
    starts.push({ at: event.occurredAt, cost: event.cost, effective });
  });
  let ran = 0;
  const run = controller.wrap((_: { cost: number }) => {
    ran++;
  });
  const hasCosts = random(3) === 0;
  const submit = (jobs: number): void => {
    for (let turn = 0; turn < jobs; turn++) {
      const cost = hasCosts && random(8) === 0 ? random(CAPACITY) + 1 : 1;
      submitted.push(clock.now());
      void run({ cost }, { cost });
    }
  };
  const expectAwake = async (): Promise<void> => {
    const { nextStartIn, queued } = controller.snapshot();
    if (queued === 0 || hasCosts || nextStartIn !== 0) return;
    // A job may start now, so the timer for it is due within a millisecond.
    const before = starts.length;
    await clock.advance(1);
    expect(starts.length).toBeGreaterThan(before);
  };
  for (let phase = 0; phase < 8; phase++) {
    // Nothing, half of nominal, just above it, above the ceiling, or one burst.
    const load = pick(random, [0, 5, 11, 40, 0]);
    if (load === 0) submit(random(40));
    for (let step = 0; step < 10; step++) {
      submit(Math.round((load * random(20)) / 100));
      const pause = (per * (random(20) + 1)) / 100;
      if (!isOnTime && random(4) === 0) {
        // The timers are late, and a call arrives before any of them.
        clock.skip(pause);
        submit(1);
      }
      await clock.advance(pause);
      if (isOnTime) await expectAwake();
    }
  }
  await clock.advance((controller.snapshot().queued + 2) * 2 * per);
  const changes = events.filter(
    (it): it is Change => it.type === "capacity-changed",
  );
  expect(controller.snapshot().queued).toBe(0);
  expect(starts).toHaveLength(submitted.length);
  expect(ran).toBe(submitted.length);
  const isPlain = !hasCosts && !smooth;
  return { changes, cooldown, isPlain, overclockFor, per, starts, submitted };
}

type History = Awaited<ReturnType<typeof simulate>>;

/** Credits that count at `at`, with the starts that come first at that time. */
const spentAt = (
  { per, starts }: History,
  isFixed: boolean,
  at: number,
  until = Infinity,
): number => {
  const from = isFixed ? Math.floor(at / per) * per : at - per;
  return starts
    .slice(0, until)
    .filter((it) => it.at <= at && (isFixed ? it.at >= from : it.at > from))
    .reduce((sum, { cost }) => sum + cost, 0);
};

function expectWindows(history: History, isFixed: boolean): void {
  const { changes, per, starts } = history;
  const raises = changes
    .filter((it) => it.effectiveCapacity > it.previousCapacity)
    .map(({ occurredAt: at, previousCapacity }): Raise => ({
      at,
      // Up to nominal the credits are free at once. The rest is held back.
      from: Math.max(previousCapacity, NOMINAL),
      // Starts at the moment of the raise may come before or after it.
      spent: spentAt(history, isFixed, at),
    }));
  for (const [index, { at, cost, effective }] of starts.entries()) {
    const spent = spentAt(history, isFixed, at, index + 1);
    // A job that costs more than a lowered limit runs on its own.
    if (spent === cost) continue;
    expect(spent, `credits at ${at}`).toBeLessThanOrEqual(effective);
    for (const raise of raises) {
      const end = isFixed
        ? (Math.floor(raise.at / per) + 1) * per
        : raise.at + per;
      if (at <= raise.at || at >= end) continue;
      expect(spent, `after the raise at ${raise.at}`).toBeLessThanOrEqual(
        Math.max(raise.from, raise.spent),
      );
    }
  }
}

/** A return to nominal starts all that nominal allows, if so much is queued. */
function expectRecovery(history: History, isFixed: boolean): number {
  const { changes, isPlain, starts, submitted } = history;
  if (!isPlain) return 0;
  const recoveries = changes.filter(
    (it) =>
      it.previousCapacity < NOMINAL &&
      it.effectiveCapacity >= NOMINAL &&
      submitted.filter((at) => at <= it.occurredAt).length >
        starts.filter(({ at }) => at <= it.occurredAt).length,
  );
  for (const { occurredAt: at } of recoveries) {
    const spent = spentAt(history, isFixed, at);
    expect(spent, `recovery at ${at}`).toBeGreaterThanOrEqual(NOMINAL);
  }
  return recoveries.length;
}

/** Repeats the history on the simplest possible bucket. */
function expectBucket({ changes, per, starts }: History): void {
  let tokens = CAPACITY;
  let limit = NOMINAL;
  let now = 0;
  let next = 0;
  const refill = (at: number): void => {
    tokens = Math.min(CAPACITY, tokens + ((at - now) * limit) / per);
    now = at;
  };
  for (const { at, cost } of starts) {
    for (; (changes[next]?.occurredAt ?? Infinity) <= at; next++) {
      const { effectiveCapacity, occurredAt } = changes.at(next) as Change;
      refill(occurredAt);
      limit = effectiveCapacity;
    }
    refill(at);
    tokens -= cost;
    expect(tokens, `tokens at ${at}`).toBeGreaterThan(-0.01);
  }
}

function expectTimeBox(history: History, isOnTime: boolean): void {
  const { changes, cooldown, overclockFor, starts } = history;
  let since: number | undefined;
  let endedAt = -Infinity;
  const boxes: { from: number; to: number }[] = [];
  for (const { effectiveCapacity, occurredAt: at } of changes) {
    if (effectiveCapacity > NOMINAL) {
      if (since === undefined) {
        expect(at - endedAt).toBeGreaterThanOrEqual(cooldown);
        since = at;
      }
    } else if (since !== undefined) {
      if (isOnTime) expect(at - since).toBeLessThanOrEqual(overclockFor + 1);
      boxes.push({ from: since, to: since + overclockFor });
      since = undefined;
      endedAt = at;
    }
  }
  expect(since).toBeUndefined();
  for (const { at, effective } of starts) {
    if (effective <= NOMINAL) continue;
    expect(boxes.some(({ from, to }) => at >= from && at < to)).toBe(true);
  }
}

// Not shuffled: the last test reads what the ones before it counted.
for (const kind of KINDS) {
  describe(`random loads on a ${kind.name}`, { shuffle: false }, () => {
    const cases = Object.entries(PERIODS).flatMap(([length, per]) =>
      seedList(6).map((seed) => ({ length, per, seed })),
    );

    let recoveries = 0;

    // AC-011, AC-015, AC-016, AC-017, AC-026
    it.each(cases)("keeps every bound per $length (seed $seed)", async (it) => {
      const isOnTime = it.seed % 3 !== 0;
      const history = await simulate(
        kind,
        it.per,
        randomFrom(it.seed * 7_919),
        isOnTime,
      );
      const { type } = kind.strategy;
      if (type === "token-bucket") expectBucket(history);
      else {
        expectWindows(history, type === "fixed-window");
        recoveries += expectRecovery(history, type === "fixed-window");
      }
      expectTimeBox(history, isOnTime);
    });

    it.runIf(kind.name.match(/^(sliding|fixed)/))("has seen recoveries", () => {
      expect(recoveries).toBeGreaterThan(0);
    });
  });
}
