import { describe, expect, it } from "vitest";
import {
  createDefaultOverclockPolicy,
  type Duration,
  minutes,
  seconds,
  type ThroughputControllerOptions,
} from "../src/index.js";
import { manualPolicy, throughputSetup } from "./support/adaptive.js";

type Kind = Partial<ThroughputControllerOptions>;

const smooth: Kind = { strategy: { type: "sliding-window" }, smooth: true };
const bucket: Kind = { strategy: { type: "token-bucket", capacity: 5 } };
const sliding: Kind = { strategy: { type: "sliding-window" } };
const fixed: Kind = { strategy: { type: "fixed-window" } };

/** The same 10 credits per second, counted over periods of very different length. */
const PERIODS = [
  ["1 s", seconds(1)],
  ["1 min", minutes(1)],
  ["1 h", minutes(60)],
] as const;

const forEveryPeriod = (kinds: Readonly<Record<string, Kind>>) =>
  PERIODS.flatMap(([name, per]) =>
    Object.entries(kinds).map(([kind, options]) => ({
      name: `${kind} per ${name}`,
      per,
      options,
    })),
  );

function setup(per: Duration, options: Kind) {
  const nominal = per / 100;
  const made = throughputSetup(
    createDefaultOverclockPolicy({ nominal, overclockFor: minutes(60) }),
    { limit: nominal * 2, per, ...options },
  );
  const { adaptations, clock, load } = made;
  return {
    ...made,
    nominal,
    /** Loads `jobs` once a second, for so many seconds. */
    everySecond: async (jobs: number, times: number) => {
      for (let turn = 0; turn < times; turn++) {
        load(jobs);
        await clock.advance(1_000);
      }
    },
    /** When capacity went above nominal. */
    raises: () =>
      adaptations()
        .filter((it) => it.type === "capacity-changed")
        .filter((it) => it.effectiveCapacity > nominal)
        .map((it) => it.occurredAt),
  };
}

describe("bursts that the normal limit can carry", () => {
  const BURSTS = forEveryPeriod({ smooth, bucket }).map((it) => ({
    ...it,
    burst: it.options === smooth ? 3 : 7,
  }));

  // AC-014
  it.each(BURSTS)(
    "are no lasting demand without a pause: $name",
    async ({ burst, options, per }) => {
      const { clock, everySecond, load, raises } = setup(per, options);
      load(1);
      await clock.advance(950);
      await everySecond(burst, 600);
      expect(raises()).toEqual([]);
    },
  );

  // AC-014
  it.each(BURSTS)(
    "are no lasting demand between idle times: $name",
    async ({ burst, options, per }) => {
      const { clock, everySecond, load, raises } = setup(per, options);
      for (let session = 0; session < 40; session++) {
        load(1);
        await clock.advance(950);
        await everySecond(burst, 12);
        await clock.advance(3_050);
        expect(clock.pendingTimers).toBe(0);
      }
      expect(raises()).toEqual([]);
    },
  );

  // AC-014
  it("are no lasting demand although much was used before", async () => {
    const { clock, everySecond, load, raises } = setup(minutes(1), smooth);
    // The whole limit for less than `enterAfter`, again and again.
    load(1);
    await clock.advance(950);
    for (let round = 0; round < 50; round++) {
      await everySecond(10, 8);
      await everySecond(3, 4);
    }
    expect(raises()).toEqual([]);
  });
});

describe("demand that lasts", () => {
  const EVERY_KIND = forEveryPeriod({ sliding, fixed, smooth, bucket });
  /** More than 12 seconds and a whole window can take. */
  const lotsFor = ({ options, per }: (typeof EVERY_KIND)[number]) =>
    200 + (options === sliding || options === fixed ? per / 100 : 0);

  // AC-013, AC-014
  it.each(EVERY_KIND)("is seen from the start: $name", async (it) => {
    const { clock, load, raises } = setup(it.per, it.options);
    load(lotsFor(it));
    await clock.advance(12_000);
    expect(raises()).toEqual([11_000]);
  });

  // AC-014
  it.each(EVERY_KIND)("is seen after an idle time: $name", async (it) => {
    const { clock, everySecond, load, raises } = setup(it.per, it.options);
    await everySecond(3, 100);
    await clock.advance(20_000);
    expect(clock.pendingTimers).toBe(0);
    load(lotsFor(it));
    await clock.advance(12_000);
    expect(raises()).toEqual([131_000]);
  });

  // AC-014
  it.each(EVERY_KIND)("is seen after light work: $name", async (it) => {
    const { clock, everySecond, load, raises } = setup(it.per, it.options);
    await everySecond(3, 100);
    load(lotsFor(it));
    await clock.advance(12_000);
    expect(raises()).toEqual([111_000]);
  });

  // AC-014
  it("is seen when a few costly jobs take turns with cheap ones", async () => {
    const { clock, load, raises } = setup(minutes(1), smooth);
    for (let pair = 0; pair < 50; pair++) {
      load(1, 35);
      load(4);
    }
    await clock.advance(12_000);
    expect(raises()).toEqual([11_000]);
  });
});

const overclocked = async (per: Duration, options: Kind) => {
  const made = setup(per, options);
  made.load(130);
  await made.clock.advance(11_000);
  expect(made.effective()).toBe(made.nominal * 2);
  return made;
};

describe("the end of an overclock", () => {
  const PACED = forEveryPeriod({ smooth, bucket });

  // AC-014
  it.each(PACED)("comes soon after demand fell: $name", async (it) => {
    const { adaptations, effective, everySecond, nominal } = await overclocked(
      it.per,
      it.options,
    );
    await everySecond(2, 15);
    expect(effective()).toBe(nominal);
    expect(adaptations().at(-1)).toMatchObject({ reason: "demand-fell" });
  });

  // AC-014
  it.each(PACED)("comes soon between idle moments: $name", async (it) => {
    const { adaptations, clock, effective, load, nominal } = await overclocked(
      it.per,
      it.options,
    );
    for (let turn = 0; turn < 4; turn++) {
      load(6);
      await clock.advance(5_000);
    }
    expect(effective()).toBe(nominal);
    expect(adaptations().at(-1)).toMatchObject({ reason: "demand-fell" });
  });

  // AC-014
  it.each(PACED)("does not come while demand is high: $name", async (it) => {
    const { effective, everySecond, nominal } = await overclocked(
      it.per,
      it.options,
    );
    await everySecond(12, 300);
    expect(effective()).toBe(nominal * 2);
  });
});

describe("`used` of a throughput controller", () => {
  it("is estimated for a whole period once enough has been seen", async () => {
    const control = manualPolicy({ nominal: 600 });
    const { clock, load } = throughputSetup(control.policy, {
      limit: 1_200,
      per: minutes(1),
    });
    const seen = () => {
      const { isWarmingUp, used } = control.samples.at(-1) ?? {};
      return { isWarmingUp, used };
    };
    load(4);
    await clock.advance(1_000);
    expect(seen()).toEqual({ isWarmingUp: true, used: 4 });
    // Nominal would have started 20 jobs by now.
    load(4);
    await clock.advance(1_000);
    expect(seen()).toEqual({ isWarmingUp: false, used: 240 });
    load(4);
    await clock.advance(45_000);
    load(4);
    await clock.advance(1_000);
    // An idle time shorter than the period is a part of it.
    expect(seen()).toEqual({ isWarmingUp: false, used: 20 });
    await clock.advance(minutes(2));
    load(4);
    await clock.advance(1_000);
    expect(seen()).toEqual({ isWarmingUp: true, used: 4 });
  });
});
