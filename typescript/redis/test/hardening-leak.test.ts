import {
  createGroupedRateController,
  createRateController,
  createThroughputController,
  type SynchronizationProvider,
} from "limitful";
import { afterEach, describe, expect, it } from "vitest";
import {
  listenersOf,
  Watched,
  watchInstances,
} from "../../main/test/support/hardening-leak.js";
import { LocalLimit } from "../../main/src/internal/synchronization/local-limit.js";
import { settle, VirtualClock } from "../../main/test/support/virtual-clock.js";
import {
  createLooseRedisSynchronization,
  createRedisHealthcheck,
  createRedisSynchronization,
} from "../src/index.js";
import { AccurateScope } from "../src/internal/accurate-scope.js";
import { FakeRedis } from "./support/fake-redis.js";

type Item = Readonly<{ id: number; payload: number[] }>;

const itemOf = (watched: Watched, id: number): Item =>
  watched.add("item", { id, payload: Array.from({ length: 64 }, () => id) });

let restore = () => {};
afterEach(() => restore());

const KINDS = [
  ["accurate", createRedisSynchronization],
  ["loose", createLooseRedisSynchronization],
] as const;

type Trouble = "none" | "down" | "silent" | "slow" | "flapping";
const TROUBLE: readonly Trouble[] = [
  "none",
  "down",
  "silent",
  "slow",
  "flapping",
];

function world(clock = new VirtualClock()) {
  const redis = new FakeRedis(clock);
  const adapter = redis.adapter();
  const befall = (trouble: Trouble) => {
    redis.isDown = trouble === "down" || trouble === "flapping";
    redis.losesAnswers = trouble === "silent";
    redis.latency = trouble === "slow" ? 200 : 0;
  };
  /** Advances with what Redis does meanwhile, and without keeping its calls. */
  const pass = async (ms: number, trouble: Trouble = "none") => {
    for (let left = ms; left > 0; left -= 1_000) {
      if (trouble === "flapping") redis.isDown = !redis.isDown;
      await clock.advance(Math.min(left, 1_000));
      redis.calls.length = 0;
    }
  };
  /** The claims that Redis still holds. */
  const claimsHeld = () =>
    [...redis.sets]
      .filter(([key]) => !key.endsWith(":members"))
      .reduce((sum, [, members]) => sum + members.size, 0);
  return { clock, redis, adapter, befall, pass, claimsHeld };
}

/** Uses a scope with every kind of controller, and closes them. */
async function use(
  { clock, pass }: ReturnType<typeof world>,
  provider: SynchronizationProvider,
  watched: Watched,
  shared: AbortSignal,
  life: number,
  trouble: Trouble,
  names = { rate: "rate", grouped: "grouped", throughput: "throughput" },
) {
  const controllers = [
    createRateController({
      concurrency: 3,
      synchronization: provider.scope(names.rate),
      queueWaitTimeout: 4_000 as never,
      clock,
    }),
    createGroupedRateController({
      groups: { a: { concurrency: 1 }, b: { concurrency: 2 } },
      groupBy: ({ id }: Item) => (id % 2 === 0 ? "a" : "b"),
      globalConcurrency: 2,
      synchronization: provider.scope(names.grouped),
      clock,
    }),
    createThroughputController({
      limit: 8,
      per: 1_000 as never,
      strategy: { type: "sliding-window" },
      synchronization: provider.scope(names.throughput),
      clock,
    }),
  ] as const;
  let made = 0;
  let ended = 0;
  const own = new AbortController();
  watched.add("signal", own.signal);
  for (const controller of controllers) {
    watched.add("controller", controller);
    controller.subscribe(watched.add("listener", () => {}));
    const task = watched.add("task", async ({ id }: Item) => {
      await new Promise<void>((resolve) => {
        clock.setTimer(resolve, 20);
      });
      if (id % 5 === 0) throw watched.add("error", new Error("task"));
      return watched.add("value", { id });
    });
    const { wrap } = controller as unknown as {
      wrap: (
        work: typeof task,
      ) => (
        input: Item,
        options: { signal: AbortSignal },
      ) => PromiseLike<unknown>;
    };
    const run = wrap(task);
    for (let id = 0; id < 12; id++) {
      made++;
      void run(itemOf(watched, life * 100 + id), {
        signal: id % 3 === 0 ? own.signal : shared,
      }).then(() => ended++);
    }
  }
  await pass([0, 10, 50, 3_000][life % 4] as number, trouble);
  if (life % 2 === 0) own.abort();
  const closed = controllers.map((controller, index) =>
    controller.close({
      mode: (life + index) % 3 === 0 ? "cancel-pending" : "drain",
    }),
  );
  await pass(30_000, trouble);
  await Promise.all(closed);
  expect(ended).toBe(made);
}

describe.each(KINDS)("the %s synchronization", (_, create) => {
  // LC-007: closed controllers leave nothing on a long-lived provider.
  it("keeps nothing of the controllers that came and went", async () => {
    const universe = world();
    const { befall, claimsHeld, clock, adapter, pass } = universe;
    const provider = create({ adapter, clock });
    provider.subscribe(() => {});
    const watched = new Watched();
    const shared = new AbortController();

    for (let life = 0; life < 20; life++) {
      const trouble = TROUBLE[life % TROUBLE.length] as Trouble;
      befall(trouble);
      await use(universe, provider, watched, shared.signal, life, trouble);
      befall("none");
      await pass(30_000);
      expect(listenersOf(shared.signal)).toBe(0);
      expect(claimsHeld()).toBe(0);
      // The heartbeat is all that is left.
      expect(clock.pendingTimers).toBe(1);
    }
    expect(await watched.survivors()).toEqual({});
    await provider.close();
    expect(clock.pendingTimers).toBe(0);
  });

  // LC-007, RDS-009, RDS-010
  it("leaves nothing behind when it closes, whatever Redis does", async () => {
    const universe = world();
    const { befall, clock, adapter, pass } = universe;
    const watched = new Watched();
    const shared = new AbortController();
    const live = async (life: number) => {
      const trouble = TROUBLE[life % TROUBLE.length] as Trouble;
      const provider = watched.add("provider", create({ adapter, clock }));
      provider.subscribe(watched.add("subscriber", () => {}));
      const stop = provider.subscribe(watched.add("subscriber", () => {}));
      befall(trouble);
      await use(universe, provider, watched, shared.signal, life, trouble);
      // Closes in the middle of the trouble, or just after it.
      if (life % 2 === 0) befall("none");
      stop();
      const closed = provider.close();
      await pass(60_000, trouble);
      await closed;
      befall("none");
      await pass(1_000);
    };
    for (let life = 0; life < 15; life++) {
      await live(life);
      expect(clock.pendingTimers).toBe(0);
      expect(listenersOf(shared.signal)).toBe(0);
    }
    universe.redis.sets.clear();
    expect(await watched.survivors()).toEqual({});
  });

  // SP-031, LC-007
  it("drops the providers of a long-lived healthcheck", async () => {
    const universe = world();
    const { befall, clock, adapter, pass } = universe;
    const healthcheck = createRedisHealthcheck({ adapter, clock });
    const watched = new Watched();
    const shared = new AbortController();
    const live = async (life: number) => {
      const trouble = TROUBLE[life % TROUBLE.length] as Trouble;
      const provider = watched.add("provider", create({ healthcheck }));
      provider.subscribe(watched.add("subscriber", () => {}));
      befall(trouble);
      await use(universe, provider, watched, shared.signal, life, trouble);
      const closed = provider.close();
      await pass(60_000, trouble);
      await closed;
      befall("none");
      await pass(30_000);
    };
    for (let life = 0; life < 10; life++) {
      await live(life);
      expect(clock.pendingTimers).toBe(1);
    }
    expect(await watched.survivors()).toEqual({});
    await healthcheck.close();
    expect(clock.pendingTimers).toBe(0);
  });

  // SP-009
  it("drops the idle scopes of many short-lived names", async () => {
    const universe = world();
    const { clock, adapter, pass, claimsHeld } = universe;
    const scopes = new Watched();
    restore = watchInstances(
      create === createRedisSynchronization ? AccurateScope : LocalLimit,
      "claim",
      scopes,
    );
    const provider = create({ adapter, clock });
    const watched = new Watched();
    const shared = new AbortController();
    for (let life = 0; life < 250; life++) {
      const names = {
        rate: `rate-${life}`,
        grouped: `grouped-${life}`,
        throughput: `throughput-${life}`,
      };
      await use(
        universe,
        provider,
        watched,
        shared.signal,
        life,
        "none",
        names,
      );
      if (life % 20 === 0) await pass(20_000);
    }
    await pass(60_000);
    await settle();
    expect(scopes.count).toBeGreaterThanOrEqual(750);
    // A sweep runs when the scopes have doubled since the last one.
    const { instance = 0 } = await scopes.survivors(
      (it) => (it["instance"] ?? 0) <= 200,
    );
    expect(instance).toBeLessThanOrEqual(200);
    expect(claimsHeld()).toBe(0);
    expect(await watched.survivors()).toEqual({});
    await provider.close();
    expect(clock.pendingTimers).toBe(0);
  });
});

// SP-018, RDS-010
describe.each(KINDS)("a long outage of the %s synchronization", (_, create) => {
  it("remembers a bounded number of starts, however long it lasts", async () => {
    const universe = world();
    const { clock, adapter, befall, pass } = universe;
    const requests = new Watched();
    const provider = create({ adapter, clock });
    const scope = provider.scope("long");
    const claim = scope.claim.bind(scope);
    const watching: typeof scope = {
      ...scope,
      claim: (request, options) => {
        requests.add("request", request);
        return claim(request, options);
      },
    };
    const controller = createThroughputController({
      limit: 10,
      per: 1_000 as never,
      strategy: { type: "sliding-window" },
      synchronization: watching,
      maxQueued: 100,
      clock,
    });
    const run = controller.wrap(async (id: { id: number }) => id.id);
    await pass(100);
    befall("down");
    let ended = 0;
    for (let second = 0; second < 300; second++) {
      for (let id = 0; id < 10; id++) {
        void run({ id }).then(() => ended++);
      }
      await pass(1_000, "down");
    }
    await pass(30_000, "down");
    expect(ended).toBe(3_000);
    expect(requests.count).toBeGreaterThan(2_000);
    // The last 1,024 claims are kept so that a repeated one gets the same
    // answer, and the accurate one also keeps the starts of the last window.
    const { request = 0 } = await requests.survivors(
      (it) => (it["request"] ?? 0) <= 1_100,
    );
    expect(request).toBeLessThanOrEqual(1_100);
    befall("none");
    await pass(30_000);
    await controller.close();
    await provider.close();
    expect(clock.pendingTimers).toBe(0);
  });
});

// RDS-009, LC-007
describe("a healthcheck", () => {
  it("leaves no timer and no instance behind", async () => {
    const { clock, adapter, pass, befall } = world();
    const watched = new Watched();
    const live = async (life: number) => {
      const healthcheck = watched.add(
        "healthcheck",
        createRedisHealthcheck({ adapter, clock }),
      );
      healthcheck.subscribe(watched.add("subscriber", () => {}));
      befall(TROUBLE[life % TROUBLE.length] as Trouble);
      if (life % 2 === 0) {
        const provider = createRedisSynchronization({ healthcheck });
        const controller = createRateController({
          concurrency: 1,
          synchronization: provider.scope("one"),
          clock,
        });
        void controller.wrap(async () => 1)({});
        await pass(life * 700);
        const closed = Promise.all([controller.close(), provider.close()]);
        await pass(30_000);
        await closed;
      }
      const closed = healthcheck.close();
      await pass(30_000);
      await closed;
    };
    for (let life = 0; life < 20; life++) {
      await live(life);
      befall("none");
      await pass(30_000);
      expect(clock.pendingTimers).toBe(0);
    }
    expect(await watched.survivors()).toEqual({});
  });
});
