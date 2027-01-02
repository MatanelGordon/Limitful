// INV-12: an `onListenerError` of either synchronizer and of the healthcheck
// that throws or rejects, for listeners of events and of scopes.
import type {
  SynchronizationCloseError,
  SynchronizationScope,
  LimitfulPromise,
} from "limitful";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { watchProcess } from "../../main/test/support/hardening-faults.js";
import { settle, VirtualClock } from "../../main/test/support/virtual-clock.js";
import {
  createLooseRedisSynchronization,
  createRedisHealthcheck,
  createRedisSynchronization,
  type RedisHealthcheckOptions,
} from "../src/index.js";
import { concurrency, giveBack, take } from "./support/claims.js";
import { FakeRedis } from "./support/fake-redis.js";

let watch: ReturnType<typeof watchProcess>;
let clock: VirtualClock;
let redis: FakeRedis;

beforeEach(() => {
  watch = watchProcess();
  clock = new VirtualClock();
  redis = new FakeRedis(clock);
});
afterEach(async () => {
  expect((await watch.stop()).map(String), "would crash Node").toEqual([]);
});

type Closing = LimitfulPromise<void, SynchronizationCloseError>;

type Started = Readonly<{
  subscribe: (listener: () => never) => void;
  scope: SynchronizationScope;
  /** Whether listeners of the scope are reported to the hook under test. */
  hearsScope: boolean;
  close: () => Closing[];
}>;

const SOURCES: Readonly<
  Record<string, (options: RedisHealthcheckOptions) => Started>
> = {
  "the accurate synchronizer": (options) => {
    const synchronization = createRedisSynchronization(options);
    return {
      subscribe: (listener) => void synchronization.subscribe(listener),
      scope: synchronization.scope("scope"),
      hearsScope: true,
      close: () => [synchronization.close()],
    };
  },
  "the loose synchronizer": (options) => {
    const synchronization = createLooseRedisSynchronization(options);
    return {
      subscribe: (listener) => void synchronization.subscribe(listener),
      scope: synchronization.scope("scope"),
      hearsScope: true,
      close: () => [synchronization.close()],
    };
  },
  "the healthcheck": (options) => {
    const healthcheck = createRedisHealthcheck(options);
    const synchronization = createLooseRedisSynchronization({ healthcheck });
    return {
      subscribe: (listener) => void healthcheck.subscribe(listener),
      scope: synchronization.scope("scope"),
      hearsScope: false,
      close: () => [synchronization.close(), healthcheck.close()],
    };
  },
};

const HOOKS: Readonly<Record<string, () => unknown>> = {
  throws: () => {
    throw new Error("hook");
  },
  rejects: () => Promise.reject(new Error("hook")),
};

describe.each(Object.keys(SOURCES))("%s", (source) => {
  it.each(Object.keys(HOOKS))("has an onListenerError that %s", async (how) => {
    const reported = new Set<string>();
    const adapter = redis.adapter();
    const started = SOURCES[source]?.({
      adapter,
      clock,
      onListenerError: (error) => {
        reported.add((error as Error).message);
        return HOOKS[how]?.() as undefined;
      },
    }) as Started;
    started.subscribe(() => {
      throw new Error("event");
    });
    started.scope.onChange(() => {
      throw new Error("change");
    });
    const claim = async () =>
      giveBack(started.scope, await take(started.scope, concurrency(100)));

    await claim();
    // Another process joins, Redis goes away, and comes back.
    const other = createLooseRedisSynchronization({
      adapter: redis.adapter(),
      clock,
    });
    const scope = other.scope("scope");
    await giveBack(scope, await take(scope, concurrency(100)));
    await clock.advance(60_000);
    adapter.isDown = true;
    await clock.advance(60_000);
    adapter.isDown = false;
    await clock.advance(60_000);
    await claim();

    const expected = started.hearsScope ? ["change", "event"] : ["event"];
    expect([...reported].filter((it) => expected.includes(it)).sort()).toEqual(
      expected,
    );
    for (const closing of [...started.close(), other.close()]) {
      await settle();
      await clock.advance(1_000);
      (await closing).orThrow();
    }
  });
});
