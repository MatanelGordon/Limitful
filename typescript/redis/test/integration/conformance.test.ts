import { describe } from "vitest";
import { describeSynchronizationProvider } from "../../../main/test/support/synchronization-conformance.js";
import { VirtualClock } from "../../../main/test/support/virtual-clock.js";
import {
  createLooseRedisSynchronization,
  createRedisAdapter,
  createRedisSynchronization,
  type RedisAdapter,
} from "../../src/index.js";
import { REDIS_URL, useRedis } from "../support/real-redis.js";

describe.skipIf(REDIS_URL === undefined)("on a real Redis", () => {
  const redis = useRedis();

  /** Runs the real scripts, but on the time of a virtual clock. */
  const adapterAt = (clock: VirtualClock): RedisAdapter => {
    const real = createRedisAdapter({
      send: (command) => redis.client.sendCommand([...command]),
    });
    return {
      execute: ({ script, keys, args }, options) => {
        const now = clock.now();
        const source = script.source.replace(
          "redis.call('TIME')",
          `{ '${Math.floor(now / 1_000)}', '${(now % 1_000) * 1_000}' }`,
        );
        const moved = { ...script, source, sha1: "none" };
        return real.execute({ script: moved, keys, args }, options);
      },
    };
  };

  const advanceBoth = (clock: VirtualClock) => async (time: number) => {
    // In steps that leave every heartbeat time for its real round trips.
    for (let left = time; left > 0; left -= 5_000) {
      await clock.advance(Math.min(left, 5_000));
      for (let trip = 0; trip < 8; trip++) await redis.client.ping();
    }
  };

  describeSynchronizationProvider("RedisSynchronization", () => {
    const clock = new VirtualClock();
    const keyPrefix = redis.prefix();
    const connect = () =>
      createRedisSynchronization({
        adapter: adapterAt(clock),
        clock,
        keyPrefix,
      });
    return {
      provider: connect(),
      peer: connect(),
      advance: advanceBoth(clock),
    };
  });

  describeSynchronizationProvider("LooseRedisSynchronization", () => {
    const clock = new VirtualClock();
    return {
      provider: createLooseRedisSynchronization({
        adapter: adapterAt(clock),
        clock,
        keyPrefix: redis.prefix(),
      }),
      advance: advanceBoth(clock),
    };
  });
});
