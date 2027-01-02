import { describeSynchronizationProvider } from "../../main/test/support/synchronization-conformance.js";
import { VirtualClock } from "../../main/test/support/virtual-clock.js";
import {
  createLooseRedisSynchronization,
  createRedisSynchronization,
} from "../src/index.js";
import { FakeRedis } from "./support/fake-redis.js";

describeSynchronizationProvider("RedisSynchronization", () => {
  const clock = new VirtualClock();
  const redis = new FakeRedis(clock);
  const connect = () =>
    createRedisSynchronization({ adapter: redis.adapter(), clock });
  return {
    provider: connect(),
    peer: connect(),
    advance: (ms) => clock.advance(ms),
  };
});

describeSynchronizationProvider("LooseRedisSynchronization", () => {
  const clock = new VirtualClock();
  const redis = new FakeRedis(clock);
  return {
    provider: createLooseRedisSynchronization({
      adapter: redis.adapter(),
      clock,
    }),
    advance: (ms) => clock.advance(ms),
  };
});
