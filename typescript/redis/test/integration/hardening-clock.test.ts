import { describe, expect, it } from "vitest";
import { VirtualClock } from "../../../main/test/support/virtual-clock.js";
import { encodeRule } from "../../src/internal/rule-wire.js";
import { slidingRule } from "../support/claims.js";
import { REDIS_URL, useRedis } from "../support/real-redis.js";
import { scriptAt } from "../support/script-at.js";

const HOUR = 3_600_000;

describe.skipIf(REDIS_URL === undefined)(
  "the throughput script and a server clock that steps",
  () => {
    const redis = useRedis();
    const window = encodeRule(slidingRule(10, 600_000));

    /** A scope whose server clock the test sets. `take` counts the grants. */
    const scope = (wire: string) => {
      const clock = new VirtualClock(100_000_000);
      const prefix = redis.prefix();
      const run = scriptAt(redis.client, clock, prefix);
      let id = 0;
      const take = async () => {
        let granted = 0;
        while (granted < 30) {
          const [isGranted] = await run("claim", "a", 1, wire, id++, 1);
          if (isGranted !== 1) break;
          granted++;
        }
        return granted;
      };
      const ttl = () => redis.client.pTTL(`{${prefix}}:rate`);
      return { clock, take, ttl };
    };

    it.each([50_000, HOUR])(
      "frees no window when the clock goes back %d ms and forward again",
      async (step) => {
        const { clock, take } = scope(window);
        expect(await take()).toBe(10);
        clock.skip(-step);
        expect(await take()).toBe(0);
        clock.skip(step + 1_000);
        expect(await take()).toBe(0);
        // The one second that really passed.
        clock.skip(600_000 - 1_000);
        expect(await take()).toBe(10);
      },
    );

    // Redis expires keys by its clock, so setting it right must not end them.
    it("keeps its keys until a clock that was set back is set right", async () => {
      const { clock, take, ttl } = scope(window);
      await take();
      clock.skip(-HOUR);
      await take();
      expect(await ttl()).toBeGreaterThan(HOUR);
    });
  },
);
