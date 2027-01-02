import { beforeEach, describe, expect, it } from "vitest";
import { VirtualClock } from "../../main/test/support/virtual-clock.js";
import type { RedisAdapter } from "../src/adapter.js";
import { createRedisSynchronization } from "../src/index.js";
import {
  concurrency,
  giveBack,
  ms,
  slidingRule,
  take,
  takeAll,
  throughput,
} from "./support/claims.js";
import { FakeRedis } from "./support/fake-redis.js";

let clock: VirtualClock;
let redis: FakeRedis;

beforeEach(() => {
  clock = new VirtualClock();
  redis = new FakeRedis(clock);
});

/** Lets a promise answer while time goes on. */
async function within<T>(promise: PromiseLike<T>): Promise<T> {
  let answer: { value: T } | undefined;
  void promise.then((value) => {
    answer = { value };
  });
  for (let waited = 0; waited < 60_000; waited += 10) {
    if (answer !== undefined) break;
    await clock.advance(10);
  }
  if (answer === undefined) throw new Error("No answer.");
  return answer.value;
}

describe("a recovery that the next heartbeat overtakes", () => {
  // SP-030, SP-034: two calls that count the same start do not take it back.
  it("keeps a start that Redis was told of twice", async () => {
    let isDown = false;
    let isSlow = false;
    const inner = redis.adapter();
    const adapter: RedisAdapter = {
      async execute(operation, options) {
        if (isDown) throw new Error("connection refused");
        const { script, args } = operation;
        const isLate =
          script.name === "release" ||
          script.name === "hold" ||
          args[0] === "record";
        if (isSlow && isLate) {
          await new Promise<void>((resolve) => clock.setTimer(resolve, 450));
        }
        return inner.execute(operation, options);
      },
    };
    const a = createRedisSynchronization({
      adapter,
      clock,
      heartbeatEvery: ms(200),
      staleAfter: ms(60_000),
    });
    const work = a.scope("work");
    const rate = a.scope("rate");
    const rule = slidingRule(2, 600_000);
    // Something runs and something ends, so that a recovery has much to tell.
    await within(take(work, concurrency(5)));
    const done = await within(take(work, concurrency(5)));
    isDown = true;
    await clock.advance(500);
    await within(giveBack(work, done));
    isDown = false;
    isSlow = true;
    await clock.advance(250);
    expect(a.snapshot().health).toBe("degraded");
    // Starts during the recovery, so Redis is told right after it.
    const claim = await within(take(rate, throughput(rule)));
    expect(claim.coordinated).toBe(false);
    await clock.advance(5_000);
    expect(a.snapshot().health).toBe("healthy");
    expect(
      redis.calls.filter(({ args }) => args[0] === "record").length,
    ).toBeGreaterThan(1);

    const b = createRedisSynchronization({ adapter: redis.adapter(), clock });
    const others = await within(
      takeAll(b.scope("rate"), () => throughput(rule)),
    );
    expect(others).toHaveLength(1);
  });
});
