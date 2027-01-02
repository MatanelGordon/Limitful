import { createRateController } from "limitful";
import { createRedisSynchronization } from "@limitful/redis";
import { createNodeRedisAdapter } from "@limitful/redis/node-redis";
import { describe, expect, it } from "vitest";

// A broken file: link to the TypeScript library fails the suite here first.
describe("the Limitful libraries", () => {
  it("runs a task through limitful's createRateController", async () => {
    const controller = createRateController({ concurrency: 1 });
    const double = controller.wrap(({ n }: Readonly<{ n: number }>) =>
      Promise.resolve(n * 2),
    );

    const result = await double({ n: 21 });

    expect(result.ok).toBe(true);
    if (result.ok) expect(result.value).toBe(42);
    await controller.close().orThrow();
  });

  it("builds a synchronization provider with @limitful/redis", () => {
    const adapter = createNodeRedisAdapter({
      sendCommand: () => Promise.reject(new Error("not used in this test")),
    });

    const provider = createRedisSynchronization({
      adapter,
      keyPrefix: "limitful-cmd-smoke",
    });

    expect(typeof provider.scope).toBe("function");
  });
});
