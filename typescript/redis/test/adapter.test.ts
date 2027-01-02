import { describe, expect, it } from "vitest";
import { createRedisAdapter, type RedisOperation } from "../src/index.js";
import { createIoredisAdapter } from "../src/ioredis.js";
import {
  createNodeRedisAdapter,
  createNodeRedisClusterAdapter,
} from "../src/node-redis.js";

const operation: RedisOperation = {
  script: { name: "test", source: "return 1", sha1: "abc" },
  keys: ["k1", "k2"],
  args: ["x"],
};
const evalsha = ["EVALSHA", "abc", "2", "k1", "k2", "x"];
const plainEval = ["EVAL", "return 1", "2", "k1", "k2", "x"];
const { signal } = new AbortController();

describe("createRedisAdapter", () => {
  it("calls a cached script by its digest and routes by the first key", async () => {
    const sent: unknown[] = [];
    const adapter = createRedisAdapter({
      send: async (...call) => {
        sent.push(call);
        return 7;
      },
    });
    expect(await adapter.execute(operation, { signal })).toBe(7);
    expect(sent).toEqual([[evalsha, { signal, key: "k1" }]]);
  });

  it("sends the source when Redis does not know the script", async () => {
    const sent: unknown[] = [];
    const adapter = createRedisAdapter({
      send: async (command) => {
        sent.push(command);
        if (command[0] === "EVALSHA") {
          throw new Error("NOSCRIPT No matching script.");
        }
        return 7;
      },
    });
    expect(await adapter.execute(operation, { signal })).toBe(7);
    expect(sent).toEqual([evalsha, plainEval]);
  });

  it("does not run a script again after any other error", async () => {
    let calls = 0;
    const failure = new Error("READONLY");
    const adapter = createRedisAdapter({
      send: async () => {
        calls++;
        throw failure;
      },
    });
    await expect(adapter.execute(operation, { signal })).rejects.toBe(failure);
    expect(calls).toBe(1);
  });

  it("does not send the source for a call that was given up", async () => {
    const controller = new AbortController();
    let calls = 0;
    const adapter = createRedisAdapter({
      send: async () => {
        calls++;
        controller.abort();
        throw new Error("NOSCRIPT");
      },
    });
    await expect(
      adapter.execute(operation, { signal: controller.signal }),
    ).rejects.toThrow("NOSCRIPT");
    expect(calls).toBe(1);
  });

  it("rejects a wrong send at creation", () => {
    expect(() => createRedisAdapter({ send: 1 as never })).toThrow("send");
  });
});

/** A client that only writes down how it is called. */
const record = () => {
  const calls: unknown[][] = [];
  const send = async (...call: unknown[]) => {
    calls.push(call);
    return 1;
  };
  return { calls, send };
};

describe("client adapters", () => {
  it("fits node-redis", async () => {
    const { calls, send } = record();
    await createNodeRedisAdapter({ sendCommand: send }).execute(operation, {
      signal,
    });
    expect(calls).toEqual([[evalsha, { abortSignal: signal }]]);
  });

  it("fits a node-redis cluster", async () => {
    const { calls, send } = record();
    const adapter = createNodeRedisClusterAdapter({ sendCommand: send });
    await adapter.execute(operation, { signal });
    expect(calls).toEqual([["k1", false, evalsha, { abortSignal: signal }]]);
  });

  it("fits ioredis", async () => {
    const { calls, send } = record();
    await createIoredisAdapter({ call: send }).execute(operation, { signal });
    expect(calls).toEqual([["EVALSHA", evalsha.slice(1)]]);
  });
});
