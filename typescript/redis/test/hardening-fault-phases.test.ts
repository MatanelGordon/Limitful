import type { GrantedClaim, SynchronizationEvent } from "limitful";
import { beforeEach, describe, expect, it } from "vitest";
import { VirtualClock } from "../../main/test/support/virtual-clock.js";
import { createRedisSynchronization } from "../src/index.js";
import {
  concurrency,
  giveBack,
  item,
  take,
  takeAll,
} from "./support/claims.js";
import { FakeRedis } from "./support/fake-redis.js";
import { type Fault, faultyConnection } from "./support/faulty-connection.js";

let clock: VirtualClock;
let redis: FakeRedis;

beforeEach(() => {
  clock = new VirtualClock();
  redis = new FakeRedis(clock);
});

const LIMIT = 6;

const startProcess = () => {
  const connection = faultyConnection(redis, clock);
  const synchronization = createRedisSynchronization({
    adapter: connection,
    clock,
  });
  const events: string[] = [];
  synchronization.subscribe(({ type }: SynchronizationEvent) =>
    events.push(type),
  );
  const scope = synchronization.scope("vendor");
  return { connection, synchronization, scope, events };
};

type Process = ReturnType<typeof startProcess>;

const heldInRedis = () =>
  [...(redis.sets.get("limitful:claims-of:vendor")?.values() ?? [])].filter(
    (ends) => ends > redis.now,
  ).length;

/** Lets a promise answer while time goes on. */
async function within<T>(promise: PromiseLike<T>): Promise<T> {
  let answer: { value: T } | undefined;
  void promise.then((value) => {
    answer = { value };
  });
  for (let waited = 0; waited < 60_000; waited += 100) {
    if (answer !== undefined) break;
    await clock.advance(100);
  }
  if (answer === undefined) throw new Error("No answer.");
  return answer.value;
}

const faults: readonly (readonly [string, Fault])[] = [
  ["refuses", "refuse"],
  ["never answers", "hang"],
  ["drops the connection after running", "drop-after"],
  ["runs and stays silent", "silent-after"],
  ["answers after the timeout", { slow: 900 }],
];

const claim = (a: Process) => within(take(a.scope, concurrency(LIMIT)));

const heals = ({ connection }: Process) => {
  connection.fault = () => "none";
};

describe.each(faults)("a Redis that %s", (_, fault) => {
  const breaks = ({ connection }: Process) => {
    connection.fault = () => fault;
  };

  /** What A does while its connection is broken. It returns what A still runs. */
  const phases: Record<string, (a: Process) => Promise<GrantedClaim[]>> = {
    "on the first claim": async (a) => {
      breaks(a);
      return [await claim(a), await claim(a)];
    },
    "on a later claim": async (a) => {
      const first = await claim(a);
      breaks(a);
      return [first, await claim(a)];
    },
    "on a release": async (a) => {
      const held = [await claim(a), await claim(a), await claim(a)];
      breaks(a);
      await within(giveBack(a.scope, item(held, 0)));
      return held.slice(1);
    },
    "on a heartbeat": async (a) => {
      const held = [await claim(a), await claim(a)];
      breaks(a);
      await clock.advance(25_000);
      return held;
    },
    "during a recovery": async (a) => {
      const held = [await claim(a), await claim(a), await claim(a)];
      a.connection.fault = () => "refuse";
      await clock.advance(11_000);
      // The heartbeat gets through, and what follows it does not.
      a.connection.fault = ({ script }) =>
        script.name === "heartbeat" ? "none" : fault;
      await clock.advance(1_500);
      await within(giveBack(a.scope, item(held, 0)));
      const late = await claim(a);
      await clock.advance(5_000);
      return [...held.slice(1), late];
    },
  };

  // SP-030, SP-032
  it.each(Object.keys(phases))(
    "%s is announced, and leaves nothing behind once it is well",
    async (phase) => {
      const a = startProcess();
      const b = startProcess();
      await giveBack(b.scope, await take(b.scope, concurrency(LIMIT)));
      const held = await phases[phase]!(a);
      expect(a.events).toContain("degraded");
      heals(a);
      await clock.advance(30_000);
      expect(a.events.at(-1)).toBe("recovered");
      // Redis knows exactly what runs, so nothing is lost and nothing is free twice.
      expect(heldInRedis()).toBe(held.length);
      const others = await takeAll(b.scope, () => concurrency(LIMIT));
      expect(others).toHaveLength(LIMIT - held.length);
      for (const own of held) await giveBack(a.scope, own);
      for (const its of others) await giveBack(b.scope, its);
      expect(heldInRedis()).toBe(0);
      (await within(a.synchronization.close())).orThrow();
      (await within(b.synchronization.close())).orThrow();
      await clock.advance(30_000);
      expect(clock.pendingTimers).toBe(0);
    },
  );

  it("on close is reported, and close resolves", async () => {
    const a = startProcess();
    await claim(a);
    await claim(a);
    breaks(a);
    const first = a.synchronization.close();
    const result = await within(first);
    expect(result.ok).toBe(false);
    expect(a.synchronization.close()).toBe(first);
    heals(a);
    // Whatever Redis did not hear of ends with its lease.
    await clock.advance(60_000);
    expect(heldInRedis()).toBe(0);
    const calls = a.connection.calls;
    await clock.advance(60_000);
    expect(a.connection.calls).toBe(calls);
    expect(clock.pendingTimers).toBe(0);
  });
});
