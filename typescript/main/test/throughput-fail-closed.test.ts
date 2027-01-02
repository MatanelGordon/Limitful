import { describe, expect, it } from "vitest";
import {
  createInMemorySynchronization,
  milliseconds,
  type ThroughputRule,
} from "../src/index.js";
import { claimOf, valueOf } from "./support/synchronization-conformance.js";
import { setupThroughput } from "./support/throughput.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

/**
 * The time to fill this empty bucket is more than a number can hold, so when
 * it allows a start cannot be worked out.
 */
const OVERFLOWING: ThroughputRule = {
  limit: 1,
  per: milliseconds(1e308),
  strategy: { type: "token-bucket", capacity: 10, initialTokens: 0 },
};

describe("a limit whose next start cannot be worked out", () => {
  // TC-003: an empty bucket stays empty, and never stands for "no limit"
  it("starts nothing", async () => {
    const { controller, submit, times } = setupThroughput(OVERFLOWING);
    submit(3);
    await settle();
    expect(times()).toEqual([]);
    expect(controller.snapshot().queued).toBe(3);
  });

  // SP-015
  it("grants no claim", async () => {
    const scope = createInMemorySynchronization({
      clock: new VirtualClock(),
    }).scope("x");
    const claim = {
      type: "throughput",
      cost: 1,
      rule: OVERFLOWING,
      epoch: 1,
    } as const;
    const { signal } = new AbortController();
    const decision = valueOf(
      await scope.claim(claimOf(claim, "a"), { signal }),
    );
    expect(decision).toMatchObject({ type: "denied" });
  });

  // SP-015: a share that makes one credit weigh more than a number can hold
  it("grants one claim at most under a vanishing share", async () => {
    const scope = createInMemorySynchronization({
      clock: new VirtualClock(),
      share: () => 1e-320,
    }).scope("x");
    const rule: ThroughputRule = {
      limit: 5,
      per: milliseconds(1_000),
      strategy: { type: "sliding-window" },
    };
    const claim = { type: "throughput", cost: 1, rule, epoch: 1 } as const;
    const { signal } = new AbortController();
    const ask = async (id: string) =>
      valueOf(await scope.claim(claimOf(claim, id), { signal })).type;
    expect(await ask("a")).toBe("granted");
    expect(await ask("b")).toBe("denied");
  });
});
