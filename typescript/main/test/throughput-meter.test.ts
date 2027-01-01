import { describe, expect, it } from "vitest";
import { milliseconds, type ThroughputStrategy } from "../src/index.js";
import { ThroughputMeter } from "../src/internal/throughput/meter.js";
import { SpendRate } from "../src/internal/throughput/spend-rate.js";

const meterOf = (strategy: ThroughputStrategy, limit = 2) =>
  new ThroughputMeter({ limit, per: milliseconds(1_000), strategy }, 0);

/** The clock reading of a real process, where doubles are coarse. */
const EPOCH = 1_800_000_000_000;

describe("refunding a start that did not happen", () => {
  it("gives back that start, not the newest one", () => {
    const meter = meterOf({ type: "sliding-window" });
    meter.spend(1, 0);
    meter.spend(1, 500);
    meter.refund(1, 0);
    expect(meter.available(999)).toBe(1);
    meter.spend(1, 1_000);
    expect(meter.eligibleAt(1, 1_000)).toBe(1_500);
  });

  it.each<ThroughputStrategy>([
    { type: "sliding-window" },
    { type: "fixed-window" },
    { type: "token-bucket", capacity: 2 },
  ])("gives back nothing that has expired: $type", (strategy) => {
    const meter = meterOf(strategy);
    meter.spend(2, 0);
    meter.spend(2, 1_500);
    const before = meter.available(1_500);
    meter.refund(2, 0);
    expect(meter.available(1_500)).toBe(before);
  });

  it("restores a fresh start completely", () => {
    for (const strategy of [
      { type: "sliding-window" },
      { type: "fixed-window" },
      { type: "token-bucket", capacity: 2 },
    ] as const) {
      const meter = meterOf(strategy);
      meter.spend(1, 10);
      meter.spend(1, 10);
      meter.refund(1, 10);
      expect(meter.available(10)).toBe(1);
    }
  });
});

it("spends a whole bucket at one instant, whatever the clock reads", () => {
  const meter = new ThroughputMeter(
    {
      limit: 6,
      per: milliseconds(1_000),
      strategy: { type: "token-bucket", capacity: 6 },
    },
    EPOCH,
  );
  const now = EPOCH + 86_400_123.4567;
  for (let turn = 0; turn < 6; turn++) {
    expect(meter.eligibleAt(1, now)).toBeLessThanOrEqual(now);
    meter.spend(1, now);
  }
  expect(meter.eligibleAt(1, now)).toBeGreaterThan(now + 166);
  expect(meter.available(now)).toBe(0);
});

describe("measuring the spend rate", () => {
  it("counts the last period, and averages over a longer gap", () => {
    const rate = new SpendRate();
    rate.restart(100, 0);
    expect(rate.measure(104, 1_000, 500)).toBe(4);
    expect(rate.measure(110, 1_000, 1_000)).toBe(10);
    // Since 500, six credits. Since 1000, none.
    expect(rate.measure(110, 1_000, 1_500)).toBe(6);
    expect(rate.measure(130, 1_000, 5_500)).toBe(5);
    expect(rate.measure(130, 1_000, 60_000)).toBe(0);
  });
});
