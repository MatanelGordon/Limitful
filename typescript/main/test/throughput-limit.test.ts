import { describe, expect, it } from "vitest";
import { seconds } from "../src/index.js";
import { ThroughputLimit } from "../src/internal/throughput/throughput-limit.js";

describe("ThroughputLimit", () => {
  // A start that happened is never given back, so it need not be remembered
  it("gives nothing back for a confirmed start", () => {
    const { gate } = new ThroughputLimit(
      {
        limit: 2,
        per: seconds(1),
        strategy: { type: "token-bucket", capacity: 2 },
      },
      { policy: undefined, scope: undefined },
      0,
    );
    gate.reserve(0, 2, 0);
    gate.confirm(0, 2, 0);
    gate.rollback(0, 2, 0);
    expect(gate.eligibleAt(0, 1, 0)).toBe(500);
  });
});
