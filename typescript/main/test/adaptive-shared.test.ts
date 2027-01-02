import { describe, expect, it } from "vitest";
import {
  createDefaultOverclockPolicy,
  createInMemorySynchronization,
  createRateController,
  createThroughputController,
  seconds,
} from "../src/index.js";

const shared = () => ({
  adaptive: createDefaultOverclockPolicy({ nominal: 5 }),
  synchronization: createInMemorySynchronization().scope("api"),
});

describe("adaptive with synchronization", () => {
  // throughput-controller.md: independent overclock per process is forbidden
  it("is refused, because every process would adapt on its own", () => {
    expect(() =>
      createRateController({ concurrency: 10, ...shared() }),
    ).toThrow("adaptive cannot be combined with synchronization");
    expect(() =>
      createThroughputController({
        limit: 10,
        per: seconds(1),
        strategy: { type: "sliding-window" },
        ...shared(),
      }),
    ).toThrow("adaptive cannot be combined with synchronization");
  });
});
