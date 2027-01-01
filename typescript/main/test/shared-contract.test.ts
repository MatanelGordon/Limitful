import {
  createRateController,
  createThroughputController,
  minutes,
} from "../src/index.js";
import { describeControllerContract } from "./support/contract.js";
import { settle } from "./support/virtual-clock.js";

describeControllerContract("RateController", (options) => ({
  controller: createRateController({ concurrency: 1, ...options }),
  next: async (task) => {
    await settle();
    task.succeedAll();
    await settle();
  },
}));

describeControllerContract("ThroughputController", (options) => ({
  controller: createThroughputController({
    limit: 1,
    per: minutes(1),
    strategy: { type: "sliding-window" },
    ...options,
  }),
  next: () => options.clock.advance(60_000),
}));
