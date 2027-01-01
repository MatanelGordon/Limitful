import {
  createGroupedRateController,
  createRateController,
  createThroughputController,
  minutes,
} from "../src/index.js";
import {
  describeControllerContract,
  type Subject,
} from "./support/contract.js";
import type { Item } from "./support/tasks.js";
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

// GRC-011 and every shared case, through one group
describeControllerContract(
  "GroupedRateController",
  ({ executionTimeout, maxQueued, overflow, queueWaitTimeout, ...options }) => {
    const group = "main";
    const controller = createGroupedRateController({
      ...options,
      groups: {
        main: {
          concurrency: 1,
          executionTimeout,
          maxQueued,
          overflow,
          queueWaitTimeout,
        },
        other: { concurrency: 3 },
      },
      groupBy: (_: Item) => group,
      globalConcurrency: 2,
    });
    // Its calls can also fail with routing errors, which no shared case expects.
    const subject = {
      ...controller,
      canStartNow: (call?: object) =>
        controller.canStartNow({ ...call, group }),
      estimateStart: (call?: object) =>
        controller.estimateStart({ ...call, group }),
    } as unknown as Subject;
    return {
      controller: subject,
      next: async (task) => {
        await settle();
        task.succeedAll();
        await settle();
      },
    };
  },
);
