import {
  createGroupedRateController,
  createInMemorySynchronization,
  createRateController,
  createThroughputController,
  minutes,
  type RateControllerEvent,
  type RateControllerOptions,
  type SynchronizationScope,
  type ThroughputControllerOptions,
  type ThroughputRule,
} from "../../src/index.js";
import { ScriptedScope } from "./scripted-scope.js";
import { type Item, ManualTask, recordEvents } from "./tasks.js";
import { VirtualClock } from "./virtual-clock.js";

/** A rate controller whose scope a test controls. */
export function setupRate(
  options: Partial<RateControllerOptions> = {},
  scope = new ScriptedScope(),
) {
  const clock = new VirtualClock();
  const controller = createRateController({
    concurrency: 2,
    clock,
    synchronization: scope,
    ...options,
  });
  const task = new ManualTask();
  const recorded = recordEvents<RateControllerEvent>(controller);
  return {
    clock,
    controller,
    run: controller.wrap(task.run),
    scope,
    task,
    ...recorded,
  };
}

/** A throughput controller whose scope a test controls. */
export function setupThroughput(
  options: Partial<ThroughputControllerOptions> = {},
  clock = new VirtualClock(),
  scope = new ScriptedScope(
    createInMemorySynchronization({ clock }).scope("rate"),
  ),
) {
  const controller = createThroughputController({
    limit: 2,
    per: minutes(1),
    strategy: { type: "sliding-window" },
    clock,
    synchronization: scope,
    ...options,
  });
  const task = new ManualTask();
  return { clock, controller, run: controller.wrap(task.run), scope, task };
}

export const createGrouped = (synchronization: SynchronizationScope) =>
  createGroupedRateController({
    groups: { free: { concurrency: 1 }, paid: { concurrency: 2 } },
    groupBy: ({ id }: Item) => (id < 10 ? "free" : "paid"),
    globalConcurrency: 2,
    synchronization,
  });

export const perMinute = (limit: number): ThroughputRule => ({
  limit,
  per: minutes(1),
  strategy: { type: "sliding-window" },
});
