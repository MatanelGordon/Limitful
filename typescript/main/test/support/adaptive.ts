import {
  type AdaptiveCapacityPolicy,
  type AdaptiveEvent,
  type AdaptiveSample,
  type AdaptiveSettings,
  type CapacityProposal,
  createAdaptivePolicy,
  createRateController,
  createThroughputController,
  type RateControllerOptions,
  seconds,
  type ThroughputControllerOptions,
} from "../../src/index.js";
import { item, type Item, ManualTask, recordEvents } from "./tasks.js";
import { settle, VirtualClock } from "./virtual-clock.js";

export const KEEP: CapacityProposal = { type: "keep", reason: "steady" };
export const NOMINAL: CapacityProposal = { type: "nominal", reason: "custom" };
export const set = (capacity: number): CapacityProposal => ({
  type: "set",
  capacity,
  reason: "custom",
});

/** A policy whose next proposal a test can change, and the samples it saw. */
export function manualPolicy(
  settings: AdaptiveSettings = {},
  first: CapacityProposal = KEEP,
) {
  const samples: AdaptiveSample[] = [];
  const control = {
    /** Runs inside the policy. May throw, or return anything. */
    propose: (_sample: AdaptiveSample): unknown => first,
    samples,
    policy: undefined as unknown as AdaptiveCapacityPolicy,
  };
  control.policy = createAdaptivePolicy({
    ...settings,
    initialState: { count: 0 },
    decide: (previous, sample) => {
      samples.push(sample);
      return {
        state: { count: previous.count + 1 },
        proposal: control.propose(sample) as CapacityProposal,
      };
    },
  });
  return control;
}

const isAdaptive = (event: Readonly<{ type: string }>) =>
  event.type === "capacity-changed" || event.type === "adaptation-rejected";

export function rateSetup(
  adaptive: AdaptiveCapacityPolicy | undefined,
  options: Partial<RateControllerOptions> = {},
) {
  const clock = new VirtualClock(0);
  const controller = createRateController({
    concurrency: 30,
    clock,
    adaptive,
    ...options,
  });
  const task = new ManualTask();
  const run = controller.wrap(task.run);
  const { events, types } = recordEvents(controller);
  let nextId = 0;
  return {
    clock,
    controller,
    run,
    task,
    types,
    /** Submits this many calls, which run until the test ends them. */
    load: (count: number) => {
      for (let turn = 0; turn < count; turn++) void run(item(++nextId));
    },
    adaptations: () => events.filter(isAdaptive) as unknown as AdaptiveEvent[],
    effective: () => controller.snapshot().effectiveConcurrency,
    finishAll: async () => {
      task.succeedAll();
      await settle();
    },
  };
}

export function throughputSetup(
  adaptive: AdaptiveCapacityPolicy | undefined,
  options: Partial<ThroughputControllerOptions> = {},
) {
  const clock = new VirtualClock(0);
  const controller = createThroughputController({
    limit: 30,
    per: seconds(1),
    strategy: { type: "sliding-window" },
    maxQueued: 100_000,
    clock,
    adaptive,
    ...options,
  });
  const starts: number[] = [];
  const run = controller.wrap(({ id }: Item) => {
    starts.push(clock.now());
    return id;
  });
  const { events } = recordEvents(controller);
  return {
    clock,
    controller,
    run,
    starts,
    load: (count: number, cost = 1) => {
      for (let id = 0; id < count; id++) void run(item(id), { cost });
    },
    adaptations: () => events.filter(isAdaptive) as unknown as AdaptiveEvent[],
    effective: () => controller.snapshot().effectiveLimit,
    startsBetween: (from: number, to: number) =>
      starts.filter((at) => at >= from && at < to).length,
  };
}
