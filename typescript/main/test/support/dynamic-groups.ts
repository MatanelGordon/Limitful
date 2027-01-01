import {
  createDynamicGroupController,
  type DynamicGroupControllerOptions,
  type DynamicGroupEvent,
  type DynamicRateGroup,
  type DynamicThroughputGroup,
  milliseconds,
  seconds,
} from "../../src/index.js";
import { ManualTask, recordEvents } from "./tasks.js";
import { settle, VirtualClock } from "./virtual-clock.js";

export type Request = Readonly<{ id: number; tenant: string }>;
export type Options = DynamicGroupControllerOptions<Request>;

export const TTL = 1_000;
export const call = (id: number, tenant = "a"): Request => ({ id, tenant });
export const rate = (limit = 1): DynamicRateGroup => ({
  limit,
  maxQueued: 100,
});
export const perSecond = (limit = 1): DynamicThroughputGroup => ({
  limit,
  per: seconds(1),
  strategy: { type: "sliding-window" },
  maxQueued: 100,
});

export function setup(options: Partial<Options> = {}) {
  const clock = new VirtualClock();
  const configured: string[] = [];
  const controller = createDynamicGroupController<Request>({
    groupBy: ({ tenant }) => tenant,
    configureGroup: (key) => {
      configured.push(key);
      return rate();
    },
    idleTimeToLive: milliseconds(TTL),
    maxActiveGroups: 10,
    clock,
    ...options,
  });
  const task = new ManualTask();
  const { events } = recordEvents(controller);
  const ofType = <Type extends DynamicGroupEvent["type"]>(type: Type) =>
    events.filter(
      (it): it is Extract<DynamicGroupEvent, { type: Type }> =>
        it.type === type,
    );
  return {
    clock,
    configured,
    controller,
    events,
    ofType,
    run: controller.wrap(task.run),
    task,
    finishAll: async () => {
      await settle();
      task.succeedAll();
      await settle();
    },
  };
}
