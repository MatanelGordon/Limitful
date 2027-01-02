import {
  createThroughputController,
  seconds,
  type ThroughputControllerOptions,
} from "../../src/index.js";
import { item, type Item } from "./tasks.js";
import { VirtualClock } from "./virtual-clock.js";

export const SLIDING = { type: "sliding-window" } as const;
export const FIXED = { type: "fixed-window" } as const;

/** A throughput controller whose tasks record when they start. */
export function setupThroughput(
  options: Partial<ThroughputControllerOptions> = {},
) {
  const clock = new VirtualClock(0);
  const controller = createThroughputController({
    limit: 2,
    per: seconds(1),
    strategy: SLIDING,
    clock,
    ...options,
  });
  /** `[id, time]` of every start. */
  const starts: [number, number][] = [];
  const run = controller.wrap(({ id }: Item) => {
    starts.push([id, clock.now()]);
    return id;
  });
  const submit = (count: number, cost?: number): void => {
    for (let id = 0; id < count; id++) {
      void run(item(id), cost === undefined ? {} : { cost });
    }
  };
  const times = () => starts.map(([, at]) => at);
  return { clock, controller, run, starts, submit, times };
}
