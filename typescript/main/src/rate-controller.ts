import type {
  AdaptiveCapacityPolicy,
  AdaptiveEvent,
  AdaptiveSnapshot,
} from "./adaptive-capacity.js";
import type {
  CommonControllerOptions,
  ConcurrencyCallOptions,
  Controller,
  ControllerEvent,
  ControllerSnapshot,
} from "./controller.js";
import { limitConcurrency } from "./internal/concurrency-limit.js";
import { readConnection } from "./internal/connection.js";
import { createScheduledController } from "./internal/controller-base.js";
import {
  queueWarnings,
  readOwnerOptions,
  readQueueOptions,
} from "./internal/options.js";
import { requireInteger } from "./internal/validate.js";

export type RateControllerOptions = CommonControllerOptions &
  Readonly<{
    /** The most tasks that may run at the same time. */
    concurrency: number;
    /** Moves the limit with the load, never above `concurrency`. Without it, the limit is fixed. */
    adaptive?: AdaptiveCapacityPolicy | undefined;
  }>;

export type RateControllerSnapshot = ControllerSnapshot &
  Readonly<{
    concurrency: number;
    /** The limit in force now. It differs from `concurrency` only with an adaptive policy. */
    effectiveConcurrency: number;
    /** Only with an adaptive policy. */
    adaptive?: AdaptiveSnapshot;
  }>;

/** Events of a {@link RateController}. */
export type RateControllerEvent = ControllerEvent | SlotEvent | AdaptiveEvent;

/** Slots follow the physical task, not the outcome its caller already has. */
export type SlotEvent = Readonly<{
  type: "slot-acquired" | "slot-released";
  controllerId: string;
  occurredAt: number;
  jobId: string;
  taskName?: string;
  group?: string;
  inFlight: number;
}>;

/** Limits how many tasks run at the same time. */
export interface RateController extends Controller<
  RateControllerSnapshot,
  RateControllerEvent,
  ConcurrencyCallOptions
> {
  readonly kind: "rate-controller";
}

/**
 * Creates a controller that runs at most `concurrency` tasks at once and queues
 * the rest.
 *
 * It limits running work, not calls per second. For that, use a throughput
 * controller.
 */
export function createRateController(
  options: RateControllerOptions,
): RateController {
  const concurrency = requireInteger("concurrency", options.concurrency);
  const connection = readConnection(
    options,
    { ceiling: concurrency },
    {
      name: "RateController",
      limit: "rate",
    },
  );
  const lane = readQueueOptions(options);
  const limit = limitConcurrency(concurrency, connection);
  const { adaptation, controller, scheduler } = createScheduledController<
    RateControllerEvent,
    ConcurrencyCallOptions
  >({
    idPrefix: "rate",
    owner: readOwnerOptions(options),
    warnings: queueWarnings(lane),
    lanes: [lane],
    limit,
  });
  return Object.freeze({
    ...controller,
    kind: "rate-controller",
    snapshot: () =>
      Object.freeze({
        ...scheduler.snapshot(),
        concurrency,
        effectiveConcurrency: limit.gate.limit,
        ...(adaptation && { adaptive: adaptation.snapshot() }),
      }),
  });
}
