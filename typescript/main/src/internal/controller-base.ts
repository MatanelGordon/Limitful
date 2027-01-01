import type {
  CallOptions,
  ConcurrencyCallOptions,
  ConfigurationWarning,
  Controller,
  ControllerEvent,
} from "../controller.js";
import type { LimitfulError } from "../errors.js";
import type { ClaimSource } from "./claims.js";
import { invalidCallOptions } from "./call-options.js";
import { EventHub } from "./event-hub.js";
import type { Gate } from "./gate.js";
import { createId, createIdSource } from "./identity.js";
import type { LaneOptions } from "./lane.js";
import { announceWarnings, type Owner } from "./options.js";
import { Scheduler } from "./scheduler.js";
import { type Host, wrapResultTask, wrapTask } from "./wrap.js";

/** The methods every controller shares. Only `snapshot` and `kind` differ. */
type SharedMethods<
  Event extends Readonly<{ type: string }>,
  Options extends ConcurrencyCallOptions,
> = Omit<
  Controller<never, Event, Options, object, LimitfulError>,
  "snapshot"
>;

export type ScheduledControllerOptions = Readonly<{
  idPrefix: string;
  owner: Owner;
  warnings: readonly ConfigurationWarning[];
  lanes: readonly LaneOptions[];
  gate: Gate;
  claims?: ClaimSource | undefined;
  /** The most credits one call may cost. Undefined refuses `cost`. */
  maxCost?: (() => number) | undefined;
  /** Emits `slot-acquired` and `slot-released`. */
  reportSlots?: boolean;
  dispatchBatch?: number;
}>;

/** Builds the scheduler of a single-queue controller and the methods around it. */
export function createScheduledController<
  Event extends Readonly<{ type: string }>,
  Options extends ConcurrencyCallOptions,
>(
  options: ScheduledControllerOptions,
): { controller: SharedMethods<Event, Options>; scheduler: Scheduler } {
  const { owner } = options;
  const id = createId(options.idPrefix);
  const events = new EventHub<Event | ControllerEvent>(owner.onListenerError);
  const reportSlot = options.reportSlots
    ? (type: "slot-acquired" | "slot-released") =>
        (job: Readonly<{ id: string; request: { name?: string | undefined } }>) =>
          scheduler.emitFor({ id: job.id, name: job.request.name }, () => ({
            type,
            inFlight: scheduler.inFlight,
          }))
    : undefined;
  const scheduler = new Scheduler({
    controllerId: id,
    clock: owner.clock,
    gracefulShutdownPeriod: owner.gracefulShutdownPeriod,
    gate: options.gate,
    lanes: options.lanes,
    claims: options.claims,
    events: events as EventHub<Readonly<{ type: string }>>,
    onStarted: reportSlot?.("slot-acquired"),
    onReleased: reportSlot?.("slot-released"),
    ...(options.dispatchBatch === undefined
      ? {}
      : { dispatchBatch: options.dispatchBatch }),
  });
  const maxCost = (): number | undefined => options.maxCost?.();
  const host: Host = {
    createJobId: createIdSource("job"),
    accepting: () => scheduler.accepting,
    route: () => ({ ok: true, scheduler, lane: 0, maxCost: maxCost() }),
    report: (call, error) => scheduler.report(call, error),
  };
  const couldStart = (call: CallOptions): boolean =>
    invalidCallOptions(call, { maxCost: maxCost() }) === undefined;

  return {
    scheduler,
    controller: {
      id,
      warnings: announceWarnings(options.warnings, owner),
      wrap: (task, wrapOptions) => wrapTask(host, task, wrapOptions),
      wrapResult: (task, wrapOptions) =>
        wrapResultTask(host, task, wrapOptions),
      canStartNow: (call: CallOptions = {}) =>
        couldStart(call) && scheduler.canStartNow(0, call.cost),
      estimateStart: (call: CallOptions = {}) =>
        couldStart(call)
          ? scheduler.estimateStart(0, call)
          : { type: "unknown" },
      subscribe: (listener) => events.subscribe(listener as never),
      close: (closeOptions) => scheduler.close(closeOptions),
    },
  };
}
