import type {
  AdmissionOptions,
  CallOptions,
  ConcurrencyCallOptions,
  ConfigurationWarning,
  Controller,
  ControllerEvent,
} from "../controller.js";
import type { ClaimSource } from "./claims.js";
import { invalidCallOptions } from "./call-options.js";
import { EventHub } from "./event-hub.js";
import type { Gate } from "./gate.js";
import { createId, createIdSource } from "./identity.js";
import type { LaneOptions } from "./lane.js";
import { announceWarnings, type Owner } from "./options.js";
import { Scheduler } from "./scheduler.js";
import { type Host, type Route, wrapResultTask, wrapTask } from "./wrap.js";

/** The methods every controller shares. Only `snapshot` and `kind` differ. */
type SharedMethods<
  Event extends Readonly<{ type: string }>,
  Options extends ConcurrencyCallOptions,
> = Omit<Controller<never, Event, Options>, "snapshot">;

export type ScheduledControllerOptions = Readonly<{
  idPrefix: string;
  owner: Owner;
  warnings: readonly ConfigurationWarning[];
  lanes: readonly LaneOptions[];
  gate: Gate;
  claims?: ClaimSource | undefined;
  /** The most credits one call may cost. Undefined refuses `cost`. */
  maxCost?: (() => number) | undefined;
  announces?: "slots" | "credits";
  dispatchBatch?: number;
}>;

/** Builds the scheduler of a single-queue controller and the methods around it. */
export function createScheduledController<
  Event extends Readonly<{ type: string }>,
  Options extends ConcurrencyCallOptions = CallOptions,
>(
  options: ScheduledControllerOptions,
): { controller: SharedMethods<Event, Options>; scheduler: Scheduler } {
  const { owner } = options;
  const id = createId(options.idPrefix);
  const events = new EventHub<Event | ControllerEvent>(owner.onListenerError);
  const scheduler = new Scheduler({
    controllerId: id,
    clock: owner.clock,
    gracefulShutdownPeriod: owner.gracefulShutdownPeriod,
    gate: options.gate,
    lanes: options.lanes,
    claims: options.claims,
    events: events as EventHub<Readonly<{ type: string }>>,
    announces: options.announces,
    ...(options.dispatchBatch === undefined
      ? {}
      : { dispatchBatch: options.dispatchBatch }),
  });
  const maxCost = (): number | undefined => options.maxCost?.();
  const route: Route = {
    ok: true,
    open: () => ({ ok: true, scheduler, lane: 0, maxCost: maxCost() }),
    room: () => scheduler.roomIn(0),
  };
  const host: Host = {
    createJobId: createIdSource("job"),
    accepting: () => scheduler.accepting,
    onClosing: (listener) => scheduler.onClosing(listener),
    route: () => route,
    report: (call, error) => scheduler.report(call, error),
  };
  // `Options` differs per controller only in whether it has `cost`, which is checked here.
  const couldStart = (call: AdmissionOptions): boolean =>
    invalidCallOptions(call, { maxCost: maxCost() }) === undefined;

  return {
    scheduler,
    controller: {
      id,
      warnings: announceWarnings(options.warnings, owner),
      wrap: (task, wrapOptions) => wrapTask(host, task, wrapOptions),
      wrapResult: (task, wrapOptions) =>
        wrapResultTask(host, task, wrapOptions),
      canStartNow: (call) => {
        const asked = (call ?? {}) as AdmissionOptions;
        return couldStart(asked) && scheduler.canStartNow(0, asked.cost);
      },
      estimateStart: (call) => {
        const asked = (call ?? {}) as AdmissionOptions;
        return couldStart(asked)
          ? scheduler.estimateStart(0, asked)
          : { type: "unknown" };
      },
      subscribe: (listener) => events.subscribe(listener as never),
      close: (closeOptions) => scheduler.close(closeOptions),
    },
  };
}
