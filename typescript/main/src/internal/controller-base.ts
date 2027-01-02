import type {
  AdmissionOptions,
  CallOptions,
  ConcurrencyCallOptions,
  ConfigurationWarning,
  Controller,
  ControllerEvent,
} from "../controller.js";
import {
  type GroupRoutingError,
  type LimitfulError,
  libraryError,
} from "../errors.js";
import type { AdaptiveOutcome } from "../adaptive-capacity.js";
import { Adaptation, type AdaptiveLimit } from "./adaptive/adaptation.js";
import { invalidCallOptions } from "./call-options.js";
import { EventHub } from "./event-hub.js";
import type { Gate } from "./gate.js";
import { createId, createIdSource } from "./identity.js";
import type { LaneOptions } from "./lane.js";
import { announceWarnings, type Owner } from "./options.js";
import { Scheduler } from "./scheduler.js";
import type { ClaimSource } from "./synchronization/claim-desk.js";
import { limitClaims } from "./synchronization/claim-window.js";
import { type Host, type Route, wrapResultTask, wrapTask } from "./wrap.js";

/** The methods every controller shares. Only `snapshot` and `kind` differ. */
type SharedMethods<
  Event extends Readonly<{ type: string }>,
  Options extends ConcurrencyCallOptions,
  Failure extends object,
  Admission extends readonly unknown[],
> = Omit<
  Controller<never, Event, Options, object, Failure, Admission>,
  "snapshot"
>;

/** Sends each call to one of several queues. Without it, every call goes to lane 0. */
export type Router = Readonly<{
  route: (input: object, jobId: string) => number | GroupRoutingError;
  /** The lane a hypothetical call asks about, or undefined if it does not exist. */
  laneOf: (call: object) => number | undefined;
}>;

export type ScheduledControllerOptions = Readonly<{
  idPrefix: string;
  owner: Owner;
  warnings: readonly ConfigurationWarning[];
  lanes: readonly LaneOptions[];
  gate: Gate;
  router?: Router;
  /** Asks a synchronization scope before every start. */
  claims?: Omit<ClaimSource, "clock"> | undefined;
  /** The most credits one call may cost. Undefined refuses `cost`. */
  maxCost?: (() => number) | undefined;
  announces?: "slots" | "credits";
  dispatchBatch?: number;
  /** Lets a policy move the limit. Undefined when the user gave none. */
  adaptive?: AdaptiveLimit | undefined;
}>;

/** Builds the scheduler of a single-queue controller and the methods around it. */
export function createScheduledController<
  Event extends Readonly<{ type: string }>,
  Options extends ConcurrencyCallOptions = CallOptions,
  Failure extends object = LimitfulError,
  Admission extends readonly unknown[] = [
    options?: Omit<Options, "id" | "signal">,
  ],
>(
  options: ScheduledControllerOptions,
): {
  controller: SharedMethods<Event, Options, Failure, Admission>;
  scheduler: Scheduler;
  adaptation: Adaptation | undefined;
} {
  const { claims, owner } = options;
  const id = createId(options.idPrefix);
  const events = new EventHub<Event | ControllerEvent>(owner.onListenerError);
  const adaptation =
    options.adaptive && new Adaptation(options.adaptive, owner.clock);
  const scheduler = new Scheduler({
    controllerId: id,
    clock: owner.clock,
    gracefulShutdownPeriod: owner.gracefulShutdownPeriod,
    gate:
      claims === undefined
        ? (adaptation?.watch(options.gate) ?? options.gate)
        : limitClaims(options.gate, options.lanes.length),
    // A task that ran was routed to its group, so its error is never about routing.
    onOutcome:
      adaptation &&
      ((outcome) => adaptation.observe(outcome as AdaptiveOutcome)),
    onQueued: adaptation && (() => adaptation.onQueued()),
    lanes: options.lanes,
    claims: claims && { ...claims, clock: owner.clock },
    events: events as EventHub<Readonly<{ type: string }>>,
    announces: options.announces,
    ...(options.dispatchBatch === undefined
      ? {}
      : { dispatchBatch: options.dispatchBatch }),
  });
  adaptation?.attach(scheduler);
  const maxCost = (): number | undefined => options.maxCost?.();
  const { router } = options;
  const routes = options.lanes.map((_, lane): Route => {
    const room = scheduler.roomIn(lane);
    return {
      ok: true,
      open: () => ({ ok: true, scheduler, lane, maxCost: maxCost() }),
      room: () => room,
    };
  });
  const host: Host = {
    createJobId: createIdSource("job"),
    accepting: () => scheduler.accepting,
    onClosing: (listener) => scheduler.onClosing(listener),
    route: (input, jobId) => {
      const lane = router?.route(input, jobId) ?? 0;
      return typeof lane === "number"
        ? (routes[lane] as Route)
        : { ok: false, error: libraryError(lane) };
    },
    report: (call, error) => scheduler.report(call, error),
  };
  /** What a query is about, or undefined if such a call would be refused. */
  const readQuery = (
    asked: readonly unknown[],
  ): (AdmissionOptions & { lane: number }) | undefined => {
    const call = (asked[0] ?? {}) as AdmissionOptions;
    const lane = router === undefined ? 0 : router.laneOf(call);
    return lane === undefined ||
      invalidCallOptions(call, { maxCost: maxCost() }) !== undefined
      ? undefined
      : { ...call, lane };
  };

  return {
    scheduler,
    adaptation,
    controller: {
      id,
      warnings: announceWarnings(
        [...options.warnings, ...(adaptation?.warnings ?? [])],
        owner,
      ),
      wrap: (task, wrapOptions) => wrapTask(host, task, wrapOptions),
      wrapResult: (task, wrapOptions) =>
        wrapResultTask(host, task, wrapOptions),
      canStartNow: (...asked) => {
        const query = readQuery(asked);
        return (
          query !== undefined && scheduler.canStartNow(query.lane, query.cost)
        );
      },
      estimateStart: (...asked) => {
        const query = readQuery(asked);
        return query === undefined
          ? { type: "unknown" }
          : scheduler.estimateStart(query.lane, query);
      },
      subscribe: (listener) => events.subscribe(listener as never),
      close: (closeOptions) => scheduler.close(closeOptions),
    },
  };
}
