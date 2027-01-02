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
import { invalidCallOptions } from "./call-options.js";
import { EventHub } from "./event-hub.js";
import { createId, createIdSource } from "./identity.js";
import type { LaneOptions } from "./lane.js";
import { enforce, type Enforced, type Limit } from "./limit.js";
import { announceWarnings, type Owner } from "./options.js";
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
  limit: Limit;
  router?: Router;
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
): Enforced &
  Readonly<{
    controller: SharedMethods<Event, Options, Failure, Admission>;
  }> {
  const { limit, owner } = options;
  const id = createId(options.idPrefix);
  const events = new EventHub<Event | ControllerEvent>(owner.onListenerError);
  const enforced = enforce(limit, {
    controllerId: id,
    clock: owner.clock,
    gracefulShutdownPeriod: owner.gracefulShutdownPeriod,
    lanes: options.lanes,
    events,
  });
  const { scheduler } = enforced;
  const maxCost = (): number | undefined => limit.maxCost?.();
  const { router } = options;
  const routes = scheduler.lanes.map(
    ({ index, options: { group }, room }): Route => ({
      ok: true,
      group,
      open: () => ({
        ok: true,
        scheduler,
        lane: index,
        maxCost: maxCost(),
        maxCostReason: limit.maxCostReason?.(),
      }),
      room: () => room,
    }),
  );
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
    ...enforced,
    controller: {
      id,
      warnings: announceWarnings(
        [...options.warnings, ...(limit.adaptive?.policy.warnings ?? [])],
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
