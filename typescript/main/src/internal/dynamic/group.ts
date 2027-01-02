import type { Clock } from "../../clock.js";
import type { ControllerEvent } from "../../controller.js";
import type { DynamicGroupEvent } from "../../dynamic-group-controller.js";
import { limitConcurrency } from "../concurrency-limit.js";
import type { Counts } from "../counts.js";
import type { Effects } from "../effects.js";
import type { EventHub, EventSink } from "../event-hub.js";
import { enforce } from "../limit.js";
import type { RoomSource } from "../mapper.js";
import type { Owner } from "../options.js";
import type { Scheduler } from "../scheduler.js";
import type { OpenReturns } from "../synchronization/claim-returns.js";
import { ThroughputLimit } from "../throughput/throughput-limit.js";
import type { TimeQueue } from "../time-queue.js";
import type { Destination } from "../wrap.js";
import type { GlobalLimit, Member } from "./global-limit.js";
import type { GroupPolicy } from "./group-policy.js";

export type GroupOptions = Readonly<{
  controllerId: string;
  key: string;
  policy: GroupPolicy;
  owner: Owner;
  /** The owner's clock, as {@link shareClock} gives it to every group. */
  clock: Clock;
  events: EventHub<DynamicGroupEvent>;
  /** The same for all groups: the order of events and tasks, and the sums of their work. */
  shared: Readonly<{ effects: Effects; counts: Counts }>;
  globalLimit: GlobalLimit | undefined;
  /** Unlike `controllerId`, no two groups have the same one, also not for one key. */
  claimantId: string;
  /** What all groups still have to give back to their scopes. */
  openReturns: OpenReturns;
  /** What an earlier group for this key knew about its scope. */
  lastInstances: number | undefined;
}>;

/** One live key: a scheduler of its own, and since when it has had nothing to do. */
export class Group {
  readonly key: string;
  readonly policy: GroupPolicy;
  readonly scheduler: Scheduler;
  readonly destination: Destination;
  isClosing = false;
  readonly #owner: Owner;
  #member: Member | undefined;
  /** How long until a new child would allow nothing that this one does not. */
  readonly #usedFor: () => number;
  /** The last call or the end of the last work, whichever came later. */
  #idleSince = 0;

  constructor(options: GroupOptions) {
    const { globalLimit, key, owner, policy } = options;
    const { connection } = policy;
    const clock = policy.clock ?? options.clock;
    this.key = key;
    this.policy = policy;
    this.#owner = owner;

    const limit =
      policy.limit.type === "rate"
        ? limitConcurrency(policy.limit.concurrency, connection)
        : new ThroughputLimit(policy.limit.rule, connection, clock.now());
    const { freshAt, scheduler } = enforce(limit, {
      controllerId: options.controllerId,
      clock,
      lanes: [{ ...policy.lane, group: key }],
      events: new GroupEvents(options.events, key),
      shared: options.shared,
      gracefulShutdownPeriod:
        policy.gracefulShutdownPeriod ?? owner.gracefulShutdownPeriod,
      claimantId: options.claimantId,
      openReturns: options.openReturns,
      lastInstances: options.lastInstances,
      behind: (gate) => (this.#member = globalLimit?.join(gate)) ?? gate,
      onIdle: () => this.touch(),
    });
    this.scheduler = scheduler;
    this.#member?.attach(scheduler);
    this.#usedFor = () => {
      const now = clock.now();
      return Math.max(0, freshAt(now) - now);
    };
    this.destination = {
      ok: true,
      scheduler,
      lane: 0,
      maxCost: limit.maxCost?.(),
      maxCostReason: limit.maxCostReason?.(),
    };
    this.touch();
  }

  /** A call is coming, which may turn out to be refused, or the last work has ended. */
  touch(): void {
    this.#idleSince = this.#owner.clock.now();
  }

  get idleForMs(): number {
    return this.#owner.clock.now() - this.#idleSince;
  }

  get room(): RoomSource | undefined {
    return this.scheduler.lanes[0]?.room;
  }

  /** When to look again whether this group can go. A time that has passed means now. */
  evictableAt(idleTimeToLive: number): number {
    const now = this.#owner.clock.now();
    return this.scheduler.isIdle
      ? Math.max(this.#idleSince + idleTimeToLive, now + this.#usedFor())
      : now + idleTimeToLive;
  }

  close(mode: "drain" | "cancel-pending"): PromiseLike<unknown> {
    const closed = this.scheduler.close({ mode });
    if (this.isClosed) this.#member?.leave();
    return closed;
  }

  get isClosed(): boolean {
    return this.scheduler.isClosed;
  }
}

/** Passes the events of one child on to the listeners of the owner, with its key. */
class GroupEvents implements EventSink {
  readonly #events: EventHub<DynamicGroupEvent>;
  readonly #group: string;

  constructor(events: EventHub<DynamicGroupEvent>, group: string) {
    this.#events = events;
    this.#group = group;
  }

  get active(): boolean {
    return this.#events.active;
  }

  emit(event: Readonly<{ type: string }>): void {
    // The owner has a state of its own, and announces groups in its own way.
    if (event.type === "controller-state-changed") return;
    this.#events.emit({ ...(event as ControllerEvent), group: this.#group });
  }
}

/**
 * The same clock with one timer for everyone who uses it, and one more for
 * background work. The queues hold the due times.
 */
export const shareClock = (
  clock: Clock,
  foreground: TimeQueue,
  background: TimeQueue,
): Clock => ({
  now: () => clock.now(),
  setTimer: (callback, delay, options) => {
    // Without a delay, the point is to let the event loop run first.
    if (delay <= 0) return clock.setTimer(callback, delay, options);
    const timers = options?.background ? background : foreground;
    const entry = timers.add(clock.now() + delay, callback);
    return { cancel: () => timers.remove(entry) };
  },
});
