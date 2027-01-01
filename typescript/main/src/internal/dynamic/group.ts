import type { Clock } from "../../clock.js";
import type { ControllerEvent } from "../../controller.js";
import type { DynamicGroupEvent } from "../../dynamic-group-controller.js";
import { createConcurrencyGate } from "../../rate-controller.js";
import { DISPATCH_BATCH, ThroughputGate } from "../../throughput-controller.js";
import { EventHub } from "../event-hub.js";
import type { Gate } from "../gate.js";
import type { RoomSource } from "../mapper.js";
import type { Owner } from "../options.js";
import { Scheduler } from "../scheduler.js";
import { maxCostOf, ThroughputMeter } from "../throughput/meter.js";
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
  globalLimit: GlobalLimit | undefined;
}>;

/** One live key: a scheduler of its own, and since when it has had nothing to do. */
export class Group {
  readonly key: string;
  readonly policy: GroupPolicy;
  readonly scheduler: Scheduler;
  readonly destination: Destination;
  readonly room: RoomSource;
  isClosing = false;
  readonly #owner: Owner;
  readonly #member: Member | undefined;
  /** How long until a new child would allow nothing that this one does not. */
  readonly #usedFor: () => number;
  /** The last call or the end of the last work, whichever came later. */
  #idleSince = 0;
  #isSettled = false;

  constructor(options: GroupOptions) {
    const { globalLimit, key, owner, policy } = options;
    const { limit } = policy;
    const clock = policy.clock ?? options.clock;
    this.key = key;
    this.policy = policy;
    this.#owner = owner;

    let gate: Gate;
    if (limit.type === "rate") {
      gate = createConcurrencyGate(limit.concurrency);
      this.#usedFor = () => 0;
    } else {
      const throughput = new ThroughputGate(
        new ThroughputMeter(limit.rule, clock.now()),
      );
      gate = throughput;
      this.#usedFor = () => {
        const now = clock.now();
        return Math.max(0, throughput.meter.freshAt(now) - now);
      };
    }
    this.#member = globalLimit?.join(gate);
    this.scheduler = new GroupScheduler(
      {
        controllerId: options.controllerId,
        clock,
        gate: this.#member ?? gate,
        lanes: [{ ...policy.lane, group: key }],
        events: new GroupEvents(options.events, key),
        gracefulShutdownPeriod:
          policy.gracefulShutdownPeriod ?? owner.gracefulShutdownPeriod,
        announces: limit.type === "rate" ? "slots" : "credits",
        ...(limit.type === "rate" ? {} : { dispatchBatch: DISPATCH_BATCH }),
      },
      () => this.#noteIfEmpty(),
    );
    this.#member?.attach(this.scheduler);
    this.destination = {
      ok: true,
      scheduler: this.scheduler,
      lane: 0,
      maxCost: limit.type === "rate" ? undefined : maxCostOf(limit.rule),
    };
    this.room = this.scheduler.roomIn(0);
    this.touch();
  }

  /** A call is coming, which may turn out to be refused. */
  touch(): void {
    this.#idleSince = this.#owner.clock.now();
    this.#isSettled = false;
  }

  get idleForMs(): number {
    return this.#owner.clock.now() - this.#idleSince;
  }

  /** Nothing queued, waiting or running. Only then may the group be evicted. */
  get isEmpty(): boolean {
    const lane = this.scheduler.lanes[0];
    return (
      lane === undefined ||
      (lane.queued === 0 && lane.waiting.length === 0 && lane.inFlight === 0)
    );
  }

  /** When to look again whether this group can go. A time that has passed means now. */
  evictableAt(idleTimeToLive: number): number {
    const now = this.#owner.clock.now();
    return this.isEmpty
      ? Math.max(this.#idleSince + idleTimeToLive, now + this.#usedFor())
      : now + idleTimeToLive;
  }

  close(mode: "drain" | "cancel-pending"): PromiseLike<unknown> {
    const closed = this.scheduler.close({ mode });
    if (this.isClosed) this.#member?.leave();
    return closed;
  }

  get isClosed(): boolean {
    return this.scheduler.snapshot().state === "closed";
  }

  #noteIfEmpty(): void {
    if (this.#isSettled || !this.isEmpty) return;
    this.touch();
    this.#isSettled = true;
  }
}

/** Says when its queue was looked at, which also happens after the last job has ended. */
class GroupScheduler extends Scheduler {
  readonly #onWake: () => void;

  constructor(
    options: ConstructorParameters<typeof Scheduler>[0],
    onWake: () => void,
  ) {
    super(options);
    this.#onWake = onWake;
  }

  override wake(): void {
    super.wake();
    this.#onWake();
  }
}

/** Passes the events of one child on to the listeners of the owner, with its key. */
class GroupEvents extends EventHub<Readonly<{ type: string }>> {
  readonly #events: EventHub<DynamicGroupEvent>;
  readonly #group: string;

  constructor(events: EventHub<DynamicGroupEvent>, group: string) {
    super();
    this.#events = events;
    this.#group = group;
  }

  override get active(): boolean {
    return this.#events.active;
  }

  override emit(event: Readonly<{ type: string }>): void {
    // The owner has a state of its own, and announces groups in its own way.
    if (event.type === "controller-state-changed") return;
    this.#events.emit({ ...(event as ControllerEvent), group: this.#group });
  }
}

/**
 * The same clock with one timer for everyone who uses it. `timers` holds the
 * due times.
 */
export const shareClock = (clock: Clock, timers: TimeQueue): Clock => ({
  now: () => clock.now(),
  setTimer: (callback, delay) => {
    // Without a delay, the point is to let the event loop run first.
    if (delay <= 0) return clock.setTimer(callback, delay);
    const entry = timers.add(clock.now() + delay, callback);
    return { cancel: () => timers.remove(entry) };
  },
});
