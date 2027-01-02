import type { AdaptiveEvent } from "../adaptive-capacity.js";
import type { ControllerEvent, JobTotals } from "../controller.js";
import type { GroupLifecycleEvent } from "../dynamic-group-controller.js";
import type { SlotEvent } from "../rate-controller.js";
import type { ThroughputOnlyEvent } from "../throughput-controller.js";
import type { Counts } from "./counts.js";
import type { Effects } from "./effects.js";
import type { EventSink } from "./event-hub.js";
import type { JobOutcome } from "./job.js";

/** What events say about the call they belong to. */
export type CallIdentity = Readonly<{
  id: string;
  name?: string | undefined;
  group?: string | undefined;
}>;

/** `Omit` that keeps a union apart. */
type WithoutKeys<Union, Keys extends PropertyKey> = Union extends unknown
  ? Omit<Union, Keys>
  : never;

/** An event without the fields the reporter fills in. */
export type EventBody = WithoutKeys<
  ControllerEvent | ThroughputOnlyEvent | GroupLifecycleEvent | AdaptiveEvent,
  "controllerId" | "occurredAt"
>;

export type JobEventBody = WithoutKeys<
  Extract<
    ControllerEvent | SlotEvent | ThroughputOnlyEvent,
    Readonly<{ jobId: string }>
  >,
  "controllerId" | "occurredAt" | "jobId" | "taskName" | "group"
>;

/** Counts outcomes and turns state changes into events, in commit order. */
export class Reporter {
  readonly #controllerId: string;
  readonly #now: () => number;
  readonly #events: EventSink;
  readonly #effects: Effects;
  readonly #totals: Counts["totals"];

  constructor(
    controllerId: string,
    now: () => number,
    events: EventSink,
    effects: Effects,
    { totals }: Counts,
  ) {
    this.#controllerId = controllerId;
    this.#now = now;
    this.#events = events;
    this.#effects = effects;
    this.#totals = totals;
  }

  totals(): JobTotals {
    return Object.freeze({ ...this.#totals });
  }

  countAccepted(): void {
    this.#totals.accepted++;
  }

  countStarted(): void {
    this.#totals.started++;
  }

  /** Counts and announces the one outcome of a job. */
  finished(call: CallIdentity, durationMs: number, outcome: JobOutcome): void {
    const error = outcome.ok ? undefined : outcome.error;
    const reason = error === undefined ? undefined : rejectionReason(error);
    if (reason !== undefined) {
      this.#totals.rejected++;
      this.emitFor(call, () => ({ type: "job-rejected", reason }));
      return;
    }
    const kind = outcomeKind(error);
    this.#totals[kind === "timed-out" ? "timedOut" : kind]++;
    this.emitFor(call, () => ({
      type: "job-finished",
      outcome: kind,
      durationMs,
      ...(error === undefined ? {} : { error }),
    }));
  }

  /**
   * Emits an event in commit order. `body` is only built if someone listens. A
   * clock that throws costs the event, and never the state change it is about.
   */
  emit(body: () => EventBody): void {
    if (!this.#events.active) return;
    this.#effects.attempt(() => {
      const event = {
        ...body(),
        controllerId: this.#controllerId,
        occurredAt: this.#now(),
      };
      this.#effects.push(() => this.#events.emit(event));
    });
  }

  emitFor(call: CallIdentity, body: () => JobEventBody): void {
    this.emit(
      () =>
        ({
          ...body(),
          jobId: call.id,
          ...(call.name === undefined ? {} : { taskName: call.name }),
          ...(call.group === undefined ? {} : { group: call.group }),
        }) as EventBody,
    );
  }
}

function outcomeKind(error: Readonly<{ type: string }> | undefined) {
  switch (error?.type) {
    case undefined:
      return "succeeded";
    case "cancelled":
    case "timed-out":
      return error.type;
    default:
      return "failed";
  }
}

/** The errors that mean a call was never accepted. */
function rejectionReason(error: Readonly<{ type: string }>) {
  switch (error.type) {
    case "queue-full":
    case "waiting-room-full":
    case "deadline-unreachable":
    case "already-queued":
    case "invalid-call-options":
    case "controller-closed":
    case "unmatched-group":
    case "group-resolution-failed":
    case "group-capacity-reached":
      return error.type;
    default:
      return undefined;
  }
}
