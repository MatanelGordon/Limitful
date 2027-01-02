import type {
  AccumulatorError,
  AccumulatorEvent,
  AccumulatorSnapshot,
} from "../../async-accumulator.js";
import type { Effects } from "../effects.js";
import type { EventHub } from "../event-hub.js";
import type { ItemOutcome } from "./items.js";

type WithoutTime<Event> = Event extends unknown
  ? Omit<Event, "occurredAt">
  : never;

/** Counts outcomes and turns state changes into events, in commit order. */
export class AccumulatorReporter {
  readonly #now: () => number;
  readonly #events: EventHub<AccumulatorEvent>;
  readonly #effects: Effects;
  readonly #totals = {
    accepted: 0,
    rejected: 0,
    succeeded: 0,
    failed: 0,
    cancelled: 0,
    timedOut: 0,
    batches: 0,
  };

  constructor(
    now: () => number,
    events: EventHub<AccumulatorEvent>,
    effects: Effects,
  ) {
    this.#now = now;
    this.#events = events;
    this.#effects = effects;
  }

  totals(): AccumulatorSnapshot["totals"] {
    return Object.freeze({ ...this.#totals });
  }

  /**
   * `body` is only built if someone listens. A clock that throws costs the event,
   * and never the state change that it is about.
   */
  emit(body: () => WithoutTime<AccumulatorEvent>): void {
    if (!this.#events.active) return;
    try {
      const event = { ...body(), occurredAt: this.#now() } as AccumulatorEvent;
      this.#effects.push(() => this.#events.emit(event));
    } catch (error) {
      this.#effects.push(() => this.#events.report(error));
    }
  }

  accepted(jobId: string, queueDepth: number): void {
    this.#totals.accepted++;
    this.emit(() => ({ type: "item-queued", jobId, queueDepth }));
  }

  batchCalled(): void {
    this.#totals.batches++;
  }

  rejected(jobId: string, reason: AccumulatorError["type"]): void {
    this.#totals.rejected++;
    this.emit(() => ({ type: "item-rejected", jobId, reason }));
  }

  finished(jobId: string, result: ItemOutcome): void {
    const outcome = result.ok
      ? "succeeded"
      : result.error.type === "cancelled" || result.error.type === "timed-out"
        ? result.error.type
        : "failed";
    this.#totals[outcome === "timed-out" ? "timedOut" : outcome]++;
    this.emit(() => ({
      type: "item-finished",
      jobId,
      outcome,
      ...(result.ok ? {} : { error: result.error }),
    }));
  }
}
