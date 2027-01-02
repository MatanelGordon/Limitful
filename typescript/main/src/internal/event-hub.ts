import { ignoreRejection } from "./user-values.js";
import { requireFunction } from "./validate.js";

/** Where a reporter sends its events. */
export type EventSink = Pick<
  EventHub<Readonly<{ type: string }>>,
  "active" | "emit"
>;

/** Delivers events synchronously and keeps a throwing listener away from the emitter. */
export class EventHub<Event> {
  readonly #listeners = new Map<symbol, (event: Event) => void>();
  readonly #onListenerError: ((error: unknown) => void) | undefined;

  constructor(onListenerError?: (error: unknown) => void) {
    this.#onListenerError = onListenerError;
  }

  /** False when building an event would be wasted work. */
  get active(): boolean {
    return this.#listeners.size > 0;
  }

  subscribe(listener: (event: Event) => void): () => void {
    requireFunction("The listener", listener);
    const id = Symbol("subscription");
    this.#listeners.set(id, listener);
    return () => {
      this.#listeners.delete(id);
    };
  }

  emit(event: Event): void {
    Object.freeze(event);
    // Only listeners that were subscribed when the event is delivered receive it.
    const listeners = Array.from(this.#listeners.values());
    for (const listener of listeners) {
      try {
        // `void` in the listener type also admits async functions.
        const returned: unknown = listener(event);
        if (returned instanceof Promise) {
          returned.catch((error: unknown) => this.report(error));
        }
      } catch (error) {
        this.report(error);
      }
    }
  }

  /** Passes a failure of user code to the caller's hook. */
  report(error: unknown): void {
    try {
      const returned: unknown = this.#onListenerError?.(error);
      ignoreRejection(returned);
    } catch {
      // The hook is the last place a telemetry failure can go.
    }
  }
}
