/** Delivers events synchronously and keeps a throwing listener away from the emitter. */
export class EventHub<Event extends object> {
  readonly #listeners = new Set<
    Readonly<{ listener: (event: Event) => void }>
  >();
  readonly #onListenerError: ((error: unknown) => void) | undefined;

  constructor(onListenerError?: (error: unknown) => void) {
    this.#onListenerError = onListenerError;
  }

  subscribe(listener: (event: Event) => void): () => void {
    const entry = { listener };
    this.#listeners.add(entry);
    return () => {
      this.#listeners.delete(entry);
    };
  }

  emit(event: Event): void {
    Object.freeze(event);
    for (const { listener } of Array.from(this.#listeners)) {
      try {
        // `void` in the listener type also admits async functions.
        const returned: unknown = listener(event);
        if (returned instanceof Promise) {
          returned.catch((error: unknown) => this.#report(error));
        }
      } catch (error) {
        this.#report(error);
      }
    }
  }

  #report(error: unknown): void {
    try {
      this.#onListenerError?.(error);
    } catch {
      // The hook is the last place a telemetry failure can go.
    }
  }
}
