import { Effects } from "./effects.js";

type Members<Member> = {
  readonly present: Set<Member>;
  readonly stopListening: () => void;
};

/**
 * Adds one abort listener per signal, however many members share the signal.
 *
 * Node searches all listeners of a signal whenever one is added or removed, so a
 * listener per member gets slow when thousands share one.
 */
export class SharedSignals<Member> {
  readonly #onAbort: (members: Iterable<Member>, reason: unknown) => void;
  /** Created on first use: many owners never see a signal. */
  #bySignal: Map<AbortSignal, Members<Member>> | undefined;

  /** `onAbort` gets the members that are left, oldest first. It may remove any of them. */
  constructor(onAbort: (members: Iterable<Member>, reason: unknown) => void) {
    this.#onAbort = onAbort;
  }

  /** The signal must not be aborted yet. */
  add(signal: AbortSignal | undefined, member: Member): void {
    if (signal === undefined) return;
    const bySignal = (this.#bySignal ??= new Map());
    let members = bySignal.get(signal);
    if (members === undefined) {
      members = this.#listen(signal);
      bySignal.set(signal, members);
    }
    members.present.add(member);
  }

  remove(signal: AbortSignal | undefined, member: Member): void {
    if (signal === undefined) return;
    const members = this.#bySignal?.get(signal);
    if (members === undefined || !members.present.delete(member)) return;
    if (members.present.size > 0) return;
    this.#bySignal?.delete(signal);
    // An aborted signal is about to call the listener, and then drops it.
    if (!signal.aborted) members.stopListening();
  }

  #listen(signal: AbortSignal): Members<Member> {
    const present = new Set<Member>();
    const onAbort = (): void => {
      if (present.size === 0) return;
      try {
        this.#onAbort(present, signal.reason);
      } finally {
        this.#bySignal?.delete(signal);
      }
    };
    signal.addEventListener("abort", onAbort, { once: true });
    return {
      present,
      stopListening: () => signal.removeEventListener("abort", onAbort),
    };
  }
}

/** Functions to call when their signal aborts, with one listener per signal. */
export type AbortCallbacks = SharedSignals<() => void>;

export const createAbortCallbacks = (): AbortCallbacks =>
  new SharedSignals<() => void>((callbacks) => {
    const effects = new Effects();
    for (const callback of callbacks) effects.push(callback);
    effects.flush();
  });
