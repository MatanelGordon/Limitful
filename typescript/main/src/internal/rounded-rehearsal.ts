import type { GateTrial } from "./start-order.js";

/** A queued job that starts once the gate lets it, or one that expires first. */
type Step = Readonly<{ cost: number }> | Readonly<{ expiresAt: number }>;

/**
 * Repeats a rehearsal as it really happens: timers fire at whole milliseconds,
 * so a start can be a little later than the gate would allow it.
 *
 * The steps are only played when a job that can expire asks for it.
 */
export class RoundedRehearsal {
  readonly #newTrial: () => GateTrial | undefined;
  readonly #now: number;
  #trial: GateTrial | undefined;
  #at: number;
  #steps: Step[] = [];

  constructor(newTrial: () => GateTrial | undefined, now: number) {
    this.#newTrial = newTrial;
    this.#now = now;
    this.#at = now;
  }

  /** The next job has held up the others until it expired. */
  expire(expiresAt: number): void {
    this.#steps.push({ expiresAt });
  }

  /** The next job starts. Returns whether that still happens before it expires. */
  start(cost: number, expiresAt: number): boolean {
    this.#steps.push({ cost });
    if (expiresAt === Infinity) return true;
    this.#play();
    return this.#at < expiresAt;
  }

  #play(): void {
    this.#trial ??= this.#newTrial();
    for (const step of this.#steps) {
      const at =
        "cost" in step
          ? (this.#trial?.eligibleAt(step.cost, this.#at) ?? this.#at)
          : step.expiresAt;
      this.#at = Math.max(this.#at, this.#now + Math.ceil(at - this.#now));
      if ("cost" in step) this.#trial?.spend(step.cost, this.#at);
    }
    this.#steps = [];
  }
}
