import type { Clock, ClockTimer } from "../clock.js";

/** Lets other work on the event loop go first, and then calls `onEnd`. */
export class Pause {
  readonly #clock: Clock;
  readonly #onEnd: () => void;
  #timer: ClockTimer | undefined;

  constructor(clock: Clock, onEnd: () => void) {
    this.#clock = clock;
    this.#onEnd = onEnd;
  }

  get isOn(): boolean {
    return this.#timer !== undefined;
  }

  /** False if the clock fails. Going on is then better than never waking up. */
  start(): boolean {
    try {
      // Its own clock timer: a `TimeQueue` entry would be due at the next look.
      this.#timer = this.#clock.setTimer(() => {
        this.#timer = undefined;
        this.#onEnd();
      }, 0);
      return true;
    } catch {
      return false;
    }
  }

  cancel(): void {
    this.#timer?.cancel();
    this.#timer = undefined;
  }
}
