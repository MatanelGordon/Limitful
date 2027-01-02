import type { Clock, ClockTimer } from "../../clock.js";
import type { GrantedClaim } from "../../synchronization/types.js";

/** The pause before a failed release is repeated. It doubles with every failure. */
const FIRST_PAUSE = 100;
const LONGEST_PAUSE = 10_000;
/** So many releases are repeated at a time, so that a recovery does not flood the backend. */
const REPEATED_AT_ONCE = 8;

/** What controllers that belong together know about the claims they still have to give back. */
export type OpenReturns = {
  /** Releases that failed and have not been confirmed since. */
  count: number;
  /** Closing waits until every claim is given back, however long that takes. */
  isPatient: boolean;
};

type Options = Readonly<{
  clock: Clock;
  /** Counts the failed releases of everyone who uses it. */
  tally: OpenReturns;
  /** Gives one claim back. Rejects if the scope did not confirm it. */
  release: (claim: GrantedClaim) => Promise<void>;
  onFailure: (error: unknown) => void;
  /** `openCount` is zero, or no longer zero. */
  onHealth: () => void;
  /** A release has been answered, so a limit may have room again. */
  onAnswer: () => void;
}>;

/**
 * Gives claims back until the scope confirms it. A release that is lost would
 * otherwise take a slot from every process for as long as this one lives.
 */
export class ClaimReturns {
  readonly #options: Options;
  /** Claims whose release failed, the one to try next first. */
  readonly #open = new Set<GrantedClaim>();
  #underWay = 0;
  #isRepeating = false;
  #failures = 0;
  #triedAt = -Infinity;
  #next: Readonly<{ at: number; timer: ClockTimer }> | undefined;
  #hadLastTry = false;
  #isStopped = false;

  constructor(options: Options) {
    this.#options = options;
  }

  /** Releases that failed and have not been confirmed since. */
  get openCount(): number {
    return this.#open.size;
  }

  /** The scope owes an answer to a release, so it may be the cause of what happens now. */
  get isAsking(): boolean {
    return this.#underWay > 0 || this.#isRepeating;
  }

  /** Every claim has been given back. */
  get isSettled(): boolean {
    return !this.isAsking && this.#open.size === 0;
  }

  async giveBack(claim: GrantedClaim): Promise<void> {
    this.#underWay++;
    const isConfirmed = await this.#try(claim);
    this.#underWay--;
    if (!isConfirmed && !this.#isStopped) {
      this.#open.add(claim);
      this.#options.tally.count++;
      if (this.#open.size === 1) this.#options.onHealth();
      this.#schedule();
    }
    this.#options.onAnswer();
  }

  /** The scope has changed, so a failed release may succeed now. */
  hurry(): void {
    this.#failures = 0;
    this.#schedule();
  }

  /**
   * Repeats what has failed one last time. Returns true once that is done and
   * no answer is missing. `onAnswer` tells when to ask again.
   */
  finish(): boolean {
    if (this.isAsking) return false;
    if (this.#open.size === 0 || this.#hadLastTry) return true;
    this.#hadLastTry = true;
    void this.#repeat();
    return false;
  }

  stop(): void {
    this.#isStopped = true;
    this.#options.tally.count -= this.#open.size;
    this.#next?.timer.cancel();
    this.#next = undefined;
  }

  #schedule(): void {
    if (this.#open.size === 0 || this.#isRepeating || this.#isStopped) return;
    const pause = Math.min(FIRST_PAUSE * 2 ** this.#failures, LONGEST_PAUSE);
    const at = this.#triedAt + pause;
    if (this.#next !== undefined && this.#next.at <= at) return;
    this.#next?.timer.cancel();
    const { clock } = this.#options;
    const timer = clock.setTimer(
      () => void this.#repeat(),
      Math.max(0, at - clock.now()),
      { background: true },
    );
    this.#next = { at, timer };
  }

  /** Tries one claim, and the others only if that works or there is no next time. */
  async #repeat(): Promise<void> {
    this.#next?.timer.cancel();
    this.#next = undefined;
    const [first] = this.#open;
    if (first === undefined) return;
    this.#isRepeating = true;
    const before = this.#open.size;
    const works = this.#hadLastTry || (await this.#retry(first));
    if (works) {
      // All workers take their claims from the same iterator.
      const claims = Array.from(this.#open).values();
      const work = async (): Promise<void> => {
        for (const claim of claims) await this.#retry(claim);
      };
      await Promise.all(Array.from({ length: REPEATED_AT_ONCE }, work));
    }
    this.#isRepeating = false;
    this.#failures = works ? 0 : this.#failures + 1;
    if (this.#open.size === 0 && !this.#isStopped) this.#options.onHealth();
    this.#schedule();
    if (this.#open.size < before || this.#hadLastTry) this.#options.onAnswer();
  }

  async #retry(claim: GrantedClaim): Promise<boolean> {
    const isConfirmed = await this.#try(claim);
    this.#open.delete(claim);
    // At the end, so that one claim cannot keep the others from being tried.
    if (!isConfirmed) this.#open.add(claim);
    else if (!this.#isStopped) this.#options.tally.count--;
    return isConfirmed;
  }

  async #try(claim: GrantedClaim): Promise<boolean> {
    try {
      await this.#options.release(claim);
      return true;
    } catch (error) {
      if (!this.#isStopped) this.#options.onFailure(error);
      return false;
    } finally {
      this.#triedAt = this.#options.clock.now();
    }
  }
}
