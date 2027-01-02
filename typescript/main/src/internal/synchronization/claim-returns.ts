import type { Clock, ClockTimer } from "../../clock.js";
import type {
  GrantedClaim,
  SynchronizationScope,
} from "../../synchronization/types.js";

/** The pause before a failed release is repeated. It doubles with every failure. */
const FIRST_PAUSE = 100;
const LONGEST_PAUSE = 10_000;
/** So many releases are repeated at a time, so that a recovery does not flood the backend. */
const REPEATED_AT_ONCE = 8;

/**
 * With this many failed releases of its own, a scope is not asked any more,
 * because every claim that fails may add another one. What other scopes have
 * open never counts here: a scope that is not asked can exceed its limit.
 */
const MOST_OF_ONE_SCOPE = 1_024;
/**
 * The most that the groups of a dynamic group controller keep together, so that
 * memory stays bounded when groups come and go. One more gives up the oldest,
 * if possible one of a claim the backend never confirmed. Its slot may then
 * stay taken.
 */
const MOST_OF_ALL_SCOPES = 4_096;

/** Releases that failed and have not been confirmed since. */
type Tally = { count: number };

/** What controllers that belong together know about the claims they still have to give back. */
export type OpenReturns = {
  /** Closing waits until every claim is given back, however long that takes. */
  isPatient: boolean;
  readonly mostKept: number;
  readonly scopes: WeakMap<SynchronizationScope, Tally>;
  /**
   * One entry for each open release, the oldest first. Each gives its release
   * up. Apart are those whose claim the backend surely holds.
   */
  readonly held: Set<() => void>;
  readonly maybeHeld: Set<() => void>;
};

/** `isShared` is true for the groups of a dynamic group controller. */
export const createOpenReturns = (isShared: boolean): OpenReturns => ({
  isPatient: isShared,
  // A controller of its own is bounded by not asking its scope any more.
  mostKept: isShared ? MOST_OF_ALL_SCOPES : Infinity,
  scopes: new WeakMap(),
  held: new Set(),
  maybeHeld: new Set(),
});

export function returnsOf(
  all: OpenReturns,
  scope: SynchronizationScope,
): Tally {
  let returns = all.scopes.get(scope);
  if (returns === undefined) {
    returns = { count: 0 };
    all.scopes.set(scope, returns);
  }
  return returns;
}

/** Whether a claim may go to the scope, although its release may fail too. */
export const mayAsk = (scope: Tally): boolean =>
  scope.count < MOST_OF_ONE_SCOPE;

type Options = Readonly<{
  clock: Clock;
  all: OpenReturns;
  /** Counts the failed releases of everyone who uses the same scope. */
  scope: Tally;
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
  /**
   * Claims whose release failed, the one to try next first. Each comes with its
   * entry in `all`.
   */
  readonly #open = new Map<GrantedClaim, () => void>();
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
      const isFirst = this.#open.size === 0;
      this.#keep(claim);
      if (isFirst) this.#options.onHealth();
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
    for (const giveUp of this.#open.values()) this.#uncount(giveUp);
    this.#cancelNext();
  }

  #cancelNext(): void {
    this.#next?.timer.cancel();
    this.#next = undefined;
  }

  #keep(claim: GrantedClaim): void {
    if (this.#open.has(claim)) return;
    const giveUp = (): void => this.#giveUp(claim, giveUp);
    this.#open.set(claim, giveUp);
    const { all, scope } = this.#options;
    scope.count++;
    (claim.coordinated ? all.held : all.maybeHeld).add(giveUp);
    if (all.held.size + all.maybeHeld.size > all.mostKept) {
      const [oldest] = all.maybeHeld.size > 0 ? all.maybeHeld : all.held;
      oldest?.();
    }
  }

  #uncount(giveUp: () => void): void {
    const { all, scope } = this.#options;
    if (all.held.delete(giveUp) || all.maybeHeld.delete(giveUp)) scope.count--;
  }

  /** Forgets a release that has not worked, to make room for a newer one. */
  #giveUp(claim: GrantedClaim, entry: () => void): void {
    this.#open.delete(claim);
    this.#uncount(entry);
    if (this.#open.size === 0) this.#cancelNext();
    this.#options.onFailure(
      new Error(
        "Gave up a release because too many are open. " +
          "Its slot may stay taken until the provider closes.",
      ),
    );
    this.#options.onAnswer();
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
    this.#cancelNext();
    const [first] = this.#open.keys();
    if (first === undefined) return;
    this.#isRepeating = true;
    const before = this.#open.size;
    const works = this.#hadLastTry || (await this.#retry(first));
    if (works) {
      // All workers take their claims from the same iterator.
      const claims = Array.from(this.#open.keys()).values();
      const work = async (): Promise<void> => {
        for (const claim of claims) await this.#retry(claim);
      };
      await Promise.all(Array.from({ length: REPEATED_AT_ONCE }, work));
    }
    this.#isRepeating = false;
    this.#failures = works ? 0 : this.#failures + 1;
    // Empty without success means given up, which is no recovery.
    if (works && this.#open.size === 0 && !this.#isStopped) {
      this.#options.onHealth();
    }
    this.#schedule();
    if (this.#open.size < before || this.#hadLastTry) this.#options.onAnswer();
  }

  async #retry(claim: GrantedClaim): Promise<boolean> {
    // It may have been given up while others were tried.
    if (!this.#open.has(claim)) return false;
    const isConfirmed = await this.#try(claim);
    const entry = this.#open.get(claim);
    if (entry === undefined) return isConfirmed;
    this.#open.delete(claim);
    // At the end, so that one claim cannot keep the others from being tried.
    if (!isConfirmed) this.#open.set(claim, entry);
    else this.#uncount(entry);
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
