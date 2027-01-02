type Spend = {
  readonly at: number;
  cost: number;
  /** The part of `cost` that may still be refunded. */
  open: number;
};

/** The most starts that may wait for an answer. Older ones count as confirmed. */
export const MOST_OPEN_SPENDS = 1_024;

/** Absorbs the rounding of fractional costs. */
const ROUNDING = 1e-9;

/**
 * Remembers the spends of an allowance that may still be refunded, and its
 * state before the oldest of them.
 *
 * Adding the credits back is not enough: the allowance may have been full in
 * the meantime, and would then have gained nothing. So the log starts over from
 * that state and repeats every spend but the refunded one.
 */
export class SpendLog<State> {
  readonly #spend: (state: State, cost: number, at: number) => State;
  /** The state before the first spend. Only meaningful if there is one. */
  #before: State | undefined;
  #spends: Spend[] = [];

  constructor(spend: (state: State, cost: number, at: number) => State) {
    this.#spend = spend;
  }

  add(before: State, cost: number, at: number): void {
    const last = this.#spends.at(-1);
    if (last?.at === at) {
      last.cost += cost;
      last.open += cost;
      return;
    }
    if (last === undefined) this.#before = before;
    this.#spends.push({ at, cost, open: cost });
    this.#dropSettled();
  }

  /** Forgets every spend, so that none can be refunded any longer. */
  clear(): void {
    this.#spends = [];
    this.#before = undefined;
  }

  /** The start at `at` happened, so it is never refunded. */
  confirm(cost: number, at: number): void {
    const spend = this.#find(at);
    if (spend === undefined) return;
    spend.open -= cost;
    this.#dropSettled();
  }

  /** The state without a spend, or undefined if refunding it changes nothing. */
  refund(cost: number, at: number): State | undefined {
    const spend = this.#find(at);
    if (spend === undefined) return undefined;
    spend.cost -= cost;
    spend.open -= cost;
    let state = this.#before as State;
    for (const it of this.#spends) {
      if (it.cost > ROUNDING) state = this.#spend(state, it.cost, it.at);
    }
    this.#dropSettled();
    return state;
  }

  /** The newest ones are refunded most often, so the search starts there. */
  #find(at: number): Spend | undefined {
    for (let index = this.#spends.length - 1; index >= 0; index--) {
      const spend = this.#spends[index] as Spend;
      if (spend.at === at) return spend;
      if (spend.at < at) break;
    }
    return undefined;
  }

  #dropSettled(): void {
    for (;;) {
      const first = this.#spends[0];
      if (
        first === undefined ||
        (first.open > ROUNDING && this.#spends.length <= MOST_OPEN_SPENDS)
      ) {
        return;
      }
      if (first.cost > ROUNDING) {
        this.#before = this.#spend(this.#before as State, first.cost, first.at);
      }
      this.#spends.shift();
    }
  }
}
