import type { Connection } from "./connection.js";
import type { Gate } from "./gate.js";
import type { Limit } from "./limit.js";

/** At most `concurrency` running tasks. */
export function limitConcurrency(
  concurrency: number,
  { policy, scope }: Connection,
): Limit & Readonly<{ gate: ConcurrencyGate }> {
  const gate = new ConcurrencyGate(concurrency);
  return {
    gate,
    claims: scope && {
      scope,
      heldWhileRunning: true,
      describe: (identity) => ({
        type: "concurrency",
        identity,
        limit: concurrency,
      }),
    },
    adaptive: policy && {
      policy,
      setCapacity: (capacity) => {
        gate.limit = capacity;
      },
      measure: () => ({
        used: gate.inFlight,
        isWarmingUp: false,
        holdsBack: () => gate.inFlight >= gate.limit,
      }),
    },
    announces: "slots",
  };
}

/** Counts running tasks. Time never makes a start possible here, only a release does. */
class ConcurrencyGate implements Gate {
  /** May be lowered below the tasks that run already. They keep their slots. */
  limit: number;
  inFlight = 0;

  constructor(limit: number) {
    this.limit = limit;
  }

  eligibleAt(): number {
    return this.inFlight < this.limit ? -Infinity : Infinity;
  }

  reserve(): void {
    this.inFlight++;
  }

  confirm(): void {}

  rollback(): void {
    this.inFlight--;
  }

  release(): void {
    this.inFlight--;
  }
}
