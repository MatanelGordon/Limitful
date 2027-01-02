import type { Gate } from "../gate.js";
import { MOST_OPEN_SPENDS } from "../throughput/spend-log.js";

/**
 * Wraps the gate of a synchronized controller. It limits how many claims of a
 * lane wait for an answer, because only so many can be refunded exactly.
 *
 * The limit is lower after the scope has denied a claim. Otherwise a lane with
 * many free local slots would ask once for each of them whenever a single
 * shared slot becomes free. After a denial one claim goes ahead, always for the
 * first job in line, so a costly job is not overtaken again and again. Every
 * grant doubles the number.
 */
export function limitClaims(gate: Gate, lanes: number): Gate {
  const unanswered = Array.from({ length: lanes }, () => 0);
  const allowed = Array.from({ length: lanes }, () => MOST_OPEN_SPENDS);
  const answer = (lane: number, nextAllowed: number): void => {
    unanswered[lane] = (unanswered[lane] ?? 0) - 1;
    allowed[lane] = nextAllowed;
  };
  return {
    eligibleAt: (lane, cost, now) =>
      (unanswered[lane] ?? 0) >= (allowed[lane] ?? 0)
        ? Infinity
        : gate.eligibleAt(lane, cost, now),
    reserve: (lane, cost, now) => {
      unanswered[lane] = (unanswered[lane] ?? 0) + 1;
      gate.reserve(lane, cost, now);
    },
    confirm: (lane, cost, reservedAt) => {
      answer(lane, Math.min((allowed[lane] ?? 0) * 2, MOST_OPEN_SPENDS));
      gate.confirm(lane, cost, reservedAt);
    },
    rollback: (lane, cost, reservedAt) => {
      answer(lane, 1);
      gate.rollback(lane, cost, reservedAt);
    },
    release: (lane, cost) => gate.release(lane, cost),
  };
}
