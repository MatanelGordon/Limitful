import type { Gate } from "../gate.js";

/**
 * Wraps the gate of a synchronized controller. It limits how many claims of a lane wait for an answer after the scope has denied
 * one. Without it, a lane with many free local slots would ask once for each of
 * them whenever a single shared slot becomes free.
 *
 * After a denial one claim goes ahead, always for the first job in line, so a
 * costly job is not overtaken again and again. Every grant doubles the number.
 */
export function limitClaims(gate: Gate, lanes: number): Gate {
  const unanswered = Array.from({ length: lanes }, () => 0);
  const allowed = Array.from({ length: lanes }, () => Infinity);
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
      answer(lane, (allowed[lane] ?? 0) * 2);
      gate.confirm(lane, cost, reservedAt);
    },
    rollback: (lane, cost, reservedAt) => {
      answer(lane, 1);
      gate.rollback(lane, cost, reservedAt);
    },
    release: (lane, cost) => gate.release(lane, cost),
  };
}
