import { expect, it } from "vitest";
import type { Gate } from "../src/internal/gate.js";
import { limitClaims } from "../src/internal/synchronization/claim-window.js";

const open: Gate = {
  eligibleAt: () => -Infinity,
  reserve: () => {},
  confirm: () => {},
  rollback: () => {},
  release: () => {},
};

// Older spends can no longer be refunded exactly, so no more may be undecided.
it("lets at most 1,024 claims wait for an answer, also after many grants", () => {
  const gate = limitClaims(open, 1);
  const reserveAll = (): number => {
    let count = 0;
    while (count < 5_000 && gate.eligibleAt(0, 1, 0) <= 0) {
      gate.reserve(0, 1, 0);
      count++;
    }
    return count;
  };
  expect(reserveAll()).toBe(1_024);
  for (let answer = 0; answer < 1_024; answer++) gate.confirm(0, 1, 0);
  expect(reserveAll()).toBe(1_024);
  // After a denial the number starts at one again.
  for (let answer = 0; answer < 1_024; answer++) gate.rollback(0, 1, 0);
  expect(reserveAll()).toBe(1);
  gate.confirm(0, 1, 0);
  expect(reserveAll()).toBe(2);
});
