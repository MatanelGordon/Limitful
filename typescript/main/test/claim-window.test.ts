import { expect, it } from "vitest";
import {
  type ClaimDecision,
  createThroughputController,
  milliseconds,
  minutes,
} from "../src/index.js";
import type { Gate } from "../src/internal/gate.js";
import { limitClaims } from "../src/internal/synchronization/claim-window.js";
import { answerOf, ScriptedScope } from "./support/scripted-scope.js";
import { item, type Item } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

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

it("gets every credit back if a scope denies more claims than that", async () => {
  const clock = new VirtualClock(0);
  const scope = new ScriptedScope();
  const answers: ((answer: unknown) => void)[] = [];
  scope.onClaim = () => new Promise((resolve) => answers.push(resolve));
  const controller = createThroughputController({
    limit: 1,
    per: minutes(60),
    strategy: { type: "token-bucket", capacity: 2_000 },
    maxQueued: 2_000,
    clock,
    synchronization: scope,
  });
  const run = controller.wrap(({ id }: Item) => id);
  // Each claim is made at a time of its own.
  for (let id = 0; id < 1_500; id++) {
    void run(item(id));
    await clock.advance(1);
  }
  expect(answers).toHaveLength(1_024);
  const denied: ClaimDecision = {
    type: "denied",
    retry: { type: "after", delay: milliseconds(1_000) },
  };
  for (const answer of answers.splice(0)) answer(await answerOf(denied));
  await settle();
  expect(controller.snapshot()).toMatchObject({
    queued: 1_500,
    availableCredits: 2_000,
  });
});
