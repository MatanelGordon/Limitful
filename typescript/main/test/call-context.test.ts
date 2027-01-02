import { expect, it } from "vitest";
import { CallContext, HomeContext } from "../src/internal/call-context.js";
import { collectUncaught } from "./support/uncaught.js";
import { settle } from "./support/virtual-clock.js";

const boom = (): void => {
  throw new Error("boom");
};

// JO-039
it("throws what a task that waited threw as an uncaught exception", async () => {
  const uncaught = collectUncaught();
  try {
    const context = new CallContext();
    context.leave();
    context.enter(boom);
    await settle();
  } finally {
    uncaught.stop();
  }
  expect(uncaught.errors).toEqual([new Error("boom")]);
});

it("does the rest of the work at home after some of it threw", async () => {
  const uncaught = collectUncaught();
  const done: string[] = [];
  try {
    const home = new HomeContext();
    home.run(() => done.push("first"));
    home.run(boom);
    home.run(() => done.push("third"));
    await settle();
    home.run(() => done.push("later"));
    await settle();
  } finally {
    uncaught.stop();
  }
  expect(done).toEqual(["first", "third", "later"]);
  expect(uncaught.errors).toEqual([new Error("boom")]);
});
