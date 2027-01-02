// INV-12: every function an adaptive capacity policy takes from its
// user, failing in every way or calling back into the library.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  createAdaptivePolicy,
  createDefaultOverclockPolicy,
  milliseconds,
} from "../src/index.js";
import {
  GARBAGE,
  watchProcess,
  throwBare,
} from "./support/hardening-faults.js";
import {
  type AnyCall,
  Harness,
  KINDS,
} from "./support/hardening-controllers.js";
import { settle } from "./support/virtual-clock.js";

let watch: ReturnType<typeof watchProcess>;
beforeEach(() => {
  watch = watchProcess();
});
afterEach(async () => {
  expect((await watch.stop()).map(String), "would crash Node").toEqual([]);
});

const boom = (): never => {
  throw new Error("boom");
};

type World = { harness: Harness; run: AnyCall; isArmed: boolean };

const REENTRIES: Readonly<Record<string, (world: World) => void>> = {
  "closes with drain": ({ harness }) => void harness.controller.close(),
  "closes with cancel-pending": ({ harness }) =>
    void harness.controller.close({ mode: "cancel-pending" }),
  "submits a call": ({ harness, run }) => {
    if (harness.calls.length < 30) {
      harness.call(run, 200 + harness.calls.length);
    }
  },
  "aborts the shared signal": ({ harness }) => harness.signal.abort(),
  "updates the limit": ({ harness }) =>
    void harness.controller.update?.({
      limit: 2,
      per: 1_000,
      strategy: { type: "sliding-window" },
      maxQueued: 5,
    } as never),
  "reads the state": ({ harness }) => void harness.controller.snapshot(),
};

const FAULTS: Readonly<Record<string, () => unknown>> = {
  throws: boom,
  "throws what is no error": throwBare,
  rejects: () => Promise.reject(new Error("rejected")),
  ...Object.fromEntries(
    GARBAGE.map(({ name, value }) => [`returns ${name}`, () => value]),
  ),
  "returns an unknown type": () => ({ type: "nonsense" }),
  "returns a proposal for NaN": () => ({
    state: {},
    proposal: { type: "set", capacity: Number.NaN, reason: "custom" },
  }),
  "returns a proposal for a million": () => ({
    state: {},
    proposal: { type: "set", capacity: 1e6, reason: "custom" },
  }),
  "returns a proposal below nothing": () => ({
    state: {},
    proposal: { type: "set", capacity: -5, reason: "custom" },
  }),
};

const FUNCTIONS = ["decide", "classify", "safety", "check"] as const;

const ADAPTIVE = KINDS.filter((kind) =>
  [
    "rate",
    "throughput",
    "dynamic rate groups",
    "dynamic throughput groups",
  ].includes(kind.name),
);

/** The calls back into the library that this function can really make. */
function reentriesOf(
  kind: (typeof ADAPTIVE)[number],
  name: (typeof FUNCTIONS)[number],
): string[] {
  // A dynamic controller checks the policy again for each group it creates.
  // The others check it before there is a controller to call.
  if (name === "check" && !kind.name.startsWith("dynamic")) return [];
  const canUpdate = new Harness(kind).controller.update !== undefined;
  return Object.keys(REENTRIES).filter(
    (it) => canUpdate || it !== "updates the limit",
  );
}

describe.each(ADAPTIVE)("$name", (kind) => {
  describe.each(FUNCTIONS)("%s", (name) => {
    const faults = [...Object.keys(FAULTS), ...reentriesOf(kind, name)];
    it.each(faults)("that %s", async (fault) => {
      const note = `${kind.name}: ${name} ${fault}`;
      const world = { isArmed: true } as World;
      let isActing = false;
      let called = 0;
      const user =
        <Args extends unknown[]>(
          which: (typeof FUNCTIONS)[number],
          real: (...args: Args) => unknown,
        ): ((...args: Args) => unknown) =>
        (...args) => {
          if (which !== name || !world.isArmed || isActing) {
            return real(...args);
          }
          const reentry = REENTRIES[fault];
          // `check` runs while the controller is being created.
          if (reentry === undefined) {
            called++;
            return FAULTS[fault]?.();
          }
          isActing = true;
          try {
            // Until there is a controller, there is nothing to call back.
            if (world.harness !== undefined) {
              called++;
              reentry(world);
            }
            return real(...args);
          } finally {
            isActing = false;
          }
        };
      let capacity = 1;
      const adaptive = createAdaptivePolicy({
        every: milliseconds(200),
        enterAfter: milliseconds(200),
        initialState: {},
        decide: user("decide", () => ({
          state: {},
          proposal: {
            type: "set",
            capacity: (capacity = capacity === 1 ? 2 : 1),
            reason: "custom",
          },
        })) as never,
        classify: user("classify", () => ({ type: "throttled" })) as never,
        safety: user("safety", () => ({
          type: "value",
          value: 0.1,
          isFresh: true,
        })) as never,
        check: user("check", () => []) as never,
      });
      try {
        world.harness = new Harness(kind, {
          options: { adaptive },
          configure: (make) => (key) => ({ ...make(key), adaptive }),
        });
      } catch (error) {
        // Only the check of a policy runs at creation, and its failure is told.
        expect([name, error !== undefined], note).toEqual(["check", true]);
        expect(called, `${note}: the fault was never called`).toBeGreaterThan(
          0,
        );
        return;
      }
      const { harness } = world;
      world.run = harness.controller.wrap(harness.tasks.run);
      harness.submitAll(world.run);
      for (let turn = 0; turn < 12; turn++) {
        await settle();
        harness.tasks.finishAll();
        await harness.clock.advance(250);
        if (harness.calls.length < 24) {
          harness.call(world.run, 50 + harness.calls.length);
        }
      }
      await harness.drive();
      world.isArmed = false;
      // A policy may have left the capacity low. It never gets above the limit.
      await harness.clock.advance(5_000);
      await harness.verify(world.run, note);
      expect(called, `${note}: the fault was never called`).toBeGreaterThan(0);
    });
  });
});

describe.each(ADAPTIVE)("$name with the overclock policy", (kind) => {
  it.each([...reentriesOf(kind, "safety"), "throws"])(
    "has a safety source that %s",
    async (fault) => {
      const world = { isArmed: true } as World;
      let called = 0;
      const adaptive = createDefaultOverclockPolicy({
        nominal: 1,
        every: milliseconds(200),
        enterAfter: milliseconds(200),
        safety: () => {
          if (world.isArmed && world.harness !== undefined) {
            called++;
            if (fault === "throws") boom();
            REENTRIES[fault]?.(world);
          }
          return { type: "empty" };
        },
      });
      world.harness = new Harness(kind, {
        options: { adaptive },
        configure: (make) => (key) => ({ ...make(key), adaptive }),
      });
      const { harness } = world;
      world.run = harness.controller.wrap(harness.tasks.run);
      for (let id = 1; id <= 6; id++) harness.call(world.run, 20 + id);
      harness.submitAll(world.run);
      await harness.drive();
      world.isArmed = false;
      await harness.verify(world.run, `${kind.name}: overclock, ${fault}`);
      expect(called, `${fault}: the fault was never called`).toBeGreaterThan(0);
    },
  );
});
