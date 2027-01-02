// INV-12: every method of a custom synchronization scope, and the share
// of the in-memory one, throwing, rejecting, answering nonsense or calling back.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  type Clock,
  createInMemorySynchronization,
  createRateController,
  type SynchronizationScope,
} from "../src/index.js";
import {
  GARBAGE,
  watchProcess,
  throwBare,
  brokenThenable,
} from "./support/hardening-faults.js";
import {
  type AnyCall,
  Harness,
  KINDS,
} from "./support/hardening-controllers.js";
import { ScriptedScope } from "./support/scripted-scope.js";
import { settle } from "./support/virtual-clock.js";

let watch: ReturnType<typeof watchProcess>;
beforeEach(() => {
  watch = watchProcess();
});
afterEach(async () => {
  expect((await watch.stop()).map(String), "would crash Node").toEqual([]);
});

const SHARED = KINDS.filter((kind) => kind.isShared);

type Method = "claim" | "release" | "forgetRule" | "snapshot" | "onChange";

type Room = {
  called: number;
  isArmed: boolean;
  harness: Harness | undefined;
  run: AnyCall | undefined;
};

const boom = (): never => {
  throw new Error("boom");
};

const resolved = (value: unknown) => () => Promise.resolve(value);
const value = (decision: unknown) => resolved({ ok: true, value: decision });

/** What a method may do instead of its work. */
const ANSWERS: Readonly<Record<string, () => unknown>> = {
  throws: boom,
  "throws what is no error": throwBare,
  rejects: () => Promise.reject(new Error("rejected")),
  "returns a thenable that throws": brokenThenable,
  ...Object.fromEntries(
    GARBAGE.flatMap(({ name, value: garbage }) => [
      [`returns ${name}`, () => garbage],
      [`resolves ${name}`, resolved(garbage)],
    ]),
  ),
  "resolves ok without a value": resolved({ ok: true }),
  "resolves a failure without an error": resolved({ ok: false }),
  "resolves synchronization-closed": resolved({
    ok: false,
    error: { type: "synchronization-closed" },
  }),
  "grants without a claim": value({ type: "granted" }),
  "grants an empty claim": value({ type: "granted", claim: {} }),
  "denies without a retry": value({ type: "denied" }),
  "denies for NaN": value({
    type: "denied",
    retry: { type: "after", delay: Number.NaN },
  }),
  "denies for a negative time": value({
    type: "denied",
    retry: { type: "after", delay: -5 },
  }),
  "denies until signalled": value({
    type: "denied",
    retry: { type: "when-signalled" },
  }),
};

/** What a method may do before its work. */
const REENTRIES: Readonly<
  Record<string, (room: Room, scope: ScriptedScope) => void>
> = {
  "closes with drain": ({ harness }) => void harness?.controller.close(),
  "closes with cancel-pending": ({ harness }) =>
    void harness?.controller.close({ mode: "cancel-pending" }),
  "submits a call": ({ harness, run }) => {
    if (harness && run && harness.calls.length < 16) {
      harness.call(run, 200 + harness.calls.length);
    }
  },
  "aborts the shared signal": ({ harness }) => harness?.signal.abort(),
  "tells that something changed": (_, scope) => scope.signal(),
};

/** A scope with one method that misbehaves while `room` is armed. */
function faulty(
  scope: ScriptedScope,
  method: Method,
  fault: string,
  room: Room,
  isLost: boolean,
): SynchronizationScope {
  let isActing = false;
  const through = <Args extends unknown[], Returned>(
    name: Method,
    real: (...args: Args) => Returned,
  ) =>
    ((...args: Args): Returned => {
      if (name !== method || !room.isArmed || isActing) return real(...args);
      isActing = true;
      try {
        const reentry = REENTRIES[fault];
        // Until there is a controller, a re-entry has nothing to call.
        if (room.harness !== undefined || reentry === undefined) room.called++;
        if (reentry !== undefined) {
          // A scope may signal as soon as it is listened to, before it has
          // said how to stop listening.
          if (name === "onChange" && fault === "tells that something changed") {
            const stop = real(...args);
            room.called++;
            reentry(room, scope);
            return stop;
          }
          reentry(room, scope);
          return real(...args);
        }
        // A lost answer: the backend did the work, and the caller hears nonsense.
        // An answer to a claim that decides is all there is: had the backend
        // granted too, nobody could ever give that grant back.
        const decides = name === "claim" && /^(grants|denies)/.test(fault);
        if (!isLost && !decides) {
          void Promise.resolve(real(...args)).catch(() => {});
        }
        return ANSWERS[fault]?.() as Returned;
      } finally {
        isActing = false;
      }
    }) as (...args: Args) => Returned;
  return {
    name: scope.name,
    mode: scope.mode,
    capabilities: scope.capabilities,
    claim: through("claim", scope.claim),
    // A scope that grants an empty claim takes it back as well.
    release: through("release", (claim, options) =>
      "request" in claim
        ? scope.release(claim, options)
        : Promise.resolve({ ok: true, value: undefined } as never),
    ),
    forgetRule: through("forgetRule", scope.forgetRule),
    snapshot: through("snapshot", scope.snapshot),
    onChange: through("onChange", scope.onChange),
  };
}

const FAULTS = [...Object.keys(ANSWERS), ...Object.keys(REENTRIES)];
/** A release that says it worked, or that there is nothing to give back. */
const SAYS_RELEASED = /^(grants|denies|resolves (ok|synchronization-closed))/;

async function check(
  kind: (typeof SHARED)[number],
  method: Method,
  fault: string,
  isLost: boolean,
): Promise<void> {
  const room: Room = {
    called: 0,
    isArmed: true,
    harness: undefined,
    run: undefined,
  };
  const note = `${kind.name}: ${method} ${fault}${isLost ? ", lost" : ""}`;
  let harness: Harness;
  try {
    harness = new Harness(kind, {
      scope: (scope) => faulty(scope, method, fault, room, isLost),
    });
  } catch (error) {
    // Creating a controller may fail if its scope does. Nothing runs then.
    expect(error, note).toBeDefined();
    expect(method, note).toBe("onChange");
    expect(room.called, `${note}: never called`).toBeGreaterThan(0);
    return;
  }
  room.harness = harness;
  const run = harness.controller.wrap(harness.tasks.run);
  room.run = run;
  if (method === "release") {
    // A claim whose caller gives up before the answer is given back unused.
    // A throughput limit releases nothing else.
    const abort = new AbortController();
    harness.scope.isPaused = true;
    harness.call(run, 90, { signal: abort.signal });
    await settle();
    abort.abort();
    harness.scope.isPaused = false;
    harness.scope.answer();
  }
  harness.submitAll(run);
  await harness.drive();
  // A rule is forgotten at close, so that fault stays armed until the end.
  room.isArmed = method === "forgetRule";
  harness.scope.signal();
  // A release that was really lost is repeated after a pause of up to 10 s.
  await harness.clock.advance(11_000);
  await harness.verify(run, note);
  // Closing may have made the fault submit one more call.
  await settle();
  harness.checkCalls(note);
  expect(room.called, `${note}: never called`).toBeGreaterThan(0);
  // An `onChange` that gave no way to stop listening has left a listener that
  // nobody can remove.
  if (method !== "onChange" || fault in REENTRIES) {
    expect(harness.scope.listeners, `${note}: still listening`).toBe(0);
  }
}

describe.each(SHARED)("$name", (kind) => {
  describe.each(["claim", "release", "snapshot"] as const)("%s", (method) => {
    it.each(FAULTS)("that %s", async (fault) => {
      await check(kind, method, fault, false);
    });
  });

  it.each(FAULTS.filter((it) => !SAYS_RELEASED.test(it)))(
    "a release that %s and did nothing",
    async (fault) => {
      await check(kind, "release", fault, true);
    },
  );

  describe.each(["forgetRule", "onChange"] as const)("%s", (method) => {
    // Only a dynamic controller listens to a scope after it has been created.
    const faults = FAULTS.filter(
      (it) =>
        method !== "onChange" ||
        kind.name.startsWith("dynamic") ||
        !(it in REENTRIES) ||
        it === "tells that something changed",
    );
    it.each(faults)("that %s", async (fault) => {
      await check(kind, method, fault, false);
    });
  });

  it.each(Object.keys(ANSWERS))(
    "an unsubscribe function that %s",
    async (fault) => {
      let isWrapped = false;
      let called = 0;
      const harness = new Harness(kind, {
        scope: (scope) => {
          // Every group of a dynamic controller asks for its scope again.
          if (isWrapped) return scope;
          isWrapped = true;
          const real = scope.onChange;
          scope.onChange = (listener) => {
            const stop = real(listener);
            return () => {
              stop();
              called++;
              return ANSWERS[fault]?.() as undefined;
            };
          };
          return scope;
        },
      });
      const run = harness.controller.wrap(harness.tasks.run);
      harness.submitAll(run);
      await harness.verify(run, `${kind.name}: unsubscribe ${fault}`);
      expect(called, `${fault}: never called`).toBeGreaterThan(0);
    },
  );

  it.each([0, -1, Number.NaN, 1e9, "2", undefined, Infinity])(
    "a snapshot that counts %s instances, while claims fail",
    async (instances) => {
      const harness = new Harness(kind);
      harness.scope.instances = instances as number;
      harness.scope.health = "nonsense" as "healthy";
      harness.scope.onClaim = () => Promise.reject(new Error("down"));
      const run = harness.controller.wrap(harness.tasks.run);
      harness.submitAll(run);
      await harness.drive();
      harness.scope.onClaim = undefined;
      harness.scope.instances = 1;
      harness.scope.health = "healthy";
      harness.scope.signal();
      await harness.verify(run, `${kind.name}: ${String(instances)} instances`);
    },
  );
});

describe("a `has` of the capabilities of a scope that does not say true", () => {
  it.each([
    ["rejects", () => Promise.reject(new Error("has"))],
    ["resolves false", () => Promise.resolve(false)],
    ["resolves true", () => Promise.resolve(true)],
    ["returns a string", () => "yes"],
  ])("fails configuration when it %s", (_, has) => {
    const scope = new ScriptedScope();
    scope.capabilities = { has } as unknown as ScriptedScope["capabilities"];
    expect(() =>
      createRateController({ concurrency: 1, synchronization: scope }),
    ).toThrow(/does not declare/);
  });
});

// A type check lets an async function pass for a `void` one.
describe("an async method where a void one is expected", () => {
  it("has its rejection announced, for forgetRule and unsubscribe", async () => {
    const scope = new ScriptedScope();
    scope.forgetRule = async () => {
      throw new Error("forget");
    };
    const subscribe = scope.onChange;
    scope.onChange = (listener) => {
      const stop = subscribe(listener);
      return async () => {
        stop();
        throw new Error("unsubscribe");
      };
    };
    const controller = createRateController({
      concurrency: 1,
      synchronization: scope,
    });
    const failed: string[] = [];
    controller.subscribe((event) => {
      if (event.type === "synchronization-failed") failed.push(event.operation);
    });
    await controller.wrap(() => 1)({});
    await controller.close().orThrow();
    await settle();
    expect(failed).toEqual(["forget-rule", "disconnect"]);
  });
});

describe("a share function of the in-memory provider", () => {
  const faults: Readonly<Record<string, (room: Room) => unknown>> = {
    throws: boom,
    "throws what is no error": throwBare,
    rejects: () => Promise.reject(new Error("rejected")),
    ...Object.fromEntries(
      GARBAGE.map(({ name, value: garbage }) => [
        `returns ${name}`,
        () => garbage,
      ]),
    ),
    "closes with drain": ({ harness }) => {
      void harness?.controller.close();
      return 2;
    },
    "closes with cancel-pending": ({ harness }) => {
      void harness?.controller.close({ mode: "cancel-pending" });
      return 2;
    },
    "submits a call": (room) => {
      const { harness, run } = room;
      if (harness && run && harness.calls.length < 16) {
        harness.call(run, 200 + harness.calls.length);
      }
      return 2;
    },
    "aborts the shared signal": ({ harness }) => {
      harness?.signal.abort();
      return 2;
    },
  };

  describe.each(SHARED)("$name", (kind) => {
    it.each(Object.keys(faults))("that %s", async (fault) => {
      const room: Room = {
        called: 0,
        isArmed: true,
        harness: undefined,
        run: undefined,
      };
      let isActing = false;
      const provider = createInMemorySynchronization({
        clock: { now: () => room.harness?.clock.now() ?? 0 } as Clock,
        share: (limit) => {
          if (!room.isArmed || isActing) return limit;
          isActing = true;
          room.called++;
          try {
            return faults[fault]?.(room) as number;
          } finally {
            isActing = false;
          }
        },
      });
      const harness = new Harness(kind, {
        scope: () => new ScriptedScope(provider.scope("x")),
      });
      room.harness = harness;
      const run = harness.controller.wrap(harness.tasks.run);
      room.run = run;
      harness.submitAll(run);
      await harness.drive();
      room.isArmed = false;
      provider.shareChanged();
      await harness.verify(run, `${kind.name}: share ${fault}`);
      await provider.close().orThrow();
      expect(room.called, `${fault}: never called`).toBeGreaterThan(0);
    });
  });
});
