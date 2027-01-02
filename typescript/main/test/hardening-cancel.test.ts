// INV-2, INV-5, INV-7: one signal shared by many calls, aborted at every stage
// of a call, for every kind of controller and every way of submitting. A
// cancelled call settles at once, never starts later, and gives back what it held.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { type CallOptions, milliseconds, withRetry } from "../src/index.js";
import { track, watchProcess } from "./support/hardening-faults.js";
import {
  type AnyCall,
  Harness,
  input,
  type Input,
  type Kind,
  KINDS,
} from "./support/hardening-controllers.js";
import { countedSignal } from "./support/counted-signal.js";
import { settle } from "./support/virtual-clock.js";

let watch: ReturnType<typeof watchProcess>;
beforeEach(() => {
  watch = watchProcess();
});
afterEach(async () => {
  expect((await watch.stop()).map(String), "would crash Node").toEqual([]);
});

const CALLS = 12;
const isVictim = (id: number): boolean => id % 3 !== 0;

const VARIANTS = [
  "plain",
  "shared job",
  "shared job of victims and others",
  "deduplicated",
  "map",
  "retried",
  "retried map",
] as const;
type Variant = (typeof VARIANTS)[number];

const STAGES = [
  "before submission",
  "as soon as submitted",
  "while queued, waiting and running",
  "from a job-queued listener",
  "from a job-started listener",
  "from a job-finished listener",
  "from inside a task",
  "while a scope decides",
  "during a drain",
  "during a cancellation",
  "during a retry wait",
] as const;
type Stage = (typeof STAGES)[number];

type Setup = Readonly<{
  harness: Harness;
  run: AnyCall;
  /** Submits all calls, the victims with the signal that gets aborted. */
  submit: () => void;
  /** Ids of the calls that have their outcome, in the order of `harness.calls`. */
  ids: number[];
  victims: ReturnType<typeof countedSignal>;
  others: ReturnType<typeof countedSignal>;
}>;

function setup(
  kind: Kind,
  variant: Variant,
  inTask: (victims: AbortController) => void,
): Setup {
  const overflow = { type: "wait", maxWaiting: 30 } as const;
  // A short queue with callers waiting for a place, whatever the kind.
  const queue = { maxQueued: 2, overflow } as const;
  const harness = new Harness(kind, {
    options: kind.name.endsWith("grouped")
      ? {
          groups: {
            a: { concurrency: 1, ...queue },
            b: { concurrency: 2, ...queue },
          },
        }
      : kind.name.startsWith("dynamic")
        ? {}
        : queue,
    configure: (make) => (key) => ({ ...make(key), ...queue }),
  });
  harness.mayEndTwice = variant.startsWith("retried");
  const victims = countedSignal();
  const others = countedSignal();
  const attempts = new Map<number, number>();
  const task = async (value: Input): Promise<string> => {
    const attempt = (attempts.get(value.id) ?? 0) + 1;
    attempts.set(value.id, attempt);
    const running = harness.tasks.run(value);
    inTask(victims.abort);
    const done = await running;
    if (variant.startsWith("retried") && attempt === 1) {
      throw new Error("first attempt");
    }
    return done;
  };
  const key =
    variant === "shared job"
      ? ({ id }: Input) => `${isVictim(id) ? "v" : "o"}${id % 4}`
      : ({ id }: Input) => `k${id % 4}`;
  const wrapped = harness.controller.wrap(
    task,
    variant.startsWith("shared job")
      ? { shareJobBy: key }
      : variant === "deduplicated"
        ? { deduplicateBy: ({ id }: Input) => `d${id}` }
        : {},
  );
  const run = variant.startsWith("retried")
    ? ((withRetry as (...args: unknown[]) => unknown)(wrapped, {
        attempts: 2,
        delay: milliseconds(100),
        clock: harness.clock,
      }) as AnyCall)
    : wrapped;
  const ids: number[] = [];
  const options = (id: number): CallOptions => ({
    signal: isVictim(id) ? victims.signal : others.signal,
  });
  const submit = (): void => {
    const all = Array.from({ length: CALLS }, (_, at) => at + 1);
    if (variant.endsWith("map")) {
      for (const signal of [victims.signal, others.signal]) {
        const mine = all.filter(
          (id) => isVictim(id) === (signal === victims.signal),
        );
        ids.push(...mine);
        harness.calls.push(...run.map(mine.map(input), { signal }).map(track));
      }
      return;
    }
    for (const id of all) {
      ids.push(id);
      harness.call(run, id, options(id));
    }
  };
  return { harness, run, submit, ids, victims, others };
}

/** Checks the moment of the abort, and everything once it is all over. */
async function judge(
  { harness, run, ids, others }: Setup,
  startedBefore: number,
  note: string,
  isMixed: boolean,
): Promise<void> {
  await settle();
  // No task has to end for a cancelled caller to hear about it.
  const unheard = ids.filter(
    (id, at) => isVictim(id) && harness.calls[at]?.settled !== 1,
  );
  expect(unheard, `${note}: cancelled callers still wait`).toEqual([]);

  await harness.drive();
  if (!isMixed) {
    const later = harness.tasks.starts
      .slice(startedBefore)
      .filter(({ id }) => isVictim(id));
    expect(later, `${note}: a cancelled call ran later`).toEqual([]);
  }
  await harness.verify(run, note);
  expect(
    others.added() - others.removed(),
    `${note}: a listener stays on a signal nobody aborted`,
  ).toBe(0);
}

async function abortAt(
  kind: Kind,
  variant: Variant,
  stage: Stage,
): Promise<void> {
  const note = `${kind.name}, ${variant}, ${stage}`;
  const isMixed = variant === "shared job of victims and others";
  let startedBefore: number | undefined;
  let isArmed = false;
  let harness: Harness | undefined;
  const abort = (victims: AbortController): void => {
    if (!isArmed || victims.signal.aborted) return;
    startedBefore = harness?.tasks.starts.length;
    victims.abort();
  };
  const world = setup(kind, variant, (victims) => {
    if (stage === "from inside a task") abort(victims);
  });
  harness = world.harness;
  const { victims, submit } = world;
  harness.controller.subscribe((event) => {
    if (stage === `from a ${event.type} listener`) abort(victims.abort);
  });

  switch (stage) {
    case "before submission":
      isArmed = true;
      abort(victims.abort);
      submit();
      break;
    case "as soon as submitted":
      submit();
      isArmed = true;
      abort(victims.abort);
      break;
    case "while queued, waiting and running":
      submit();
      await settle();
      isArmed = true;
      abort(victims.abort);
      break;
    case "from a job-queued listener":
    case "from a job-started listener":
    case "from a job-finished listener":
    case "from inside a task":
      // Armed late, so that the abort comes while the queue is moving.
      isArmed = stage === "from a job-queued listener";
      submit();
      await settle();
      isArmed = true;
      for (let turn = 0; turn < 20 && !victims.signal.aborted; turn++) {
        harness.tasks.finishAll();
        await harness.clock.advance(1_000);
      }
      abort(victims.abort);
      break;
    case "while a scope decides":
      harness.scope.isPaused = true;
      submit();
      await settle();
      isArmed = true;
      abort(victims.abort);
      await settle();
      harness.scope.isPaused = false;
      harness.scope.answer();
      break;
    case "during a drain":
    case "during a cancellation": {
      submit();
      await settle();
      void harness.controller.close({
        mode: stage === "during a drain" ? "drain" : "cancel-pending",
      });
      await settle();
      isArmed = true;
      abort(victims.abort);
      break;
    }
    case "during a retry wait":
      submit();
      await settle();
      harness.tasks.finishAll();
      await settle();
      isArmed = true;
      abort(victims.abort);
      break;
  }
  expect(victims.signal.aborted, `${note}: never aborted`).toBe(true);
  await judge(world, startedBefore ?? 0, note, isMixed);
}

describe.each(KINDS)("$name", (kind) => {
  const stages = STAGES.filter(
    (stage) => kind.isShared || stage !== "while a scope decides",
  );
  describe.each(VARIANTS)("%s calls", (variant) => {
    it.each(
      stages.filter(
        (stage) =>
          variant.startsWith("retried") || stage !== "during a retry wait",
      ),
    )("aborted %s", async (stage) => {
      await abortAt(kind, variant, stage);
    });

    // Between a slot coming free and the next task there are a few microtasks.
    it("aborted at every microtask after a slot comes free", async () => {
      for (let turns = 0; turns <= 12; turns++) {
        const world = setup(kind, variant, () => {});
        const { harness, victims, submit } = world;
        submit();
        await settle();
        harness.tasks.finishAll();
        for (let turn = 0; turn < turns; turn++) await Promise.resolve();
        const started = harness.tasks.starts.length;
        victims.abort.abort();
        await judge(
          world,
          started,
          `${kind.name}, ${variant}, after ${turns} microtasks`,
          variant === "shared job of victims and others",
        );
      }
    });
  });
});
