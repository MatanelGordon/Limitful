import process from "node:process";
import {
  createDeferredRetryQueue,
  createInMemorySynchronization,
  createRateController,
  seconds,
} from "limitful";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { Watched } from "../../main/test/support/hardening-leak.js";
import { settle, VirtualClock } from "../../main/test/support/virtual-clock.js";
import {
  type Closable,
  closeOnSignals,
  type CloseOnSignalsResources,
} from "../src/index.js";
import { fakeProcess } from "./support/fake-process.js";

const EVENTS = ["SIGTERM", "SIGINT", "exit", "beforeExit"] as const;
const counts = () => EVENTS.map((event) => process.listenerCount(event));

let host: ReturnType<typeof fakeProcess>;
beforeEach(() => {
  host = fakeProcess();
});
afterEach(() => host.restore());

const install = (resources: CloseOnSignalsResources, clock: VirtualClock) =>
  closeOnSignals(resources, {
    gracePeriod: seconds(10),
    onError: () => {},
    clock,
  });

// LC-012
describe("closeOnSignals", () => {
  it("leaves no listener after many installs that were undone", async () => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const before = counts();
    const live = () => {
      const controller = watched.add(
        "controller",
        createRateController({ concurrency: 1, clock }),
      );
      const remove = watched.add(
        "remove",
        install([controller, watched.add("closable", never())], clock),
      );
      remove();
      remove();
    };
    for (let life = 0; life < 500; life++) live();
    expect(counts()).toEqual(before);
    expect(clock.pendingTimers).toBe(0);
    expect(await watched.survivors()).toEqual({});
  });

  it("is not kept by a refused second call", () => {
    const clock = new VirtualClock();
    const remove = install([], clock);
    const installed = counts();
    for (let call = 0; call < 100; call++) {
      expect(() => install([], clock)).toThrow("already active");
    }
    expect(counts()).toEqual(installed);
    remove();
  });

  const ENDINGS: readonly (readonly [string, () => Closable])[] = [
    ["closes", () => ({ close: () => ok() })],
    ["fails to close", () => ({ close: () => failed() })],
    [
      "throws",
      () => ({
        close: () => {
          throw new Error("close");
        },
      }),
    ],
    ["never closes", never],
  ];

  describe.each(ENDINGS)("when a resource %s", (_, resource) => {
    it.each(["SIGTERM", "SIGINT"] as const)(
      "leaves no timer after %s",
      async (signal) => {
        const clock = new VirtualClock();
        const controller = createRateController({ concurrency: 1, clock });
        const queue = createDeferredRetryQueue(
          async () => {
            throw new Error("no");
          },
          { clock, delay: seconds(3_600) },
        );
        await queue.submit({});
        const provider = createInMemorySynchronization({ clock });
        install([[resource(), queue], controller, provider], clock);
        const during = counts();
        for (let press = 0; press < 20; press++) {
          host.send(signal);
          await clock.advance(1);
        }
        // Repeated signals add nothing.
        expect(counts()[0]).toBe(during[0]);
        expect(counts()[3]).toBeLessThanOrEqual(1);
        if (signal === "SIGINT") {
          await clock.advance(1_000);
          host.send(signal);
        }
        await clock.advance(1_000_000);
        await settle();
        expect(host.exit).toHaveBeenCalled();
        expect(clock.pendingTimers).toBe(0);
      },
    );
  });
});

const ok = () => Promise.resolve({ ok: true as const, value: undefined });
const failed = () =>
  Promise.resolve({ ok: false as const, error: { type: "no" } });
function never(): Closable {
  return { close: () => new Promise(() => undefined) };
}
