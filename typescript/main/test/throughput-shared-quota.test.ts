import { describe, expect, it } from "vitest";
import {
  createInMemorySynchronization,
  createThroughputController,
  milliseconds,
  type Quota,
  seconds,
} from "../src/index.js";
import { perSecond, setup as setupGroups } from "./support/dynamic-groups.js";
import { VirtualClock } from "./support/virtual-clock.js";

const reset = {
  type: "reset",
  capacity: 100,
  credits: 10,
  every: seconds(1),
} as const satisfies Quota;

function setup(quota: Quota, isShared = true) {
  const clock = new VirtualClock(0);
  const provider = createInMemorySynchronization({ clock });
  const rule = {
    limit: 100,
    per: seconds(1),
    strategy: { type: "sliding-window" },
  } as const;
  const controller = createThroughputController({
    ...rule,
    quota,
    clock,
    ...(isShared ? { synchronization: provider.scope("s") } : {}),
  });
  const run = controller.wrap((_: { n: number }) => {});
  const submit = (cost: number) => {
    const call = { state: "pending", reason: "" };
    void run({ n: cost }, { cost }).then((result) => {
      call.state = result.ok ? "ok" : result.error.type;
      if (!result.ok && result.error.type === "invalid-call-options") {
        call.reason = result.error.reason;
      }
    });
    return call;
  };
  return { clock, controller, rule, submit };
}

describe("a shared reset quota", () => {
  // TC-008: no reset ever gives more than `credits`, and nothing else adds to it
  it("refuses a call that costs more than a reset gives", async () => {
    const { clock, controller, submit } = setup(reset);
    const tooDear = submit(11);
    const whole = submit(10);
    const next = submit(1);
    await clock.advance(milliseconds(5_000));
    expect(tooDear.state).toBe("invalid-call-options");
    expect(tooDear.reason).toMatch(/at once is 10\..*"reset" quota/);
    expect([whole.state, next.state]).toEqual(["ok", "ok"]);
    await controller.close();
    expect(controller.snapshot().state).toBe("closed");
  });

  // TC-008: a quota that nothing could start under is refused anyway
  it("refuses a reset to no credits at all", () => {
    expect(() => setup({ ...reset, credits: 0 })).toThrow(
      "quota.credits must be a whole number of at least 1.",
    );
  });

  // TC-008
  it("refuses an update that a queued call could never start under", async () => {
    const { clock, controller, rule, submit } = setup({
      type: "refill",
      capacity: 100,
      initialCredits: 0,
      credits: 100,
      every: seconds(1),
    });
    const queued = submit(50);
    const refused = await controller.update({ ...rule, quota: reset });
    expect(refused).toMatchObject({
      ok: false,
      error: { type: "queued-cost-too-high", cost: 50, maxCost: 10 },
    });
    await clock.advance(5_000);
    expect(queued.state).toBe("ok");
    await controller.update({ ...rule, quota: reset }).orThrow();
    const later = submit(50);
    await clock.advance(0);
    expect(later.state).toBe("invalid-call-options");
  });

  // TC-008: in this process, adjustQuota() can still add the credits
  it("still accepts such a call without synchronization", async () => {
    const { clock, controller, submit } = setup(reset, false);
    const dear = submit(50);
    await clock.advance(5_000);
    expect(dear.state).toBe("pending");
    await controller.adjustQuota({ type: "add", credits: 90 }).orThrow();
    await clock.advance(0);
    expect(dear.state).toBe("ok");
  });

  // TC-008
  it("refuses such a call in a dynamic group with a scope", async () => {
    const clock = new VirtualClock(0);
    const provider = createInMemorySynchronization({ clock });
    const { run } = setupGroups({
      clock,
      configureGroup: (key) => ({
        ...perSecond(100),
        quota: reset,
        synchronization: provider.scope(key),
      }),
    });
    const refused = await run({ id: 1, tenant: "a" }, { cost: 11 });
    expect(refused).toMatchObject({
      ok: false,
      error: { type: "invalid-call-options" },
    });
    expect(!refused.ok && refused.error).toHaveProperty(
      "reason",
      expect.stringMatching(/"reset" quota/),
    );
  });
});
