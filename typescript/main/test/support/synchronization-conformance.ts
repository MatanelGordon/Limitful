import { afterEach, describe, expect, it } from "vitest";
import {
  type ClaimDecision,
  type GrantedClaim,
  minutes,
  type Result,
  seconds,
  type SynchronizationClaim,
  type SynchronizationProvider,
  type SynchronizationScope,
  type ThroughputRule,
} from "../../src/index.js";

export type ConformanceSubject = Readonly<{
  provider: SynchronizationProvider;
  /** Moves the time that the provider and its backend see. */
  advance: (ms: number) => Promise<void>;
  /** Another process with the same backend. Only for accurate providers. */
  peer?: SynchronizationProvider;
}>;

type Body<Claim> = Claim extends unknown ? Omit<Claim, "identity"> : never;

const { signal } = new AbortController();
const PER_MINUTE: ThroughputRule = {
  limit: 2,
  per: minutes(1),
  strategy: { type: "sliding-window" },
};

let lastReservation = 0;

/** A claim with an identity of its own. */
export const claimOf = (
  body: Body<SynchronizationClaim>,
  controllerId = "conformance",
): SynchronizationClaim => ({
  ...body,
  identity: {
    controllerId,
    jobId: "same for all",
    reservation: ++lastReservation,
  },
});

const task = (limit: number) => claimOf({ type: "concurrency", limit });
const grouped = (group: string, limit: number, globalLimit: number) =>
  claimOf({ type: "grouped-concurrency", group, limit, globalLimit });
const credits = (cost: number, rule = PER_MINUTE, epoch = 1) =>
  claimOf({ type: "throughput", cost, rule, epoch });

/** The value of an answer, or an error that shows why there is none. */
export function valueOf<Value>(answer: Result<Value, object>): Value {
  if (answer.ok) return answer.value;
  throw new Error("The operation failed.", { cause: answer.error });
}

const ask = async (
  scope: SynchronizationScope,
  request: SynchronizationClaim,
): Promise<ClaimDecision> => valueOf(await scope.claim(request, { signal }));

/** A controller with one rule, as a scope sees it. */
const ruled =
  (controllerId: string, rule: ThroughputRule, epoch: number) =>
  (cost: number): SynchronizationClaim =>
    claimOf({ type: "throughput", cost, rule, epoch }, controllerId);

const isGranted = async (
  scope: SynchronizationScope,
  request: SynchronizationClaim,
): Promise<boolean> => (await ask(scope, request)).type === "granted";

async function take(
  scope: SynchronizationScope,
  request: SynchronizationClaim,
): Promise<GrantedClaim> {
  const decision = await ask(scope, request);
  if (decision.type !== "granted") throw new Error("The claim was denied.");
  return decision.claim;
}

const giveBack = async (
  scope: SynchronizationScope,
  claim: GrantedClaim,
): Promise<void> => valueOf(await scope.release(claim, { signal }));

const FIVE_PER_TEN_SECONDS = { limit: 5, per: seconds(10) } as const;
/** Every way to allow five credits per ten seconds. */
const FIVE_CREDITS: readonly (readonly [string, ThroughputRule])[] = [
  [
    "fixed window",
    { ...FIVE_PER_TEN_SECONDS, strategy: { type: "fixed-window" } },
  ],
  [
    "sliding window",
    { ...FIVE_PER_TEN_SECONDS, strategy: { type: "sliding-window" } },
  ],
  [
    "token bucket",
    {
      ...FIVE_PER_TEN_SECONDS,
      strategy: { type: "token-bucket", capacity: 5 },
    },
  ],
  ...(["refill", "reset"] as const).map(
    (type) =>
      [
        `${type} quota`,
        {
          limit: 1_000,
          per: seconds(10),
          strategy: { type: "sliding-window" },
          quota: {
            type,
            capacity: 5,
            initialCredits: 5,
            credits: 5,
            every: seconds(10),
          },
        },
      ] as const,
  ),
];

const LOOSE = { ...PER_MINUTE, limit: 9 };
/** Rules that allow one credit per minute where `LOOSE` allows nine. */
const ONE_CREDIT: readonly (readonly [string, ThroughputRule])[] = [
  ["limit", { ...PER_MINUTE, limit: 1 }],
  [
    "quota",
    {
      ...LOOSE,
      quota: { type: "reset", capacity: 1, credits: 1, every: minutes(1) },
    },
  ],
  ["minimum spacing", { ...LOOSE, minimumStartSpacing: minutes(1) }],
];

/**
 * The part of the synchronization contract that every provider has to keep.
 * It needs a healthy backend that no other test uses, and one live process
 * (two with `peer`).
 */
export function describeSynchronizationProvider(
  name: string,
  create: () => ConformanceSubject | Promise<ConformanceSubject>,
): void {
  describe(`${name}: synchronization contract`, () => {
    const open: SynchronizationProvider[] = [];
    const setup = async () => {
      const subject = await create();
      open.push(subject.provider);
      if (subject.peer !== undefined) open.push(subject.peer);
      return { ...subject, scope: subject.provider.scope("orders") };
    };
    afterEach(async () => {
      await Promise.all(open.splice(0).map((provider) => provider.close()));
    });

    // SP-004, SP-010, SP-020
    it("describes itself the same way on the provider and its scopes", async () => {
      const { provider, scope } = await setup();
      expect(scope.name).toBe("orders");
      expect(scope.mode).toBe(provider.mode);
      for (const capability of [
        "membership",
        "health-and-degradation",
      ] as const) {
        expect(provider.capabilities.has(capability)).toBe(true);
        expect(scope.capabilities.has(capability)).toBe(true);
      }
      expect(provider.snapshot()).toMatchObject({
        state: "open",
        mode: provider.mode,
        health: "healthy",
      });
      expect(scope.snapshot()).toMatchObject({
        type: "coordinated",
        mode: provider.mode,
        health: "healthy",
      });
    });

    it("refuses a scope without a name", async () => {
      const { provider } = await setup();
      expect(() => provider.scope("")).toThrow(TypeError);
    });

    // SP-006, SP-008
    it("counts a repeated concurrency claim once", async () => {
      const { scope } = await setup();
      const first = task(2);
      expect(await isGranted(scope, first)).toBe(true);
      expect(await isGranted(scope, first)).toBe(true);
      expect(await isGranted(scope, task(2))).toBe(true);
      expect(await isGranted(scope, task(2))).toBe(false);
    });

    // SP-007
    it("releases exactly the claim it is given, and only once", async () => {
      const { scope } = await setup();
      const held = await take(scope, task(1));
      const stranger = { request: task(1), coordinated: true };
      await giveBack(scope, stranger);
      expect(await isGranted(scope, task(1))).toBe(false);

      await giveBack(scope, held);
      await take(scope, task(1));
      await giveBack(scope, held);
      expect(await isGranted(scope, task(1))).toBe(false);
    });

    // SP-008
    it("repeats a denial, and decides anew for a new reservation", async () => {
      const { scope } = await setup();
      const held = await take(scope, task(1));
      const denied = task(1);
      expect(await isGranted(scope, denied)).toBe(false);
      await giveBack(scope, held);
      expect(await isGranted(scope, denied)).toBe(false);
      expect(await isGranted(scope, task(1))).toBe(true);
    });

    // SP-009
    it("shares a limit by scope name and nothing else", async () => {
      const { provider, scope } = await setup();
      await take(scope, task(1));
      expect(await isGranted(provider.scope("orders"), task(1))).toBe(false);
      expect(await isGranted(provider.scope("refunds"), task(1))).toBe(true);

      await take(scope, credits(2));
      expect(await isGranted(provider.scope("orders"), credits(1))).toBe(false);
      expect(await isGranted(provider.scope("refunds"), credits(1))).toBe(true);
    });

    // SP-014, RDS-026
    it("checks group and global limits together and takes nothing on a denial", async () => {
      const { scope } = await setup();
      const first = await take(scope, grouped("a", 1, 2));
      expect(await isGranted(scope, grouped("a", 1, 2))).toBe(false);
      expect(await isGranted(scope, grouped("b", 2, 2))).toBe(true);
      expect(await isGranted(scope, grouped("b", 2, 2))).toBe(false);
      await giveBack(scope, first);
      expect(await isGranted(scope, grouped("b", 2, 2))).toBe(true);
    });

    it("lets a denied claim succeed after a signal or the delay it named", async () => {
      const { advance, scope } = await setup();
      let signals = 0;
      const unsubscribe = scope.onChange(() => signals++);
      const held = await take(scope, task(1));
      const denial = await ask(scope, task(1));
      if (denial.type !== "denied") throw new Error("Expected a denial.");
      await giveBack(scope, held);
      if (denial.retry.type === "after") await advance(denial.retry.delay);
      else expect(signals).toBeGreaterThan(0);
      expect(await isGranted(scope, task(1))).toBe(true);
      unsubscribe();
      unsubscribe();
    });

    // SP-008
    it("spends the credits of a repeated throughput claim once", async () => {
      const { scope } = await setup();
      const first = credits(1);
      expect(await isGranted(scope, first)).toBe(true);
      expect(await isGranted(scope, first)).toBe(true);
      expect(await isGranted(scope, credits(1))).toBe(true);
      expect(await isGranted(scope, credits(1))).toBe(false);
    });

    it("names the time at which spent credits come back", async () => {
      const { advance, scope } = await setup();
      await take(scope, credits(2));
      const denial = await ask(scope, credits(1));
      if (denial.type !== "denied" || denial.retry.type !== "after") {
        throw new Error("Expected a denial with a delay.");
      }
      expect(denial.retry.delay).toBeGreaterThan(0);
      expect(denial.retry.delay).toBeLessThanOrEqual(60_000);
      await advance(Math.ceil(denial.retry.delay));
      expect(await isGranted(scope, credits(2))).toBe(true);
    });

    it("returns the credits of a job that never started", async () => {
      const { scope } = await setup();
      const claim = await take(scope, credits(2));
      await giveBack(scope, claim);
      await giveBack(scope, claim);
      expect(await isGranted(scope, credits(2))).toBe(true);
      expect(await isGranted(scope, credits(1))).toBe(false);
    });

    // SP-015
    it("never raises the limit for an older epoch", async () => {
      const { advance, scope } = await setup();
      const strict = { ...PER_MINUTE, limit: 1 };
      await take(scope, credits(1, strict, 2));
      const obsolete = { ...PER_MINUTE, limit: 9 };
      expect(await isGranted(scope, credits(1, obsolete, 1))).toBe(false);
      await advance(60_000);
      expect(await isGranted(scope, credits(1, obsolete, 1))).toBe(true);
      expect(await isGranted(scope, credits(1, obsolete, 1))).toBe(false);
    });

    // SP-015
    it.each(ONE_CREDIT)(
      "applies the stricter %s of two controllers, whatever their epochs",
      async (_name, strict) => {
        const { advance, scope } = await setup();
        const first = ruled("strict", strict, 1);
        const second = ruled("loose", LOOSE, 7);
        expect(await isGranted(scope, first(1))).toBe(true);
        expect(await isGranted(scope, second(1))).toBe(false);
        await advance(60_000);
        expect(await isGranted(scope, second(1))).toBe(true);
        expect(await isGranted(scope, second(1))).toBe(false);
      },
    );

    // SP-015
    it("forgets the rule of a controller that closed", async () => {
      const { advance, scope } = await setup();
      const two = { ...PER_MINUTE, limit: 2 };
      await take(scope, ruled("closed", LOOSE, 7)(1));
      scope.forgetRule("closed");
      scope.forgetRule("closed");
      await advance(60_000);
      const next = ruled("next", two, 1);
      expect(await isGranted(scope, next(2))).toBe(true);
      expect(await isGranted(scope, next(1))).toBe(false);

      scope.forgetRule("next");
      await ask(scope, ruled("last", LOOSE, 1)(1));
      await advance(60_000);
      expect(await isGranted(scope, ruled("last", LOOSE, 1)(9))).toBe(true);
    });

    // SP-015
    it("raises a limit once every live controller has it", async () => {
      const { advance, scope } = await setup();
      const one = { ...PER_MINUTE, limit: 1 };
      await take(scope, ruled("a", one, 1)(1));
      expect(await isGranted(scope, ruled("b", one, 1)(1))).toBe(false);
      scope.forgetRule("a");
      await advance(60_000);
      expect(await isGranted(scope, ruled("a", LOOSE, 2)(1))).toBe(true);
      expect(await isGranted(scope, ruled("a", LOOSE, 2)(1))).toBe(false);
      // The other one has not made a claim since its update, and need not.
      scope.forgetRule("b");
      expect(await isGranted(scope, ruled("a", LOOSE, 2)(1))).toBe(false);
      await advance(60_000);
      expect(await isGranted(scope, ruled("a", LOOSE, 2)(9))).toBe(true);
    });

    it.each(FIVE_CREDITS)(
      "adds no credits for a late release (%s)",
      async (_name, rule) => {
        const { advance, scope } = await setup();
        const first = await take(scope, credits(5, rule));
        await advance(10_000);
        const second = await take(scope, credits(4, rule));
        await take(scope, credits(1, rule));
        await giveBack(scope, first);
        expect(await isGranted(scope, credits(1, rule))).toBe(false);
        // A release that is not late still returns its credits.
        await giveBack(scope, second);
        expect(await isGranted(scope, credits(4, rule))).toBe(true);
        expect(await isGranted(scope, credits(1, rule))).toBe(false);
      },
    );

    it("makes no credit available at the moment a rule changes", async () => {
      const { advance, scope } = await setup();
      await take(scope, credits(2));
      const raised = { ...PER_MINUTE, limit: 4 };
      expect(await isGranted(scope, credits(1, raised, 2))).toBe(false);
      await advance(60_000);
      expect(await isGranted(scope, credits(4, raised, 2))).toBe(true);
    });

    it("settles a claim whose signal has aborted", async () => {
      const { scope } = await setup();
      const request = task(1);
      const aborted = { signal: AbortSignal.abort() };
      await scope.claim(request, aborted);
      await scope.release({ request, coordinated: true }, { signal });
      expect(await isGranted(scope, task(1))).toBe(true);
    });

    // LC-007
    it("closes once, and still settles everything afterwards", async () => {
      const { provider, scope } = await setup();
      const claim = await take(scope, task(1));
      let signals = 0;
      scope.onChange(() => signals++);
      await ask(scope, task(1));
      await provider.close().orThrow();
      await provider.close().orThrow();
      expect(provider.snapshot().state).toBe("closed");
      expect(signals).toBeGreaterThan(0);
      expect(await scope.claim(task(1), { signal })).toMatchObject({
        ok: false,
        error: { type: "synchronization-closed" },
      });
      await giveBack(scope, claim);
    });

    // SP-029
    it("keeps a limit exact across processes", async (context) => {
      const { peer, scope } = await setup();
      if (peer === undefined) return context.skip();
      const other = peer.scope("orders");
      const claim = await take(scope, task(2));
      await take(other, task(2));
      expect(await isGranted(scope, task(2))).toBe(false);
      expect(await isGranted(other, task(2))).toBe(false);
      await giveBack(scope, claim);
      expect(await isGranted(other, task(2))).toBe(true);

      await take(scope, credits(1));
      await take(other, credits(1));
      expect(await isGranted(scope, credits(1))).toBe(false);
    });

    // SP-015, SP-029
    it("applies the stricter rule across processes", async (context) => {
      const { advance, peer, scope } = await setup();
      if (peer === undefined) return context.skip();
      const other = peer.scope("orders");
      const one = { ...PER_MINUTE, limit: 1 };
      await take(scope, ruled("strict", one, 1)(1));
      const loose = ruled("loose", LOOSE, 7);
      expect(await isGranted(other, loose(1))).toBe(false);
      await advance(60_000);
      await take(other, loose(1));
      expect(await isGranted(other, loose(1))).toBe(false);
    });
  });
}
