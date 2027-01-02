/**
 * Every kind of controller behind one shape, a driver that runs calls to their
 * end, and the invariants that have to hold whatever a user function or a
 * caller does on the way.
 */
import { expect } from "vitest";
import * as limitful from "../../src/index.js";
import { ScriptedScope } from "./scripted-scope.js";
import { type Tracked, track } from "./hardening-faults.js";
import { settle, VirtualClock } from "./virtual-clock.js";

export type Input = Readonly<{ id: number; tenant: "a" | "b" }>;
export const input = (id: number): Input => ({
  id,
  tenant: id % 2 === 0 ? "b" : "a",
});

type Settled = limitful.Result<unknown, Readonly<{ type: string }>>;
export type AnyCall = ((
  input: Input,
  options?: limitful.CallOptions,
) => PromiseLike<Settled>) & {
  map(
    inputs: readonly Input[],
    options?: limitful.MapOptions,
  ): PromiseLike<Settled>[];
};
type AnyTask = (input: Input, context: limitful.TaskContext) => unknown;

export type AnyController = Readonly<{
  wrap(task: AnyTask, options?: object): AnyCall;
  wrapResult(task: AnyTask, options?: object): AnyCall;
  subscribe(listener: (event: AnyEvent) => void): () => void;
  close(options?: limitful.CloseOptions): PromiseLike<Settled>;
  snapshot(): limitful.ControllerSnapshot;
  update?: (next: never) => PromiseLike<Settled>;
  adjustQuota?: (next: never) => PromiseLike<Settled>;
}>;

export type AnyEvent = Readonly<{ type: string; jobId?: string }> &
  Readonly<Record<string, unknown>>;

/** What a case may replace. */
export type Extra = Readonly<{
  options?: Readonly<Record<string, unknown>>;
  groupBy?: (input: Input) => unknown;
  /** Wraps the function that configures a dynamic group. */
  configure?: (
    make: (key: string) => limitful.DynamicGroupConfiguration,
  ) => (key: string) => unknown;
  scope?: (scope: ScriptedScope) => limitful.SynchronizationScope;
}>;

export type Kind = Readonly<{
  name: string;
  /** Most tasks that may run at once, in all and for one tenant. */
  limit: number;
  perTenant: number;
  /** Most starts of one tenant in any second, if starts are limited. */
  perSecond?: number;
  /** One limit for both tenants over time. */
  isGlobalOverTime?: boolean;
  isShared?: boolean;
  hasGroupBy?: boolean;
  create(
    clock: VirtualClock,
    extra: Extra,
    scope: ScriptedScope,
  ): AnyController;
}>;

const QUEUE = { maxQueued: 5 } as const;
const GROUPS = {
  a: { concurrency: 1, ...QUEUE },
  b: { concurrency: 2, ...QUEUE },
} as const;
const WINDOW = { type: "sliding-window" } as const;

const as = (controller: unknown): AnyController => controller as AnyController;

const shared = (
  extra: Extra,
  scope: ScriptedScope,
): limitful.SynchronizationScope => extra.scope?.(scope) ?? scope;

const rate = (isShared: boolean): Kind => ({
  name: isShared ? "shared rate" : "rate",
  limit: 2,
  perTenant: 2,
  isShared,
  create: (clock, extra, scope) =>
    as(
      limitful.createRateController({
        concurrency: 2,
        ...QUEUE,
        clock,
        ...(isShared ? { synchronization: shared(extra, scope) } : {}),
        ...extra.options,
      }),
    ),
});

const throughput = (isShared: boolean): Kind => ({
  name: isShared ? "shared throughput" : "throughput",
  limit: Infinity,
  perTenant: Infinity,
  perSecond: 2,
  isGlobalOverTime: true,
  isShared,
  create: (clock, extra, scope) =>
    as(
      limitful.createThroughputController({
        limit: 2,
        per: limitful.seconds(1),
        strategy: WINDOW,
        ...QUEUE,
        clock,
        ...(isShared ? { synchronization: shared(extra, scope) } : {}),
        ...extra.options,
      }),
    ),
});

const grouped = (isShared: boolean): Kind => ({
  name: isShared ? "shared grouped" : "grouped",
  limit: 2,
  perTenant: 2,
  isShared,
  hasGroupBy: true,
  create: (clock, extra, scope) =>
    as(
      limitful.createGroupedRateController<Input, typeof GROUPS>({
        groups: GROUPS,
        globalConcurrency: 2,
        groupBy: (extra.groupBy ?? (({ tenant }: Input) => tenant)) as never,
        clock,
        ...(isShared ? { synchronization: shared(extra, scope) } : {}),
        ...extra.options,
      }),
    ),
});

const dynamic = (
  name: string,
  isShared: boolean,
  isThroughput: boolean,
): Kind => ({
  name,
  limit: isThroughput ? Infinity : 2,
  perTenant: isThroughput ? Infinity : 1,
  ...(isThroughput ? { perSecond: 1 } : {}),
  isShared,
  hasGroupBy: true,
  create: (clock, extra, scope) => {
    const make = (): limitful.DynamicGroupConfiguration => ({
      ...QUEUE,
      ...(isThroughput
        ? { limit: 1, per: limitful.seconds(1), strategy: WINDOW }
        : { limit: 1 }),
      ...(isShared ? { synchronization: shared(extra, scope) } : {}),
    });
    return as(
      limitful.createDynamicGroupController<Input>({
        groupBy: (extra.groupBy ?? (({ tenant }: Input) => tenant)) as never,
        configureGroup: (extra.configure?.(make) ?? make) as never,
        idleTimeToLive: limitful.milliseconds(400),
        maxActiveGroups: 2,
        ...(isThroughput ? {} : { globalConcurrency: 2 }),
        clock,
        ...extra.options,
      }),
    );
  },
});

export const KINDS: readonly Kind[] = [
  rate(false),
  throughput(false),
  grouped(false),
  dynamic("dynamic rate groups", false, false),
  dynamic("dynamic throughput groups", false, true),
  rate(true),
  throughput(true),
  grouped(true),
  dynamic("dynamic shared groups", true, false),
];

/** Tasks that stay pending until the driver ends them, and what they saw. */
export class Tasks {
  running = 0;
  peak = 0;
  readonly peakOf = new Map<string, number>();
  readonly #runningOf = new Map<string, number>();
  readonly starts: Readonly<{ id: number; tenant: string; at: number }>[] = [];
  #open: (() => void)[] = [];

  constructor(readonly clock: VirtualClock) {}

  readonly run = ({ id, tenant }: Input): Promise<string> => {
    this.starts.push({ id, tenant, at: this.clock.now() });
    this.peak = Math.max(this.peak, ++this.running);
    const running = (this.#runningOf.get(tenant) ?? 0) + 1;
    this.#runningOf.set(tenant, running);
    this.peakOf.set(tenant, Math.max(this.peakOf.get(tenant) ?? 0, running));
    return new Promise<void>((resolve) => this.#open.push(resolve)).then(() => {
      this.running--;
      this.#runningOf.set(tenant, (this.#runningOf.get(tenant) ?? 1) - 1);
      if (id === 5) throw new Error("task failed");
      return `done ${id}`;
    });
  };

  finishAll(): void {
    for (const resolve of this.#open.splice(0)) resolve();
  }
}

/** One controller of a kind, with everything needed to judge it. */
export class Harness {
  readonly clock = new VirtualClock();
  readonly scope = new ScriptedScope(
    limitful.createInMemorySynchronization({ clock: this.clock }).scope("x"),
  );
  readonly tasks = new Tasks(this.clock);
  readonly controller: AnyController;
  /** Events as the first listener saw them, before any other. */
  readonly events: AnyEvent[] = [];
  readonly calls: Tracked<Settled>[] = [];
  /** One signal for some of the calls. */
  readonly signal = new AbortController();
  /**
   * Set where events may name one job as ended twice: a retried call, whose
   * attempts share its id, and a reported fault of selectors in a `map`.
   */
  mayEndTwice = false;

  constructor(
    readonly kind: Kind,
    extra: Extra = {},
  ) {
    this.controller = kind.create(this.clock, extra, this.scope);
    this.controller.subscribe((event) => this.events.push(event));
  }

  call(run: AnyCall, id: number, options?: limitful.CallOptions): void {
    this.calls.push(track(run(input(id), options)));
  }

  /** Eight calls of both tenants, some of which share the signal. */
  submitAll(run: AnyCall): void {
    for (let id = 1; id <= 8; id++) {
      const options =
        id === 3 || id === 4 || id === 7
          ? { signal: this.signal.signal }
          : undefined;
      this.call(run, id, options);
    }
  }

  get isSettled(): boolean {
    return this.calls.every((it) => it.settled > 0);
  }

  /** Ends tasks and moves time until every call has settled, or far too long. */
  async drive(until: () => boolean = () => this.isSettled): Promise<void> {
    for (let turn = 0; turn < 80; turn++) {
      await settle();
      if (until()) return;
      this.tasks.finishAll();
      await this.clock.advance(250);
    }
  }

  /**
   * Checks everything that has to hold once the calls are over: each settled
   * once, no limit was exceeded, the capacity came back, and closing works.
   * `probe` is a call that has to succeed if the controller is still open.
   */
  async verify(probe: AnyCall, note: string): Promise<void> {
    await this.drive();
    this.checkCalls(note);
    this.checkLimits(note);
    await this.drive(() => this.controller.snapshot().inFlight === 0);
    const before = this.controller.snapshot();
    expect(
      [before.inFlight, before.queued, before.waitingForQueue],
      `${note}: something is left behind`,
    ).toEqual([0, 0, 0]);

    if (before.state === "running") {
      // Long enough for every window to have room again.
      await this.clock.advance(20_000);
      // What that causes, such as an eviction, may be what closes it.
      const isOpen = this.controller.snapshot().state === "running";
      for (const id of isOpen ? [102, 103] : []) {
        const after = track(probe(input(id)));
        await this.drive(() => after.settled > 0);
        expect(
          after.value,
          `${note}: capacity did not come back`,
        ).toMatchObject({ ok: true });
      }
    }
    await this.close(note);
  }

  async close(note: string): Promise<void> {
    const closed = track(this.controller.close());
    await this.drive(() => closed.settled > 0);
    expect(closed.settled, `${note}: close() did not resolve`).toBe(1);
    await this.drive(() => this.tasks.running === 0);
    await this.clock.advance(60_000);
    expect(this.controller.snapshot().state, note).toBe("closed");
    expect(this.clock.pendingTimers, `${note}: a timer is left`).toBe(0);
  }

  checkCalls(note: string): void {
    expect(
      this.calls.map((it) => it.settled),
      `${note}: every call settles once`,
    ).toEqual(this.calls.map(() => 1));
    for (const { value, rejection } of this.calls) {
      expect(rejection, `${note}: a call rejected`).toBeUndefined();
      if (value?.ok === false) expect(typeof value.error.type).toBe("string");
    }
    if (this.mayEndTwice) return;
    const ended = this.events
      .filter((it) => /^job-(finished|rejected)$/.test(it.type))
      .map((it) => it.jobId);
    expect(new Set(ended).size, `${note}: a job ended twice`).toBe(
      ended.length,
    );
  }

  checkLimits(note: string): void {
    const { isGlobalOverTime, limit, perSecond, perTenant } = this.kind;
    expect(this.tasks.peak, `${note}: limit exceeded`).toBeLessThanOrEqual(
      limit,
    );
    for (const peak of this.tasks.peakOf.values()) {
      expect(peak, `${note}: limit of a group exceeded`).toBeLessThanOrEqual(
        perTenant,
      );
    }
    if (perSecond === undefined) return;
    for (const { at, tenant } of this.tasks.starts) {
      const inWindow = this.tasks.starts.filter(
        (it) =>
          it.at >= at &&
          it.at < at + 1_000 &&
          (isGlobalOverTime || it.tenant === tenant),
      );
      expect(inWindow.length, `${note}: rate exceeded`).toBeLessThanOrEqual(
        perSecond,
      );
    }
  }
}
