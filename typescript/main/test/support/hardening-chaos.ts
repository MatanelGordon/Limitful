/**
 * Random traffic against one controller, with its own books. Every number it
 * checks comes from what the tasks and events saw, not from the snapshot alone.
 */
import {
  type CallOptions,
  type CloseOptions,
  type ControlledFunction,
  milliseconds,
  startWithin,
  type TaskContext,
  type WrapOptions,
} from "../../src/index.js";
import type { Dice } from "./hardening-random.js";
import type { RateLedger } from "./hardening-ledger.js";
import { listenedSignal } from "./hardening-signal.js";
import { settle, type VirtualClock } from "./virtual-clock.js";

export type Input = Readonly<{ n: number; group: string; share: string }>;

type Error_ = Readonly<{ type: string; stage?: string }>;
type Outcome = Readonly<{ ok: boolean; value?: unknown; error?: Error_ }>;

type Wrapped = ControlledFunction<Input, unknown, Error_ & object>;

/** What the chaos needs of any controller. */
export type Controlled = Readonly<{
  wrap(
    task: (input: Input, context: TaskContext) => unknown,
    options?: WrapOptions<Input>,
  ): Wrapped;
  wrapResult(
    task: (input: Input, context: TaskContext) => never,
    options?: WrapOptions<Input>,
  ): Wrapped;
  canStartNow(call?: object): boolean;
  estimateStart(call?: object): unknown;
  snapshot(): Readonly<{
    state: string;
    inFlight: number;
    queued: number;
    waitingForQueue: number;
    totals: Readonly<Record<string, number>>;
  }>;
  subscribe(listener: (event: never) => void): () => void;
  close(options?: CloseOptions): PromiseLike<Outcome>;
}>;

export type Bounds = Readonly<{
  /** Running tasks. Left out where time limits the group. */
  concurrency?: number;
  maxQueued: number;
  maxWaiting?: number;
  queueWaitTimeout?: number;
  executionTimeout?: number;
}>;

/** What the chaos knows about the controller it drives. */
export type Subject = Readonly<{
  controller: Controlled;
  /** The keys calls go to. One empty key for a controller without groups. */
  groups: readonly string[];
  boundsOf: (group: string) => Bounds;
  globalConcurrency?: number;
  /** The highest `cost` to ask for, or 0 where cost does not apply. */
  maxCost: number;
  /** The books of the time limit of a group, if it has one. */
  ledgerOf?: (group: string) => RateLedger | undefined;
  /** For dynamic groups. */
  maxActiveGroups?: number;
  idleTimeToLive?: number;
  /** Changes the configuration at a random moment. */
  update?: () => void;
  /** Lets work go on that nothing but the caller can free. */
  unblock?: () => void;
  /** Whether queued work may now wait for nothing but the caller. */
  waitsForCaller?: () => boolean;
  /** Called for the events a subject cares about itself. */
  onEvent?: (event: Event) => string | undefined;
}>;

export type Event = Readonly<{
  type: string;
  occurredAt: number;
  jobId?: string;
  group?: string;
  cost?: number;
  idleForMs?: number;
  queueDepth?: number;
  queuedForMs?: number;
  from?: string;
  to?: string;
  balance?: number;
  previousBalance?: number;
  generation?: number;
  reason?: string;
  outcome?: string;
  error?: Error_;
}>;

type Call = {
  readonly input: Input;
  readonly kind: "plain" | "result" | "share" | "unique" | "map";
  /** `close()` had been called before this call was made. */
  readonly afterClose: boolean;
  signal: AbortSignal | undefined;
  result: Outcome | undefined;
  settlements: number;
  invocations: number;
};

type Running = {
  readonly group: string;
  readonly signal: AbortSignal;
  readonly startedAt: number;
  readonly end: () => void;
};

export type Setup = (
  dice: Dice,
  clock: VirtualClock,
  /** Random re-entrant calls, for user functions that the controller calls. */
  reenter: () => void,
) => Subject;

const MOST_CALLS = 260;

const NEVER_RAN = new Set([
  "controller-closed",
  "queue-full",
  "waiting-room-full",
  "deadline-unreachable",
  "already-queued",
  "invalid-call-options",
  "unmatched-group",
  "group-resolution-failed",
  "group-capacity-reached",
]);

const isNeverRan = ({ error }: Outcome): boolean =>
  error !== undefined &&
  (NEVER_RAN.has(error.type) ||
    error.stage === "pre-admission" ||
    error.stage === "queued" ||
    error.stage === "queue-wait");

export type Variant = Readonly<{
  steps?: number;
  /** Closes at a random step. Without it, closes only after the traffic. */
  closes?: "drain" | "cancel-pending";
  /** Lets tasks, listeners and selectors call back, also to close. */
  reenters?: boolean;
  period?: number | undefined;
}>;

export async function chaos(
  dice: Dice,
  clock: VirtualClock,
  setup: Setup,
  variant: Variant,
): Promise<string[]> {
  const { steps = 220, closes, reenters = true, period } = variant;
  const problems: string[] = [];
  const problem = (text: string): void => {
    if (problems.length < 20) problems.push(`at ${clock.now()}: ${text}`);
  };

  const calls: Call[] = [];
  const running = new Set<Running>();
  const signals = Array.from({ length: 6 }, listenedSignal);
  /** From events: the stage of every job that has one, by job id. */
  const jobs = new Map<string, "queued" | "started" | "ended">();
  const queuedIn = new Map<string, string>();
  const queuedAt = new Map<string, number>();
  const liveGroups = new Set<string>();
  const closings: Promise<void>[] = [];
  let pendingCalls = 0;
  let ended = 0;
  let endedBeforeAdmission = 0;
  let startedEvents = 0;
  let depth = 0;
  let quiet = false;
  let closeAsked = false;
  let closeResolved = false;
  let cancelling = false;

  const subject = setup(dice, clock, () => reenter());
  const { controller, groups, boundsOf, globalConcurrency } = subject;

  const runningIn = (group: string): number =>
    [...running].filter((it) => it.group === group).length;
  const queuedCount = (group: string): number =>
    [...queuedIn.values()].filter((it) => it === group).length;

  controller.subscribe((event: Event) => {
    const { type, jobId = "" } = event;
    const group = event.group ?? "";
    const stage = jobs.get(jobId);
    if (type === "job-queued") {
      if (stage !== undefined) problem(`${jobId} queued while ${stage}`);
      jobs.set(jobId, "queued");
      queuedIn.set(jobId, group);
      queuedAt.set(jobId, event.occurredAt);
      const { maxQueued } = boundsOf(group);
      if ((event.queueDepth ?? 0) > maxQueued) {
        problem(`"${group}" queues ${event.queueDepth} of ${maxQueued}`);
      }
    } else if (type === "job-started") {
      if (stage === "started" || stage === "ended") {
        problem(`${jobId} started while ${stage}`);
      }
      if (cancelling) problem(`${jobId} started while cancelling`);
      const { queueWaitTimeout } = boundsOf(group);
      const since = queuedAt.get(jobId);
      if (
        since !== undefined &&
        event.occurredAt - since > (queueWaitTimeout ?? Infinity)
      ) {
        problem(`${jobId} started after ${event.occurredAt - since} ms`);
      }
      jobs.set(jobId, "started");
      queuedIn.delete(jobId);
      startedEvents++;
    } else if (type === "job-finished" || type === "job-rejected") {
      if (stage === "ended") problem(`${jobId} ended twice`);
      jobs.set(jobId, "ended");
      queuedIn.delete(jobId);
      if (type === "job-finished") {
        ended++;
        if (event.error?.stage === "pre-admission") endedBeforeAdmission++;
      }
    } else if (type === "controller-state-changed") {
      if (event.to === "cancelling") cancelling = true;
    } else if (type === "group-created") {
      if (liveGroups.has(group)) problem(`"${group}" created twice`);
      liveGroups.add(group);
      if (liveGroups.size > (subject.maxActiveGroups ?? Infinity)) {
        problem(`${liveGroups.size} groups`);
      }
    } else if (type === "group-evicted") {
      if (!liveGroups.delete(group)) problem(`"${group}" evicted twice`);
      if (runningIn(group) > 0) problem(`"${group}" evicted while running`);
      if (queuedCount(group) > 0) problem(`"${group}" evicted with a queue`);
      if ((event.idleForMs ?? 0) < (subject.idleTimeToLive ?? 0)) {
        problem(`"${group}" evicted after ${event.idleForMs} ms`);
      }
    }
    if (type === "credits-spent") {
      const ledger = subject.ledgerOf?.(group);
      for (const text of ledger?.start(event.occurredAt, event.cost ?? 1) ??
        []) {
        problem(`"${group}" ${text}`);
      }
    }
    const own = subject.onEvent?.(event);
    if (own !== undefined) problem(own);
    if (reenters && dice.oneIn(25)) reenter();
    if (dice.oneIn(200)) throw new Error("listener");
  });

  const ends = (signal: AbortSignal, end: () => void): void => {
    // Some tasks stop when asked, others go on.
    if (dice.oneIn(2)) signal.addEventListener("abort", () => end());
  };

  const task = (input: Input, { signal, jobId }: TaskContext): unknown => {
    const call = calls[input.n];
    if (call === undefined) throw new Error(`There is no call ${input.n}.`);
    const { group } = input;
    call.invocations++;
    if (closeResolved) problem(`${jobId} ran after the close`);
    if (call.result !== undefined && isNeverRan(call.result)) {
      if (call.kind !== "share") problem(`${jobId} ran after its refusal`);
    }
    const value = call.kind === "result" ? { ok: true, value: "v" } : "v";
    const failure = { ok: false, error: { type: "no" } };
    let resolve!: (value: unknown) => void;
    let reject!: (cause: unknown) => void;
    let isDone = false;
    const promise = new Promise((onValue, onError) => {
      resolve = onValue;
      reject = onError;
    });
    // A task that ends before it returns its promise leaves nobody to hear it.
    void promise.catch(() => {});
    const it: Running = {
      group,
      signal,
      startedAt: clock.now(),
      end: () => {
        if (isDone) return;
        isDone = true;
        running.delete(it);
        if (dice.oneIn(6)) reject(new Error("boom"));
        else if (call.kind === "result" && dice.oneIn(5)) resolve(failure);
        else resolve(value);
      },
    };
    running.add(it);
    const { concurrency } = boundsOf(group);
    if (runningIn(group) > (concurrency ?? Infinity)) {
      problem(`"${group}" runs ${runningIn(group)} of ${concurrency}`);
    }
    if (running.size > (globalConcurrency ?? Infinity)) {
      problem(`${running.size} run of ${globalConcurrency} in all`);
    }
    if (reenters && dice.oneIn(12)) reenter();
    const how = dice.below(10);
    if (how === 0) {
      running.delete(it);
      throw new Error("sync");
    }
    if (how === 1) {
      running.delete(it);
      return value;
    }
    ends(signal, it.end);
    return promise;
  };

  const plain = controller.wrap(task);
  const typed = controller.wrapResult(task as (input: Input) => never);
  const select = (input: Input): string => {
    if (reenters && dice.oneIn(40)) reenter();
    return input.share;
  };
  const sharing = controller.wrap(task, { shareJobBy: select });
  const unique = controller.wrap(task, { deduplicateBy: select });

  const newCall = (kind: Call["kind"], group: string): Call => {
    const n = calls.length;
    const call: Call = {
      input: { n, group, share: `s${dice.below(3)}` },
      kind,
      afterClose: closeAsked,
      signal: undefined,
      result: undefined,
      settlements: 0,
      invocations: 0,
    };
    calls.push(call);
    return call;
  };
  const watch = (call: Call, promise: PromiseLike<Outcome>): void => {
    pendingCalls++;
    void promise.then((result) => {
      pendingCalls--;
      call.settlements++;
      call.result = result;
    });
  };
  const signalOf = (): AbortSignal | undefined =>
    dice.oneIn(3) ? dice.pick(signals).signal : undefined;

  const submit = (): void => {
    if (calls.length >= MOST_CALLS || quiet) return;
    const group = dice.pick(groups);
    const kind = dice.pick<Call["kind"]>([
      "plain",
      "plain",
      "result",
      "share",
      "unique",
    ]);
    const call = newCall(kind, group);
    const wrapped =
      kind === "result"
        ? typed
        : kind === "share"
          ? sharing
          : kind === "unique"
            ? unique
            : plain;
    const options: CallOptions = {
      id: `c${call.input.n}`,
      signal: signalOf(),
      priority:
        kind !== "share" && dice.oneIn(3) ? dice.below(13) - 6 : undefined,
      cost:
        kind !== "share" && subject.maxCost > 0 && dice.oneIn(2)
          ? 1 + dice.below(subject.maxCost)
          : undefined,
      startDeadline: dice.oneIn(6)
        ? startWithin(milliseconds(dice.pick([0, 1, 30, 200, 900])))
        : undefined,
    };
    call.signal = options.signal;
    watch(call, wrapped(call.input, options));
  };

  const map = (): void => {
    if (calls.length + 8 >= MOST_CALLS || quiet) return;
    const group = dice.pick(groups);
    const made = Array.from({ length: 1 + dice.below(20) }, () =>
      newCall("map", dice.oneIn(4) ? dice.pick(groups) : group),
    );
    const signal = signalOf();
    for (const call of made) call.signal = signal;
    const promises = plain.map(
      made.map((it) => it.input),
      { signal },
    );
    promises.forEach((promise, i) =>
      watch(made[i] ?? newCall("map", group), promise),
    );
  };

  const close = (mode: CloseOptions["mode"]): void => {
    closeAsked = true;
    const abort = dice.oneIn(4) ? new AbortController() : undefined;
    const closed = controller.close({ mode, signal: abort?.signal });
    closings.push(
      Promise.resolve(closed).then((result) => {
        if (!result.ok) return;
        closeResolved = true;
        if (running.size > 0) problem(`closed while ${running.size} run`);
      }),
    );
    abort?.abort();
  };

  const reenter = (): void => {
    if (depth > 2 || quiet) return;
    depth++;
    const what = dice.below(12);
    if (what < 5) submit();
    else if (what === 5) map();
    else if (what === 6) dice.pick(signals).abort.abort();
    else if (what === 7) subject.update?.();
    else if (what === 8) {
      const group = dice.pick(groups);
      controller.canStartNow(group === "" ? {} : { group });
      controller.estimateStart(group === "" ? {} : { group });
      controller.snapshot();
    } else if (what === 9 && closes !== undefined && dice.oneIn(20)) {
      close(dice.oneIn(2) ? "drain" : "cancel-pending");
    } else if (running.size > 0) dice.pick([...running]).end();
    depth--;
  };

  const check = (): void => {
    const { inFlight, queued, state, waitingForQueue } = controller.snapshot();
    if (inFlight !== running.size) {
      problem(`counts ${inFlight} tasks, ${running.size} run`);
    }
    if (queued !== queuedIn.size) {
      problem(`counts ${queued} queued, ${queuedIn.size} are`);
    }
    const most = groups.reduce(
      (total, group) => total + (boundsOf(group).maxWaiting ?? 0),
      0,
    );
    // Groups that a dynamic controller made again have waiting rooms of their own.
    if (waitingForQueue > most) problem(`${waitingForQueue} wait for room`);
    for (const group of groups) {
      const bounds = boundsOf(group);
      const { concurrency, executionTimeout } = bounds;
      // No stall: a free slot and a queued job must not exist together.
      if (
        concurrency !== undefined &&
        queuedCount(group) > 0 &&
        runningIn(group) < concurrency &&
        running.size < (globalConcurrency ?? Infinity)
      ) {
        problem(
          `"${group}" stalls: ${queuedCount(group)} queued, ${runningIn(group)} of ${concurrency} run`,
        );
      }
      for (const it of running) {
        if (
          it.group === group &&
          executionTimeout !== undefined &&
          clock.now() > it.startedAt + executionTimeout &&
          !it.signal.aborted
        ) {
          problem(`a task of "${group}" outlived its timeout`);
        }
      }
    }
    for (const call of calls) {
      if (call.signal?.aborted && call.result === undefined) {
        problem(`call ${call.input.n} waits although it was aborted`);
      }
    }
    if (
      queued > 0 &&
      running.size === 0 &&
      clock.pendingTimers === 0 &&
      !subject.waitsForCaller?.()
    ) {
      problem(`stalls: ${queued} queued, nothing runs, no timer`);
    }
    if (state === "closed" && (inFlight > 0 || queued > 0)) {
      problem("closed with work");
    }
  };

  const guard = async (act: () => unknown): Promise<void> => {
    try {
      await act();
    } catch (error) {
      problem(`threw ${String(error)}`);
    }
  };

  const closeAt = closes === undefined ? Infinity : dice.below(steps);
  for (let step = 0; step < steps; step++) {
    await guard(async () => {
      if (step === closeAt) close(closes);
      const what = dice.below(100);
      if (what < 40) submit();
      else if (what < 45) map();
      else if (what < 70) {
        if (running.size > 0) dice.pick([...running]).end();
      } else if (what < 76) dice.pick(signals).abort.abort();
      else if (what < 90) {
        await clock.advance(dice.pick([0, 1, 7, 30, 100, 260, 1_100]));
      } else if (what < 94) subject.update?.();
      else if (what < 96 && closeAsked) close("cancel-pending");
      // An aborted signal stays aborted, so new ones take its place.
      else if (what >= 96) signals[dice.below(6)] = listenedSignal();
    });
    if (dice.below(3) > 0) continue;
    await settle();
    await guard(check);
  }

  // From here on, only tasks end and time passes. Everything must finish.
  quiet = true;
  await settle();
  let idle = 0;
  const isBusy = (): boolean => pendingCalls > 0 || running.size > 0;
  while (isBusy()) {
    const before = `${startedEvents}/${pendingCalls}/${running.size}`;
    for (const it of running) it.end();
    subject.unblock?.();
    await clock.advance(5_000);
    check();
    idle =
      `${startedEvents}/${pendingCalls}/${running.size}` === before
        ? idle + 1
        : 0;
    if (idle > 3) {
      problem(`stuck: ${pendingCalls} calls, ${queuedIn.size} queued`);
      return problems;
    }
  }
  if (!closeAsked) close("drain");
  await clock.advance(5_000 + (period ?? 0));
  await Promise.race([Promise.all(closings), settle()]);

  const snapshot = controller.snapshot();
  if (snapshot.state !== "closed") problem(`stays ${snapshot.state}`);
  if (clock.pendingTimers > 0) problem(`${clock.pendingTimers} timers stay`);
  if (snapshot.inFlight + snapshot.queued + snapshot.waitingForQueue > 0) {
    problem(`work stays: ${JSON.stringify(snapshot)}`);
  }
  for (const [jobId, stage] of jobs) {
    if (stage !== "ended") problem(`${jobId} stays ${stage}`);
  }
  const { accepted, succeeded, failed, cancelled, timedOut } = snapshot.totals;
  const outcomes =
    (succeeded ?? 0) + (failed ?? 0) + (cancelled ?? 0) + (timedOut ?? 0);
  if (outcomes !== ended) problem(`${outcomes} outcomes, ${ended} events`);
  if (accepted !== ended - endedBeforeAdmission) {
    problem(`${accepted} accepted, ${ended - endedBeforeAdmission} ended`);
  }

  for (const call of calls) {
    const { invocations, kind, result, settlements } = call;
    const name = `call ${call.input.n} (${kind})`;
    if (settlements !== 1 || result === undefined) {
      problem(`${name} settled ${settlements} times`);
      continue;
    }
    if (invocations > 1) problem(`${name} ran ${invocations} times`);
    if (call.afterClose && result.error?.type !== "controller-closed") {
      problem(`${name}, made after close, got ${result.error?.type ?? "ok"}`);
    }
    // A shared job runs with the input of whoever made it.
    if (kind === "share") continue;
    if (result.ok && invocations !== 1) problem(`${name} succeeded unrun`);
    if (isNeverRan(result) && invocations > 0) {
      problem(`${name} ran and got ${result.error?.type}`);
    }
    const type = result.error?.type;
    if ((type === "task-threw" || type === "task-failed") && !invocations) {
      problem(`${name} failed unrun`);
    }
  }
  for (const it of signals) {
    if (!it.signal.aborted && it.held() !== 0) {
      problem(`a signal keeps ${it.held()} listeners`);
    }
  }
  return problems;
}
