import type { ControllerState } from "../../controller.js";
import type { Duration } from "../../duration.js";
import { libraryError } from "../../errors.js";
import type {
  ProbeClosedError,
  ProbeCurrent,
  ProbeError,
  ProbeEvent,
  ProbeSample,
  ProbeSnapshot,
  ProbeUpdateError,
} from "../../probe.js";
import {
  deferResult,
  fail,
  LimitfulException,
  type LimitfulPromise,
  type LimitfulResult,
  settledResult,
  succeed,
} from "../../result.js";
import { HomeContext } from "../call-context.js";
import { Effects } from "../effects.js";
import { EventHub } from "../event-hub.js";
import { createIdSource } from "../identity.js";
import { runAttempts } from "../retry/engine.js";
import type { AttemptResult, Starter } from "../retry/starter.js";
import { createAbortCallbacks } from "../shared-signals.js";
import type { TimeEntry } from "../time-queue.js";
import type { ProbeConfig, Timing } from "./options.js";
import { type Page, watchPage } from "./page.js";
import type { Member, ProbeSchedule } from "./schedule.js";

type AnyError = ProbeError<object>;
type AnyEvent = ProbeEvent<unknown, object>;
type EventBody<Event = AnyEvent> = Event extends unknown
  ? Omit<Event, "occurredAt">
  : never;

/** One refresh: some attempts to get one value. Everyone who asks for it shares its promise. */
type Round = {
  readonly id: string;
  readonly abort: AbortController;
  readonly promise: LimitfulPromise<unknown, AnyError>;
  readonly settle: (result: LimitfulResult<unknown, AnyError>) => void;
  /** The errors of its failed attempts. */
  readonly errors: object[];
  /** Someone holds the promise. */
  asked: boolean;
  /** Ends its time. Undefined until that runs. */
  timer: TimeEntry | undefined;
  beganAt: number;
  timeout: number;
  /** How long it was in line for a place, before all its attempts together. */
  waited: number;
  timedOut: boolean;
};

const NO_INPUT = Object.freeze({});
const EMPTY = Object.freeze({ type: "empty" as const });

/** The state of one probe. At most one refresh is active and at most one waits behind it. */
export class ProbeCore implements Member {
  readonly #config: ProbeConfig;
  readonly #starter: Starter;
  /** Reads belong to the probe. Whoever asks first does not lend them their context. */
  readonly #home = new HomeContext();
  readonly #schedule: ProbeSchedule;
  readonly #events: EventHub<AnyEvent>;
  readonly #effects = new Effects();
  readonly #aborts = createAbortCallbacks();
  readonly #createId = createIdSource("refresh");
  readonly #page: Page;
  readonly #closed = deferResult<void, never>();
  #timing: Timing;
  #state: ControllerState = "running";

  #history: readonly ProbeSample<unknown>[] = Object.freeze([]);
  /** Wall time of the latest value. */
  #sampledAtWall = 0;
  #current: ProbeCurrent<unknown> = EMPTY;
  #snapshot: ProbeSnapshot<unknown, object> | undefined;
  #lastAttemptAt: number | undefined;
  #lastFailure: ProbeSnapshot<unknown, object>["lastFailure"];
  /** The last reported refresh that only waited for a place. */
  #lastWait: ProbeSnapshot<unknown, object>["lastFailure"];

  #active: Round | undefined;
  #next: Round | undefined;
  /** Set while `#next` is in line for a place among the reads. */
  #giveUpTurn: (() => void) | undefined;
  /** When the probe last got in line. */
  #inLineSince = 0;
  /** The read function is running, also if its refresh has timed out since. */
  #reading = false;
  #onReadEnded: (() => void) | undefined;

  #due: TimeEntry | undefined;
  #stale: TimeEntry | undefined;
  /** A refresh came due in a hidden tab. */
  #heldBack = false;
  #failedRefreshes = 0;
  #restingSince = 0;

  constructor(
    starter: Starter,
    config: ProbeConfig,
    every: unknown,
    schedule: ProbeSchedule,
  ) {
    this.#starter = starter;
    this.#config = config;
    this.#timing = config.timing(every);
    this.#schedule = schedule;
    this.#events = new EventHub(config.onListenerError);
    schedule.join(this);
    this.#page = watchPage(
      () => {
        if (this.#heldBack) this.#request(false);
      },
      () => this.#refreshUnlessHidden(),
    );
    this.#request(false);
  }

  /** The same object as long as nothing in it changes. */
  current(): ProbeCurrent<unknown> {
    const sample = this.#history.at(-1);
    if (sample === undefined) return EMPTY;
    const isFresh = this.#isFresh(sample);
    const last = this.#current;
    if (
      last.type === "empty" ||
      last.generation !== sample.generation ||
      last.isFresh !== isFresh
    ) {
      this.#current = Object.freeze({ type: "value", ...sample, isFresh });
    }
    return this.#current;
  }

  /** The same object as long as nothing in it changes. */
  snapshot(): ProbeSnapshot<unknown, object> {
    const next: ProbeSnapshot<unknown, object> = {
      state: this.#state,
      current: this.current(),
      history: this.#history,
      lastAttemptAt: this.#lastAttemptAt,
      lastFailure: this.#lastFailure,
      isRefreshing: this.#active !== undefined || this.#next !== undefined,
    };
    const last = this.#snapshot;
    const isSame =
      last !== undefined &&
      (Object.keys(next) as (keyof typeof next)[]).every(
        (key) => next[key] === last[key],
      );
    return isSame ? last : (this.#snapshot = Object.freeze(next));
  }

  subscribe(listener: (event: AnyEvent) => void): () => void {
    return this.#events.subscribe(listener);
  }

  refresh(): LimitfulPromise<unknown, AnyError> {
    return this.#state === "running"
      ? this.#request(true).promise
      : this.#refuse();
  }

  update(every: unknown): LimitfulPromise<void, ProbeUpdateError> {
    if (this.#state !== "running") {
      return this.#refuse();
    }
    try {
      this.#timing = this.#config.timing(every);
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      return settledResult(
        fail(libraryError({ type: "invalid-update", reason })),
      );
    }
    if (this.#due !== undefined) this.#rest();
    const sample = this.#history.at(-1);
    // A value that was announced as stale is announced again only if it is fresh now.
    if (
      sample !== undefined &&
      (this.#stale !== undefined || this.#staleAt(sample) > this.#now())
    ) {
      this.#announceStaleness(sample);
    }
    return settledResult(succeed(undefined));
  }

  close(
    mode: "drain" | "cancel-pending",
  ): Promise<LimitfulResult<void, never>> {
    if (this.#state === "running") {
      this.#state = "draining";
      this.#page.stop();
      this.#schedule.timers.remove(this.#due);
      this.#schedule.timers.remove(this.#stale);
      this.#due = this.#stale = undefined;
      // Nobody waits for a refresh that was only due.
      if (this.#next?.asked === false) this.#cancelNext();
    }
    if (mode === "cancel-pending" && this.#state === "draining") {
      this.#state = "cancelling";
      this.#cancelNext();
      if (this.#active !== undefined) {
        this.#active.abort.abort(
          new LimitfulException(cancelled(this.#active.id, "executing")),
        );
      }
    }
    this.#finishClosing();
    this.#effects.flush();
    return this.#closed.promise;
  }

  #refuse(): LimitfulPromise<never, ProbeClosedError> {
    const jobId = this.#createId();
    return settledResult(
      fail(libraryError({ type: "controller-closed", jobId })),
    );
  }

  #now(): number {
    return this.#schedule.clock.now();
  }

  #emit(body: EventBody): void {
    if (!this.#events.active) return;
    const event = { ...body, occurredAt: this.#now() } as AnyEvent;
    this.#effects.push(() => this.#events.emit(event));
  }

  /** Returns the refresh that will start next, and puts it in line. */
  #request(asked: boolean): Round {
    this.#schedule.timers.remove(this.#due);
    this.#due = undefined;
    this.#heldBack = false;
    const round = (this.#next ??= {
      id: this.#createId(),
      abort: new AbortController(),
      ...deferResult<unknown, AnyError>(),
      errors: [],
      asked: false,
      timer: undefined,
      beganAt: 0,
      timeout: 0,
      waited: 0,
      timedOut: false,
    });
    round.asked ||= asked;
    if (this.#active === undefined) this.#lineUp();
    return round;
  }

  #refreshUnlessHidden(): void {
    if (this.#page.hidden()) this.#heldBack = true;
    else this.#request(false);
  }

  /** Starts the time of `#next` and gets it a place, unless that has been done. */
  #lineUp(): void {
    const round = this.#next;
    if (round === undefined || round.timer !== undefined) return;
    round.beganAt = this.#now();
    round.timeout = this.#timing.timeout;
    const endsAt = round.beganAt + round.timeout;
    round.timer = this.#schedule.timers.add(endsAt, () => {
      if (round === this.#next) {
        this.#endWait(round);
        return;
      }
      round.timedOut = true;
      round.abort.abort(new LimitfulException(refreshTimedOut(round)));
    });
    // If the last read ignored its timeout, its end is awaited first.
    if (!this.#reading) this.#getInLine();
  }

  /** Waits for a place for `#next`, behind everyone who waits already. */
  #getInLine(): void {
    if (this.#giveUpTurn !== undefined) return;
    this.#inLineSince = this.#now();
    this.#giveUpTurn = this.#schedule.takeTurn(() => {
      this.#giveUpTurn = undefined;
      const round = this.#next as Round;
      this.#countWait(round);
      void this.#run(round);
    });
  }

  /** Call when a refresh leaves the line. The probe may have been there before it. */
  #countWait(round: Round): void {
    round.waited += this.#now() - Math.max(this.#inLineSince, round.beganAt);
  }

  /** The time of a refresh is over before it could read. */
  #endWait(round: Round): void {
    const isInLine = this.#giveUpTurn !== undefined;
    if (isInLine) this.#countWait(round);
    this.#next = undefined;
    if (lostItsTimeInLine(round)) {
      this.#failWait(round);
    } else {
      this.#failedRefreshes++;
      this.#fail(round, refreshTimedOut(round));
    }
    if (this.#state === "running" && !isInLine) {
      this.#restingSince = this.#now();
      this.#rest();
    } else if (this.#state === "running" && !this.#page.hidden()) {
      // The probe is still due, so the next refresh takes over its turn.
      this.#request(false);
    } else {
      this.#heldBack = this.#state === "running";
      this.#giveUpTurn?.();
      this.#giveUpTurn = undefined;
      this.#finishClosing();
    }
    this.#effects.flush();
  }

  async #run(round: Round): Promise<void> {
    this.#next = undefined;
    this.#active = round;
    const { signal } = round.abort;
    const result = await runAttempts({
      callId: round.id,
      input: NO_INPUT,
      options: { signal },
      policy:
        this.#failedRefreshes === 0
          ? this.#config.policy
          : this.#config.singleAttempt,
      // The first attempt has the place for which the refresh was in line.
      start: (_call, attempt) => this.#attempt(round, attempt === 1),
      aborts: this.#aborts,
      cancelsItself: false,
      sleep: (delay) => this.#sleep(delay, signal),
      onEvent: ({ type, attempt, elapsedMs, error, nextDelay }) => {
        round.errors.push(error);
        this.#emit({
          type,
          refreshId: round.id,
          attempt,
          error,
          elapsedMs,
          nextDelay,
        });
        this.#effects.flush();
      },
    });
    this.#finish(round, result);
  }

  /** Runs the read function once. Resolves when it has ended or its time is over. */
  async #attempt(round: Round, hasTurn: boolean): Promise<AttemptResult> {
    const { clock, timers } = this.#schedule;
    const { signal } = round.abort;
    if (!hasTurn) {
      const gotTurn = await this.#turn(round);
      if (signal.aborted) {
        if (gotTurn) this.#schedule.endTurn();
        // The refresh stopped listening when its signal aborted.
        return fail(cancelled(round.id, "executing"));
      }
    }
    const abort = new AbortController();
    const stop = (): void => abort.abort(signal.reason);
    signal.addEventListener("abort", stop, { once: true });
    const overdue = deferResult<never, object>();
    const { attemptTimeout } = this.#config;
    const timer =
      attemptTimeout === undefined
        ? undefined
        : timers.add(clock.now() + attemptTimeout, () => {
            const error = libraryError({
              type: "timed-out",
              stage: "attempt",
              jobId: round.id,
            });
            overdue.settle(fail(error));
            abort.abort(new LimitfulException(error));
          });
    this.#lastAttemptAt = clock.now();
    this.#reading = true;
    const reading = new Promise<AttemptResult>((resolve) => {
      const call = { id: round.id, signal: abort.signal };
      this.#home.run(() =>
        resolve(
          // Another probe's read may have closed this one in the meantime.
          signal.aborted
            ? fail(cancelled(round.id, "executing"))
            : this.#starter.start(NO_INPUT, call),
        ),
      );
    });
    void reading.then(() => {
      signal.removeEventListener("abort", stop);
      timers.remove(timer);
      this.#reading = false;
      this.#schedule.endTurn();
      this.#onReadEnded?.();
      // The next refresh may have been waiting for a read that ignored its timeout.
      if (this.#active === undefined && this.#next !== undefined) {
        this.#getInLine();
      }
      this.#finishClosing();
      this.#effects.flush();
    });
    return Promise.race([reading, overdue.promise]);
  }

  /**
   * Waits for the last read to end and then for a place, ahead of refreshes that
   * have not begun. False if the refresh was aborted first.
   */
  #turn(round: Round): Promise<boolean> {
    const { signal } = round.abort;
    return new Promise((resolve) => {
      let giveUp: () => void;
      const stop = (): void => {
        giveUp();
        resolve(false);
      };
      const lineUp = (): void => {
        this.#onReadEnded = undefined;
        this.#inLineSince = this.#now();
        const leave = this.#schedule.takeTurn(() => {
          signal.removeEventListener("abort", stop);
          this.#countWait(round);
          resolve(true);
        }, true);
        giveUp = () => {
          leave();
          this.#countWait(round);
        };
      };
      if (this.#reading) {
        this.#onReadEnded = lineUp;
        giveUp = () => {
          this.#onReadEnded = undefined;
        };
      } else {
        lineUp();
      }
      signal.addEventListener("abort", stop, { once: true });
    });
  }

  #sleep(delay: Duration, signal: AbortSignal): Promise<void> {
    const { clock, timers } = this.#schedule;
    return new Promise((resolve) => {
      const end = (): void => {
        timers.remove(due);
        signal.removeEventListener("abort", end);
        resolve();
      };
      const due = timers.add(clock.now() + delay, end);
      if (signal.aborted) end();
      else signal.addEventListener("abort", end, { once: true });
    });
  }

  /** Publishes the result of the active refresh in one step, then tells everyone. */
  #finish(round: Round, result: AttemptResult): void {
    this.#active = undefined;
    this.#schedule.timers.remove(round.timer);
    if (round.abort.signal.aborted && !round.timedOut) {
      round.settle(fail(cancelled(round.id, "executing")));
    } else if (result.ok) {
      this.#publish(result.value);
      round.settle(result);
    } else {
      if (!round.timedOut || !lostItsTimeInLine(round)) this.#failedRefreshes++;
      this.#fail(round, round.timedOut ? refreshTimedOut(round) : result.error);
    }
    this.#restingSince = this.#now();
    if (this.#next !== undefined) this.#lineUp();
    else if (this.#state === "running") this.#rest();
    this.#finishClosing();
    this.#effects.flush();
  }

  #fail(round: Round, error: AnyError): void {
    this.#lastFailure = Object.freeze({ error, failedAt: this.#now() });
    this.#emit({ type: "refresh-failed", refreshId: round.id, error });
    round.settle(fail(error));
  }

  /** Tells the caller, and everyone else at most once per interval. */
  #failWait(round: Round): void {
    const last = this.#lastWait;
    const failedAt = this.#now();
    const error = libraryError({
      type: "timed-out",
      stage: "queue-wait",
      jobId: round.id,
    });
    if (last === undefined || failedAt >= last.failedAt + this.#timing.every) {
      this.#lastWait = Object.freeze({ error, failedAt });
      // An error of the source says more.
      if (this.#lastFailure === undefined || this.#lastFailure === last) {
        this.#lastFailure = this.#lastWait;
      }
      this.#emit({ type: "refresh-failed", refreshId: round.id, error });
    }
    round.settle(fail(error));
  }

  #publish(value: unknown): void {
    const generation = (this.#history.at(-1)?.generation ?? 0) + 1;
    const sample = Object.freeze({ value, sampledAt: this.#now(), generation });
    this.#history = Object.freeze(
      [...this.#history, sample].slice(-this.#config.historyCapacity),
    );
    this.#sampledAtWall = this.#schedule.wallNow();
    this.#failedRefreshes = 0;
    this.#lastFailure = undefined;
    if (this.#state === "running") this.#announceStaleness(sample);
    this.#emit({
      type: generation === 1 ? "initialized" : "updated",
      ...sample,
    });
  }

  /** Schedules the next refresh, counted from the end of the last one. */
  #rest(): void {
    const { timers } = this.#schedule;
    timers.remove(this.#due);
    const pause = this.#timing.pause(this.#failedRefreshes);
    this.#due = timers.add(
      this.#restingSince + pause * (1 + this.#jitter()),
      () => {
        this.#due = undefined;
        this.#refreshUnlessHidden();
      },
    );
  }

  /** A broken random source costs the jitter, not the probe. */
  #jitter(): number {
    try {
      return this.#config.jitter();
    } catch (error) {
      this.#events.report(error);
      return 0;
    }
  }

  #staleAt(sample: ProbeSample<unknown>): number {
    return sample.sampledAt + this.#timing.freshFor;
  }

  #isFresh(sample: ProbeSample<unknown>): boolean {
    const wallAge = this.#schedule.wallNow() - this.#sampledAtWall;
    return (
      this.#now() < this.#staleAt(sample) && wallAge < this.#timing.freshFor
    );
  }

  #announceStaleness(sample: ProbeSample<unknown>): void {
    const { timers } = this.#schedule;
    timers.remove(this.#stale);
    this.#stale = timers.add(this.#staleAt(sample), () => {
      this.#stale = undefined;
      this.#emit({ type: "stale", ...sample });
      this.#effects.flush();
    });
  }

  #cancelNext(): void {
    const round = this.#next;
    if (round === undefined) return;
    this.#schedule.timers.remove(round.timer);
    this.#giveUpTurn?.();
    this.#giveUpTurn = this.#next = undefined;
    round.settle(fail(cancelled(round.id, "queued")));
  }

  #finishClosing(): void {
    if (this.#state === "running" || this.#state === "closed") return;
    if (this.#active !== undefined || this.#next !== undefined) return;
    if (this.#reading) return;
    this.#state = "closed";
    this.#schedule.leave(this);
    this.#emit({ type: "closed" });
    this.#closed.settle(succeed(undefined));
  }
}

const cancelled = (jobId: string, stage: "queued" | "executing") =>
  libraryError({ type: "cancelled", stage, reason: "shutdown", jobId });

/** Time lost in line says nothing about the source, if it was the larger part. */
const lostItsTimeInLine = ({ timeout, waited }: Round): boolean =>
  waited > timeout / 2;

const refreshTimedOut = (round: Round) =>
  libraryError({
    type: "timed-out",
    stage: "refresh",
    jobId: round.id,
    errors: Object.freeze([...round.errors]),
  });
