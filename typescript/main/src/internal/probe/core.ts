import type { ControllerState } from "../../controller.js";
import type { Duration } from "../../duration.js";
import { libraryError } from "../../errors.js";
import type {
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
import { Effects } from "../effects.js";
import { EventHub } from "../event-hub.js";
import { createIdSource } from "../identity.js";
import { runAttempts } from "../retry/engine.js";
import type { AttemptResult, Starter } from "../retry/starter.js";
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
  timedOut: boolean;
};

const NO_INPUT = Object.freeze({});
const EMPTY = Object.freeze({ type: "empty" as const });

/** The state of one probe. At most one refresh is active and at most one waits behind it. */
export class ProbeCore implements Member {
  readonly #config: ProbeConfig;
  readonly #starter: Starter;
  readonly #schedule: ProbeSchedule;
  readonly #events: EventHub<AnyEvent>;
  readonly #effects = new Effects();
  readonly #createId = createIdSource("refresh");
  readonly #page: Page;
  readonly #closed = deferResult<void, never>();
  #timing: Timing;
  #state: ControllerState = "running";

  #history: readonly ProbeSample<unknown>[] = Object.freeze([]);
  #lastAttemptAt: number | undefined;
  #lastFailure: ProbeSnapshot<unknown, object>["lastFailure"];

  #active: Round | undefined;
  #next: Round | undefined;
  /** Set while `#next` waits for a place among the reads. */
  #giveUpTurn: (() => void) | undefined;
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

  current(): ProbeCurrent<unknown> {
    const sample = this.#history.at(-1);
    return sample === undefined
      ? EMPTY
      : Object.freeze({
          type: "value",
          ...sample,
          isFresh: this.#now() < this.#staleAt(sample),
        });
  }

  snapshot(): ProbeSnapshot<unknown, object> {
    return Object.freeze({
      state: this.#state,
      current: this.current(),
      history: this.#history,
      lastAttemptAt: this.#lastAttemptAt,
      lastFailure: this.#lastFailure,
      isRefreshing: this.#active !== undefined,
    });
  }

  subscribe(listener: (event: AnyEvent) => void): () => void {
    return this.#events.subscribe(listener);
  }

  refresh(): LimitfulPromise<unknown, AnyError> {
    if (this.#state !== "running") {
      const jobId = this.#createId();
      return settledResult(
        fail(libraryError({ type: "controller-closed", jobId })),
      );
    }
    return this.#request(true).promise;
  }

  update(every: unknown): LimitfulPromise<void, ProbeUpdateError> {
    if (this.#state !== "running") {
      return settledResult(fail(libraryError({ type: "controller-closed" })));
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

  #lineUp(): void {
    if (this.#giveUpTurn !== undefined) return;
    if (this.#reading) {
      // The last read ignored its timeout. Waiting for it is the source's fault,
      // so the time of this refresh runs already.
      void this.#run(false);
      return;
    }
    this.#giveUpTurn = this.#schedule.takeTurn(() => {
      this.#giveUpTurn = undefined;
      void this.#run(true);
    });
  }

  async #run(hasTurn: boolean): Promise<void> {
    const round = this.#next as Round;
    this.#next = undefined;
    this.#active = round;
    const { clock, timers } = this.#schedule;
    const { signal } = round.abort;
    const timer = timers.add(clock.now() + this.#timing.timeout, () => {
      round.timedOut = true;
      round.abort.abort(new LimitfulException(refreshTimedOut(round)));
    });
    const result = await runAttempts({
      callId: round.id,
      input: NO_INPUT,
      options: { signal },
      policy:
        this.#failedRefreshes === 0
          ? this.#config.policy
          : this.#config.singleAttempt,
      start: (_call, attempt) => this.#attempt(round, hasTurn && attempt === 1),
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
    timers.remove(timer);
    this.#finish(round, result);
  }

  /** Runs the read function once. Resolves when it has ended or its time is over. */
  async #attempt(round: Round, hasTurn: boolean): Promise<AttemptResult> {
    const { clock, timers } = this.#schedule;
    const { signal } = round.abort;
    // The refresh no longer listens if its signal aborts, so any result will do.
    if (!hasTurn && !(await this.#turn(signal))) {
      return fail(cancelled(round.id, "executing"));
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
    const reading = this.#starter.start(NO_INPUT, {
      id: round.id,
      signal: abort.signal,
    });
    void reading.then(() => {
      signal.removeEventListener("abort", stop);
      timers.remove(timer);
      this.#reading = false;
      this.#schedule.endTurn();
      this.#onReadEnded?.();
      this.#finishClosing();
      this.#effects.flush();
    });
    return Promise.race([reading, overdue.promise]);
  }

  /** Waits for the last read to end and for a place. False if the signal aborted first. */
  async #turn(signal: AbortSignal): Promise<boolean> {
    const hasTurn = await new Promise<boolean>((resolve) => {
      let giveUp: () => void;
      const stop = (): void => {
        giveUp();
        resolve(false);
      };
      const lineUp = (): void => {
        this.#onReadEnded = undefined;
        giveUp = this.#schedule.takeTurn(() => {
          signal.removeEventListener("abort", stop);
          resolve(true);
        }, true);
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
    if (!hasTurn || !signal.aborted) return hasTurn;
    this.#schedule.endTurn();
    return false;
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
    if (round.abort.signal.aborted && !round.timedOut) {
      round.settle(fail(cancelled(round.id, "executing")));
    } else if (result.ok) {
      this.#publish(result.value);
      round.settle(result);
    } else {
      const error = round.abort.signal.aborted
        ? refreshTimedOut(round)
        : (result.error as AnyError);
      this.#failedRefreshes++;
      this.#lastFailure = Object.freeze({ error, failedAt: this.#now() });
      this.#emit({ type: "refresh-failed", refreshId: round.id, error });
      round.settle(fail(error));
    }
    this.#restingSince = this.#now();
    if (this.#next !== undefined) this.#lineUp();
    else if (this.#state === "running") this.#rest();
    this.#finishClosing();
    this.#effects.flush();
  }

  #publish(value: unknown): void {
    const generation = (this.#history.at(-1)?.generation ?? 0) + 1;
    const sample = Object.freeze({ value, sampledAt: this.#now(), generation });
    this.#history = Object.freeze(
      [...this.#history, sample].slice(-this.#config.historyCapacity),
    );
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

const refreshTimedOut = (round: Round) =>
  libraryError({
    type: "timed-out",
    stage: "refresh",
    jobId: round.id,
    errors: Object.freeze([...round.errors]),
  });
