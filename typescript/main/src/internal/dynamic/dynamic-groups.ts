import type {
  CloseOptions,
  ControllerState,
  JobTotals,
  StartEstimate,
} from "../../controller.js";
import type { Duration } from "../../duration.js";
import type {
  DynamicGroupAdmission,
  DynamicGroupEvent,
  DynamicGroupSnapshot,
  MaxConcurrency,
} from "../../dynamic-group-controller.js";
import { type CloseError, libraryError } from "../../errors.js";
import { deferResult, type LimitfulPromise, succeed } from "../../result.js";
import type { SynchronizationSnapshot } from "../../synchronization/types.js";
import { invalidCallOptions } from "../call-options.js";
import { readCloseMode, waitUnlessAborted } from "../closing.js";
import { Effects } from "../effects.js";
import { EventHub } from "../event-hub.js";
import { createCounter, createId } from "../identity.js";
import type { CallError } from "../job.js";
import type { Owner } from "../options.js";
import { type CallIdentity, type EventBody, Reporter } from "../reporter.js";
import { TimeQueue } from "../time-queue.js";
import type { Destination, Refusal, Route } from "../wrap.js";
import { GlobalLimit } from "./global-limit.js";
import { Group, shareClock } from "./group.js";
import type { GroupPolicy, PolicySource } from "./group-policy.js";
import type { OpenReturns } from "../synchronization/claim-returns.js";
import { combineSynchronization } from "./synchronization-summary.js";

export type DynamicGroupsOptions = Readonly<{
  owner: Owner;
  source: PolicySource;
  idleTimeToLive: Duration;
  maxActiveGroups: number;
  globalConcurrency: number | undefined;
}>;

type CloseMode = "drain" | "cancel-pending";

/** What a caller without types may ask about by leaving out the call. */
const NO_GROUP = {} as DynamicGroupAdmission<string>;

const refuse = (error: CallError): Refusal => ({
  ok: false,
  error: libraryError(error),
});

/**
 * Creates, finds and removes the groups of one controller. Everything about a
 * single call is left to the scheduler of its group.
 */
export class DynamicGroups {
  readonly id = createId("dynamic-group");
  readonly events: EventHub<DynamicGroupEvent>;
  readonly #options: DynamicGroupsOptions;
  readonly #effects = new Effects();
  readonly #reporter: Reporter;
  /** Groups that calls can go to. */
  readonly #active = new Map<string, Group>();
  /** Also the evicted ones that have not closed yet. */
  readonly #open = new Set<Group>();
  readonly #globalLimit: GlobalLimit | undefined;
  /** One entry per active group. Its time may be too early, never too late. */
  readonly #expiries: TimeQueue;
  /** The timers of all groups that use the owner's clock. */
  readonly #timers: TimeQueue;
  /** The same for work that must not keep a process running. */
  readonly #backgroundTimers: TimeQueue;
  /**
   * A group that is evicted stays open until its scope has taken every claim
   * back. Only closing the owner ends that sooner.
   */
  readonly #openReturns: OpenReturns = { count: 0, isPatient: true };
  /** Keys whose group is being configured and built right now. */
  readonly #resolving = new Set<string>();
  readonly #nextGroupNumber = createCounter();
  readonly #announcedWarnings = new Set<string>();
  readonly #closingListeners = new Set<() => void>();
  readonly #closed = deferResult<void, never>();
  #state: ControllerState = "running";
  #rateGroups = 0;
  #rateConcurrency = 0;
  #peak = 0;
  #evicted = 0;
  #refused = 0;
  /** Totals of groups that no longer exist. */
  #pastTotals: JobTotals;

  constructor(options: DynamicGroupsOptions) {
    const { clock, onListenerError } = options.owner;
    this.#options = options;
    this.events = new EventHub(onListenerError);
    this.#reporter = new Reporter(
      this.id,
      () => clock.now(),
      this.events as unknown as EventHub<Readonly<{ type: string }>>,
      this.#effects,
    );
    this.#pastTotals = this.#reporter.totals();
    this.#globalLimit =
      options.globalConcurrency === undefined
        ? undefined
        : new GlobalLimit(options.globalConcurrency);
    this.#expiries = new TimeQueue(clock, () => this.#expiries.runDue(), {
      background: true,
    });
    this.#timers = new TimeQueue(clock, () => this.#timers.runDue());
    this.#backgroundTimers = new TimeQueue(
      clock,
      () => this.#backgroundTimers.runDue(),
      { background: true },
    );
  }

  get accepting(): boolean {
    return this.#state === "running";
  }

  onClosing(listener: () => void): () => void {
    this.#closingListeners.add(listener);
    return () => this.#closingListeners.delete(listener);
  }

  report(call: CallIdentity, error: CallError): void {
    this.#effects.change(() =>
      this.#reporter.finished(call, 0, { ok: false, error }),
    );
  }

  unresolved(jobId: string, cause: unknown): Refusal {
    return refuse({ type: "group-resolution-failed", jobId, cause });
  }

  /** Where calls with this key go. The group is created when one is submitted. */
  route(key: unknown, jobId: string): Route | Refusal {
    if (typeof key !== "string") {
      const cause = new TypeError(
        `groupBy must return a string. Received ${typeof key}.`,
      );
      return this.unresolved(jobId, cause);
    }
    return this.#options.source.has(key)
      ? {
          ok: true,
          group: key,
          open: () => this.#openFor(key, jobId),
          room: () => this.#active.get(key)?.room,
        }
      : refuse({ type: "unmatched-group", jobId, group: key });
  }

  canStartNow(call = NO_GROUP): boolean {
    const group = this.#active.get(call.group);
    const maxCost = group === undefined ? Infinity : group.destination.maxCost;
    if (invalidCallOptions(call, { maxCost }) !== undefined) return false;
    return group === undefined
      ? this.#couldCreate(call.group)
      : group.scheduler.canStartNow(0, call.cost);
  }

  estimateStart(call = NO_GROUP): StartEstimate {
    const group = this.#active.get(call.group);
    if (group === undefined) {
      return { type: this.canStartNow(call) ? "now" : "unknown" };
    }
    return invalidCallOptions(call, group.destination) === undefined
      ? group.scheduler.estimateStart(0, call)
      : { type: "unknown" };
  }

  snapshot(): DynamicGroupSnapshot {
    const { globalConcurrency, maxActiveGroups } = this.#options;
    let inFlight = 0;
    let queued = 0;
    let waitingForQueue = 0;
    let totals = addTotals(this.#pastTotals, this.#reporter.totals());
    let synchronization: SynchronizationSnapshot = { type: "none" };
    for (const { scheduler } of this.#open) {
      const child = scheduler.snapshot();
      inFlight += child.inFlight;
      queued += child.queued;
      waitingForQueue += child.waitingForQueue;
      totals = addTotals(totals, child.totals);
      synchronization = combineSynchronization(
        synchronization,
        child.synchronization,
      );
    }
    const snapshot: DynamicGroupSnapshot = {
      state: this.#state,
      inFlight,
      queued,
      waitingForQueue,
      totals: Object.freeze(totals),
      synchronization,
      activeGroups: this.#active.size,
      maxActiveGroups,
      peakActiveGroups: this.#peak,
      rateGroups: this.#rateGroups,
      throughputGroups: this.#active.size - this.#rateGroups,
      evictedGroups: this.#evicted,
      refusedCalls: this.#refused,
      globalConcurrency,
      maxConcurrency: Object.freeze(this.#maxConcurrency()),
    };
    return Object.freeze(snapshot);
  }

  close(options: CloseOptions = {}): LimitfulPromise<void, CloseError> {
    const mode = readCloseMode(options);
    // A listener that closes again must find the first close complete.
    this.#effects.change(() => {
      if (this.#state === "running") this.#beginClose(mode);
      else if (this.#state === "draining" && mode === "cancel-pending") {
        this.#enter("cancelling");
        this.#closeAll(mode);
      }
    });
    return waitUnlessAborted(this.#closed.promise, options.signal);
  }

  #maxConcurrency(): MaxConcurrency {
    const { globalConcurrency } = this.#options;
    if (globalConcurrency !== undefined) {
      return { type: "global-limit", limit: globalConcurrency };
    }
    return this.#active.size > this.#rateGroups
      ? { type: "unbounded" }
      : { type: "computed", limit: this.#rateConcurrency };
  }

  /** Whether a call for a key without a group would start, as far as is known without creating it. */
  #couldCreate(key: unknown): boolean {
    return (
      this.accepting &&
      typeof key === "string" &&
      this.#options.source.has(key) &&
      (this.#globalLimit?.isOpen ?? true) &&
      this.#makeRoom()
    );
  }

  /** No user code may run between the end of this method and the submission. */
  #openFor(key: string, jobId: string): Destination | Refusal {
    const found = this.#active.get(key);
    if (found !== undefined) {
      found.touch();
      return found.destination;
    }
    if (!this.#makeRoom()) return this.#refuseGroup(key, jobId);
    let group: Group;
    try {
      group = this.#build(key);
    } catch (cause) {
      return this.unresolved(jobId, cause);
    }
    // The resolver, a scope or a listener may have made calls of its own.
    if (!this.accepting || this.#active.has(key)) {
      void group.close("drain");
    } else if (this.#active.size >= this.#options.maxActiveGroups) {
      void group.close("drain");
      return this.#refuseGroup(key, jobId);
    } else {
      this.#add(group);
    }
    // A listener that closed the controller leaves no group behind.
    return (
      this.#active.get(key)?.destination ??
      refuse({ type: "controller-closed", jobId })
    );
  }

  /** Removes groups that are due, if that is needed for a new one. */
  #makeRoom(): boolean {
    const { maxActiveGroups } = this.#options;
    if (this.#active.size >= maxActiveGroups) this.#expiries.runDue();
    return this.#active.size < maxActiveGroups;
  }

  #refuseGroup(group: string, jobId: string): Refusal {
    const { maxActiveGroups } = this.#options;
    this.#refused++;
    this.#announce(() => ({
      type: "group-capacity-reached",
      group,
      jobId,
      maxActiveGroups,
    }));
    return refuse({ type: "group-capacity-reached", jobId, group });
  }

  /** Runs user code: the resolver, the check of a policy, and a scope. */
  #build(key: string): Group {
    if (this.#resolving.has(key)) {
      throw new Error(
        `configureGroup made a call to the group it is configuring, "${key}".`,
      );
    }
    this.#resolving.add(key);
    try {
      const policy = this.#options.source.policyOf(key);
      // Those of a table have been announced. One of each kind is enough for the rest.
      if (this.#options.source.warnings.length === 0) this.#warn(policy);
      const { owner } = this.#options;
      return new Group({
        controllerId: this.id,
        key,
        policy,
        owner,
        clock: shareClock(owner.clock, this.#timers, this.#backgroundTimers),
        events: this.events,
        effects: this.#effects,
        globalLimit: this.#globalLimit,
        claimantId: `${this.id}/${this.#nextGroupNumber()}`,
        openReturns: this.#openReturns,
      });
    } finally {
      this.#resolving.delete(key);
    }
  }

  #warn({ warnings }: GroupPolicy): void {
    for (const warning of warnings) {
      if (this.#announcedWarnings.has(warning.code)) continue;
      this.#announcedWarnings.add(warning.code);
      this.#options.owner.onWarning?.(Object.freeze({ ...warning }));
    }
  }

  #add(group: Group): void {
    this.#active.set(group.key, group);
    this.#open.add(group);
    this.#peak = Math.max(this.#peak, this.#active.size);
    this.#count(group, 1);
    this.#expireLater(group);
    this.#announce(() => ({
      type: "group-created",
      group: group.key,
      policy: group.policy.limit.type,
    }));
  }

  #count({ policy }: Group, change: 1 | -1): void {
    if (policy.limit.type !== "rate") return;
    this.#rateGroups += change;
    this.#rateConcurrency += change * policy.limit.concurrency;
  }

  /**
   * Looks at the group when it could be evicted at the earliest. Calls do not
   * move the entry, so a busy group costs nothing but one look per lifetime.
   */
  #expireLater(group: Group): void {
    const at = group.evictableAt(this.#options.idleTimeToLive);
    this.#expiries.add(at, () => {
      const next = group.evictableAt(this.#options.idleTimeToLive);
      if (next > this.#options.owner.clock.now()) this.#expireLater(group);
      else this.#evict(group);
    });
  }

  #evict(group: Group): void {
    const { idleForMs } = group;
    this.#effects.change(() => {
      this.#removeActive(group);
      this.#evicted++;
      this.#closeGroup(group, "drain");
      this.#announce(() => ({
        type: "group-evicted",
        group: group.key,
        policy: group.policy.limit.type,
        idleForMs,
      }));
    });
  }

  #removeActive(group: Group): void {
    if (this.#active.get(group.key) !== group) return;
    this.#active.delete(group.key);
    this.#count(group, -1);
  }

  #beginClose(mode: CloseMode): void {
    this.#expiries.clear();
    this.#openReturns.isPatient = false;
    this.#enter(mode === "drain" ? "draining" : "cancelling");
    for (const listener of this.#closingListeners) listener();
    this.#closingListeners.clear();
    const { clock, gracefulShutdownPeriod: period } = this.#options.owner;
    if (period !== undefined) {
      this.#timers.add(clock.now() + period, () => {
        if (this.#state !== "draining") return;
        this.#enter("cancelling");
        this.#closeAll("cancel-pending");
      });
    }
    this.#closeAll(mode);
    this.#finishClosing();
  }

  #closeAll(mode: CloseMode): void {
    for (const group of this.#open) this.#closeGroup(group, mode);
  }

  #closeGroup(group: Group, mode: CloseMode): void {
    const closed = group.close(mode);
    if (group.isClosed) this.#forget(group);
    else if (!group.isClosing) {
      group.isClosing = true;
      void closed.then(() => this.#forget(group));
    }
  }

  #forget(group: Group): void {
    if (!this.#open.delete(group)) return;
    this.#removeActive(group);
    const { totals } = group.scheduler.snapshot();
    this.#pastTotals = addTotals(this.#pastTotals, totals);
    this.#finishClosing();
  }

  #finishClosing(): void {
    if (
      (this.#state !== "draining" && this.#state !== "cancelling") ||
      this.#open.size > 0
    ) {
      return;
    }
    this.#timers.clear();
    this.#backgroundTimers.clear();
    this.#enter("closed");
    this.#closed.settle(succeed(undefined));
  }

  #enter(to: ControllerState): void {
    const from = this.#state;
    this.#state = to;
    this.#announce(() => ({ type: "controller-state-changed", from, to }));
  }

  #announce(body: () => EventBody): void {
    this.#effects.change(() => this.#reporter.emit(body));
  }
}

function addTotals(a: JobTotals, b: JobTotals): JobTotals {
  return {
    accepted: a.accepted + b.accepted,
    started: a.started + b.started,
    succeeded: a.succeeded + b.succeeded,
    failed: a.failed + b.failed,
    rejected: a.rejected + b.rejected,
    cancelled: a.cancelled + b.cancelled,
    timedOut: a.timedOut + b.timedOut,
  };
}
