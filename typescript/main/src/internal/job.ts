import type { Awaitable, StartDeadline, TaskContext } from "../controller.js";
import type {
  GroupCapacityError,
  GroupRoutingError,
  LimitfulError,
  TaskFailed,
} from "../errors.js";
import type { JobList } from "./job-list.js";
import type { Grant } from "./synchronization/claim-desk.js";
import type { TimeEntry } from "./time-queue.js";

/** Errors of every kind of controller. Each controller's type names the ones it can report. */
export type CallError = LimitfulError | GroupRoutingError | GroupCapacityError;

/** What a job's caller learns. `value` and domain errors stay untyped inside the scheduler. */
export type JobOutcome =
  | Readonly<{ ok: true; value: unknown }>
  | Readonly<{ ok: false; error: CallError | TaskFailed<object> }>;

/** Everything the scheduler needs to know about a submitted call. */
export type JobRequest = Readonly<{
  id: string;
  lane: number;
  name?: string | undefined;
  priority?: number | undefined;
  cost?: number | undefined;
  startDeadline?: StartDeadline | undefined;
  signal?: AbortSignal | undefined;
  /** True once nobody waits for this job, even if no abort listener has run yet. */
  isAborted?: (() => boolean) | undefined;
  /** When nobody will wait for this job any longer, if that is known. */
  expiresAt?: (() => number) | undefined;
  /** Rejects this job while another queued job has the same key. */
  key?: Readonly<{ unique: string; display: string }> | undefined;
  run: (context: TaskContext) => Awaitable<unknown>;
  /** Runs the start of the task in the async context of its caller, now or in a microtask. */
  enter: (start: () => void) => void;
  /** Turns the fulfilled value of `run` into an outcome. */
  interpret: (value: unknown) => JobOutcome;
  onStart?: (() => void) | undefined;
  onSettle: (outcome: JobOutcome) => void;
}>;

export type JobStage =
  | "submitted"
  | "waiting"
  | "queued"
  /** Still queued, while a synchronization scope decides. */
  | "claiming"
  | "executing";

const NEUTRAL_BAND = 5;
export const BANDS = 11;

/** Priorities from -5 to 5 map to bands 0 to 10. */
export const bandOf = (priority: number | undefined): number =>
  Math.min(5, Math.max(-5, priority ?? 0)) + NEUTRAL_BAND;

let lastSequence = 0;

/** A place in line. All schedulers share the numbers, so that age can be compared between them. */
export const nextSequence = (): number => ++lastSequence;

/** A submitted call. Only the scheduler changes it. */
export class Job {
  readonly request: JobRequest;
  readonly sequence: number;
  readonly submittedAt: number;
  readonly band: number;
  readonly cost: number;
  stage: JobStage = "submitted";
  /** The caller has its outcome. */
  settled = false;
  /** How its start changed the counts of its lane and of all lanes. */
  turn: Readonly<{ inLane: number; inAll: number }> = { inLane: 0, inAll: 0 };
  startedAt: number | undefined;
  timer: TimeEntry | undefined;
  /** Its time to start was over when it was queued, so its first claim decides. */
  isLastChance = false;
  reservedAt = 0;
  /** What a synchronization scope granted, until it is given back. */
  grant: Grant | undefined;
  previous: Job | undefined;
  next: Job | undefined;
  list: JobList | undefined;
  #controller: AbortController | undefined;

  constructor(request: JobRequest, sequence: number, submittedAt: number) {
    this.request = request;
    this.sequence = sequence;
    this.submittedAt = submittedAt;
    this.band = bandOf(request.priority);
    this.cost = request.cost ?? 1;
  }

  get id(): string {
    return this.request.id;
  }

  get isAborted(): boolean {
    const { isAborted, signal } = this.request;
    return isAborted?.() ?? signal?.aborted ?? false;
  }

  /** When this job leaves the queue if it has not started, or Infinity. */
  get expiresAt(): number {
    return Math.min(
      this.timer?.at ?? Infinity,
      this.request.expiresAt?.() ?? Infinity,
    );
  }

  /** When the caller's start deadline passes, or Infinity. */
  get deadlineAt(): number {
    const deadline = this.request.startDeadline;
    return deadline === undefined
      ? Infinity
      : this.submittedAt + deadline.duration;
  }

  /** Created on first use: most tasks never look at it. */
  get signal(): AbortSignal {
    return this.#abortController().signal;
  }

  /** The signal, if the task or an abort has asked for it. */
  get usedSignal(): AbortSignal | undefined {
    return this.#controller?.signal;
  }

  abort(reason: unknown): void {
    this.#abortController().abort(reason);
  }

  #abortController(): AbortController {
    return (this.#controller ??= new AbortController());
  }
}
