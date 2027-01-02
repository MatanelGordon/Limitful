import {
  createProbe,
  createProbeScheduler,
  type ProbeContext,
  type ProbeOptions,
  type ProbeSchedulerOptions,
  seconds,
} from "../../src/index.js";
import { recordEvents } from "./tasks.js";
import { settle, VirtualClock } from "./virtual-clock.js";

/** A probe's read function whose every call stays pending until the test ends it. */
export class ManualRead<Value = number> {
  /** The signal of every call, in order. */
  readonly signals: AbortSignal[] = [];
  running = 0;
  peak = 0;
  readonly #calls: {
    resolve: (value: Value) => void;
    reject: (error: unknown) => void;
  }[] = [];

  get calls(): number {
    return this.signals.length;
  }

  readonly run = ({ signal }: ProbeContext): Promise<Value> => {
    this.signals.push(signal);
    this.running++;
    this.peak = Math.max(this.peak, this.running);
    return new Promise<Value>((resolve, reject) => {
      this.#calls.push({ resolve, reject });
    }).finally(() => {
      this.running--;
    });
  };

  /** Ends the oldest call that is still running. */
  succeed(value: Value): void {
    this.#take().resolve(value);
  }

  fail(error: unknown = new Error("down")): void {
    this.#take().reject(error);
  }

  #take() {
    const call = this.#calls.shift();
    if (call === undefined) throw new Error("No read is running.");
    return call;
  }
}

/** A probe that reads every second under a virtual clock that starts at 0. */
export function setupProbe(options: Partial<ProbeOptions> = {}) {
  const clock = new VirtualClock(0);
  const read = new ManualRead();
  const probe = createProbe(read.run, { every: seconds(1), clock, ...options });
  const { events, types } = recordEvents(probe);
  /** Ends the running read and lets the probe react. */
  const succeed = async (value: number): Promise<void> => {
    read.succeed(value);
    await settle();
  };
  const fail = async (error?: unknown): Promise<void> => {
    read.fail(error);
    await settle();
  };
  return { clock, events, fail, probe, read, succeed, types };
}

/** A scheduler under a virtual clock that starts at 0. Its probes read every second. */
export function setupScheduler(options: ProbeSchedulerOptions = {}) {
  const clock = new VirtualClock(0);
  const scheduler = createProbeScheduler({ clock, ...options });
  const add = (probeOptions: Partial<ProbeOptions> = {}) => {
    const read = new ManualRead();
    const probe = createProbe(read.run, {
      every: seconds(1),
      scheduler,
      ...probeOptions,
    });
    return { probe, read };
  };
  return { add, clock, scheduler };
}
