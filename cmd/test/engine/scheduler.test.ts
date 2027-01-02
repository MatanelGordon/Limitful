import { afterEach, describe, expect, it } from 'vitest';
import {
  createAccumulator,
  createScheduler,
  EngineError,
  type Accumulator,
  type Action,
  type BatchAction,
  type Scheduler,
  type SchedulerConfig,
} from '../../src/engine/scheduler.js';

const disposables: { free(): void }[] = [];
afterEach(() => {
  for (const d of disposables.splice(0)) d.free();
});

async function scheduler(config: SchedulerConfig): Promise<Scheduler> {
  const s = await createScheduler(config);
  disposables.push(s);
  return s;
}

async function accumulator(config: Parameters<typeof createAccumulator>[0]): Promise<Accumulator> {
  const a = await createAccumulator(config);
  disposables.push(a);
  return a;
}

const kinds = (actions: { kind: string }[]): string[] => actions.map((a) => a.kind);
const startedJobs = (actions: Action[]): number[] =>
  actions.flatMap((a) => (a.kind === 'start' ? [a.job] : []));
const exit = (code: number) => ({ kind: 'exit', code }) as const;

describe('scheduler: one happy path per action kind', () => {
  it('start, job_done, idle', async () => {
    const s = await scheduler({ concurrency: 1 });
    expect(s.submit(0, 1)).toEqual([{ kind: 'start', job: 1, attempt: 1, group: -1 }]);
    s.closeInput(1);
    expect(s.jobFinished(2, 1, exit(0))).toEqual([
      { kind: 'job_done', job: 1, result: 'success', attempts: 1, last_outcome: exit(0) },
      { kind: 'idle' },
    ]);
  });

  it('wait_until (rate) and retry_scheduled', async () => {
    const s = await scheduler({
      concurrency: 4,
      rate: { count: 1, per_ms: 1000 },
      retry_policies: [{ attempts: 2, delay_ms: 500 }],
    });
    s.submit(0, 1, -1, 0);
    expect(s.submit(0, 2)).toEqual([{ kind: 'wait_until', at_ms: 1000 }]);
    expect(s.jobFinished(10, 1, exit(1))).toEqual([
      { kind: 'retry_scheduled', job: 1, failed_attempt: 1, next_attempt: 2, delay_ms: 500 },
      { kind: 'wait_until', at_ms: 510 },
    ]);
    expect(kinds(s.tick(1000))).toContain('start');
  });

  it('stopped_launching and not_started', async () => {
    const s = await scheduler({ concurrency: 1 });
    s.submit(0, 1);
    s.submit(0, 2);
    const out = s.jobFinished(1, 1, exit(3));
    expect(kinds(out)).toEqual(['job_done', 'stopped_launching', 'job_done']);
    expect(out[2]).toMatchObject({ kind: 'job_done', job: 2, result: 'not_started' });
  });

  it('request_permit then start on grant, and a denied permit', async () => {
    const s = await scheduler({ concurrency: 1, permits: true });
    expect(s.submit(0, 1)).toEqual([{ kind: 'request_permit', job: 1, attempt: 1, group: -1 }]);
    expect(s.permitGranted(1, 1)).toEqual([{ kind: 'start', job: 1, attempt: 1, group: -1 }]);
    s.jobFinished(2, 1, exit(0));
    s.submit(3, 2);
    expect(s.permitDenied(4, 2, 100)).toEqual([{ kind: 'wait_until', at_ms: 104 }]);
    expect(kinds(s.tick(104))).toEqual(['request_permit']);
  });

  it('set_limits, cancel_all and stats', async () => {
    const s = await scheduler({ concurrency: 3 });
    for (let job = 0; job < 5; job++) s.submit(0, job);
    expect(s.stats()).toMatchObject({ running: 3, queued: 2 });
    s.setLimits(1, { concurrency: 1 });
    const out = s.cancelAll(2);
    expect(out.filter((a) => a.kind === 'job_done')).toHaveLength(2);
    s.jobFinished(3, 0, { kind: 'cancelled' });
    expect(s.stats()).toEqual({
      queued: 0,
      running: 2,
      waiting_retry: 0,
      done: 0,
      failed: 0,
      cancelled: 1,
      not_started: 2,
    });
  });
});

describe('scheduler: README numbers', () => {
  it('-j 4 with five inputs starts four', async () => {
    const s = await scheduler({ concurrency: 4 });
    const started = [0, 1, 2, 3, 4].flatMap((job) => startedJobs(s.submit(0, job)));
    expect(started).toEqual([0, 1, 2, 3]);
  });

  it('--rate 10/s starts ten per second', async () => {
    const s = await scheduler({ concurrency: 100, rate: { count: 10, per_ms: 1000 } });
    let first = 0;
    for (let job = 0; job < 25; job++) first += startedJobs(s.submit(0, job)).length;
    expect(first).toBe(10);
    expect(startedJobs(s.tick(1000))).toHaveLength(10);
    expect(startedJobs(s.tick(2000))).toHaveLength(5);
  });

  it('attempts 5, delay 1s, exponential: 1s, 2s, 4s, 8s before jitter', async () => {
    const s = await scheduler({
      concurrency: 1,
      seed: 7,
      retry_policies: [{ attempts: 5, delay_ms: 1000, backoff: 'exponential' }],
    });
    s.submit(0, 1, -1, 0);
    let now = 0;
    for (const base of [1000, 2000, 4000, 8000]) {
      const out = s.jobFinished(now, 1, exit(1));
      const retry = out.find((a) => a.kind === 'retry_scheduled');
      expect(retry?.kind === 'retry_scheduled' && retry.delay_ms).toBeGreaterThanOrEqual(base);
      expect(retry?.kind === 'retry_scheduled' && retry.delay_ms).toBeLessThanOrEqual(base * 1.25);
      now += retry?.kind === 'retry_scheduled' ? retry.delay_ms : 0;
      expect(startedJobs(s.tick(now))).toEqual([1]);
    }
    const last = s.jobFinished(now, 1, exit(9));
    expect(last[0]).toEqual({
      kind: 'job_done',
      job: 1,
      result: 'failed',
      attempts: 5,
      last_outcome: exit(9),
    });
  });

  it('groups: a group limit is a maximum under the overall ceiling', async () => {
    const s = await scheduler({
      concurrency: 3,
      groups: [
        { name: 'video', concurrency: 1 },
        { name: 'image', concurrency: 3 },
      ],
    });
    expect(startedJobs(s.submit(0, 1, 0))).toEqual([1]);
    expect(startedJobs(s.submit(0, 2, 0))).toEqual([]);
    expect(startedJobs(s.submit(0, 3, 1))).toEqual([3]);
    expect(startedJobs(s.submit(0, 4, 1))).toEqual([4]);
  });
});

describe('scheduler: errors and lifetime', () => {
  it('rejects a bad config with EngineError naming the problem', async () => {
    await expect(createScheduler({ concurrency: 0 })).rejects.toThrow(EngineError);
    await expect(createScheduler({ concurrency: 0 })).rejects.toThrow(
      /concurrency must be at least 1/,
    );
    await expect(createScheduler({ concurency: 2 } as unknown as SchedulerConfig)).rejects.toThrow(
      /concurency/,
    );
    await expect(createAccumulator({ window_ms: 10, max: 0 })).rejects.toThrow(EngineError);
  });

  it('turns engine errors into EngineError', async () => {
    const s = await scheduler({ concurrency: 1 });
    expect(() => s.submit(0, 1, 5)).toThrow(EngineError);
    expect(() => s.submit(0, 1, 5)).toThrow(/unknown group index 5/);
    expect(() => s.jobFinished(0, 99, exit(0))).toThrow(/unknown job 99/);
    expect(() => s.submit(Number.NaN, 1)).toThrow(/finite/);
    expect(() => s.setLimits(0, { groups: [1] })).toThrow(EngineError);
  });

  it('validates numbers before they reach the wasm boundary', async () => {
    const s = await scheduler({ concurrency: 1 });
    expect(() => s.submit(0, -1)).toThrow(EngineError);
    expect(() => s.submit(0, 1.5)).toThrow(EngineError);
    expect(() => s.submit(0, 2 ** 32)).toThrow(EngineError);
    expect(() => s.submit(0, 1, -2)).toThrow(EngineError);
    expect(() => s.permitGranted(0, -5)).toThrow(EngineError);
  });

  it('frees wasm memory and refuses use afterwards', async () => {
    const s = await createScheduler({ concurrency: 1 });
    s.free();
    s.free();
    expect(() => s.tick(0)).toThrow(/already freed/);
    const a = await createAccumulator({ window_ms: null, max: 1 });
    a[Symbol.dispose]();
    expect(() => a.tick(0)).toThrow(EngineError);
  });

  it('gives the same actions for the same events and seed', async () => {
    const run = async (): Promise<string> => {
      const s = await scheduler({
        concurrency: 1,
        seed: 3,
        retry_policies: [{ attempts: 4, delay_ms: 100, backoff: 'exponential' }],
      });
      s.submit(0, 1, -1, 0);
      const log: Action[] = [];
      let now = 0;
      for (let i = 0; i < 3; i++) {
        const out = s.jobFinished(now, 1, exit(1));
        log.push(...out);
        const wait = out.find((a) => a.kind === 'wait_until');
        now = wait?.kind === 'wait_until' ? wait.at_ms : now;
        log.push(...s.tick(now));
      }
      return JSON.stringify(log);
    };
    expect(await run()).toBe(await run());
  });
});

describe('accumulator', () => {
  const runs = (actions: BatchAction[]) =>
    actions.flatMap((a) => (a.kind === 'run_batch' ? [a] : []));

  it('wait_until, run_batch, batch_done, idle', async () => {
    const a = await accumulator({ window_ms: 200, max: 1000 });
    expect(a.add(0, 'a.ts')).toEqual([{ kind: 'wait_until', at_ms: 200 }]);
    a.add(50, 'b.ts');
    a.add(60, 'a.ts');
    expect(a.tick(259)).toEqual([{ kind: 'wait_until', at_ms: 260 }]);
    expect(a.tick(260)).toEqual([
      { kind: 'run_batch', batch: 0, attempt: 1, items: ['a.ts', 'b.ts'] },
    ]);
    a.closeInput(300);
    expect(a.batchFinished(400, 0, exit(0))).toEqual([
      { kind: 'batch_done', batch: 0, result: 'success', attempts: 1, last_outcome: exit(0) },
      { kind: 'idle' },
    ]);
    expect(a.stats()).toMatchObject({ done: 1, failed: 0, pending: 0 });
  });

  it('max distinct items flush at once, window off waits for max or close', async () => {
    const a = await accumulator({ window_ms: null, max: 2 });
    expect(a.add(0, 'x')).toEqual([]);
    expect(runs(a.add(0, 'y'))).toHaveLength(1);
    a.batchFinished(1, 0, exit(0));
    a.add(2, 'z');
    expect(runs(a.closeInput(3))[0]?.items).toEqual(['z']);
  });

  it('retry_scheduled re-runs the same batch', async () => {
    const a = await accumulator({
      window_ms: 10,
      max: 5,
      retry_policy: { attempts: 2, delay_ms: 100 },
    });
    a.add(0, 'a');
    a.tick(10);
    const out = a.batchFinished(20, 0, exit(1));
    expect(out).toEqual([
      { kind: 'retry_scheduled', batch: 0, failed_attempt: 1, next_attempt: 2, delay_ms: 100 },
      { kind: 'wait_until', at_ms: 120 },
    ]);
    expect(a.tick(120)).toEqual([{ kind: 'run_batch', batch: 0, attempt: 2, items: ['a'] }]);
  });

  it('request_permit, then run_batch on grant', async () => {
    const a = await accumulator({ window_ms: 10, max: 5, permits: true });
    a.add(0, 'a');
    expect(a.tick(10)).toEqual([{ kind: 'request_permit', batch: 0, attempt: 1 }]);
    expect(a.permitGranted(11, 0)).toEqual([
      { kind: 'run_batch', batch: 0, attempt: 1, items: ['a'] },
    ]);
    a.batchFinished(12, 0, exit(0));
    a.add(13, 'b');
    a.tick(23);
    expect(a.permitDenied(24, 1, 50)).toEqual([{ kind: 'wait_until', at_ms: 74 }]);
  });

  it('cancel discards waiting inputs and counts them', async () => {
    const a = await accumulator({ window_ms: 200, max: 10 });
    a.add(0, 'a');
    a.add(1, 'b');
    expect(a.cancel(2)).toEqual([{ kind: 'idle' }]);
    expect(a.stats().discarded_items).toBe(2);
  });

  it('turns engine errors into EngineError', async () => {
    const a = await accumulator({ window_ms: 200, max: 10 });
    expect(() => a.batchFinished(0, 3, exit(0))).toThrow(/unknown batch 3/);
    a.closeInput(0);
    expect(() => a.add(1, 'late')).toThrow(/closed/);
    expect(() => a.permitGranted(0, 0)).toThrow(EngineError);
  });
});
