// One behavioral suite, run against every provider (memory and Redis): the same checks, so the two
// cannot drift apart. The matrix rows come from the ticket: exact ceiling across 3 machines, group
// and global atomicity, rate window, idempotent release, crashed-machine pruning, clean close, loose
// share, degraded mode and recovery reconcile.

import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import type {
  AcquireRequest,
  AcquireResult,
  HealthEvent,
  SyncMode,
  SyncProvider,
} from '../../src/sync/types.js';

export interface ProviderSpec {
  readonly machine: string;
  readonly mode?: SyncMode;
}

export interface Flaky {
  readonly provider: SyncProvider;
  /** The backend stops answering (connections drop). */
  down(): Promise<void>;
  /** The backend answers again. */
  up(): Promise<void>;
}

/** An isolated shared limit with its own key and virtual clock; the suite builds on it. */
export interface ContractEnv {
  /** A healthy provider (not started). */
  make(spec: ProviderSpec): SyncProvider;
  /** A provider whose backend can be cut off and restored. */
  makeFlaky(spec: ProviderSpec): Promise<Flaky>;
  /** A provider whose backend is unreachable from the start. */
  makeDead(spec: ProviderSpec): SyncProvider;
  /** Move virtual time; the providers in `skip` are frozen, like a crashed machine. */
  advance(ms: number, skip?: readonly SyncProvider[]): Promise<void>;
  /** Close every provider and remove the keys. */
  teardown(): Promise<void>;
}

const BEAT = 5_000;

function request(
  claimId: string,
  extra: Partial<AcquireRequest> & { global?: number } = {},
): AcquireRequest {
  const { global = 5, ...rest } = extra;
  return { claimId, kind: 'each', limits: { global, ...rest.limits }, ...rest };
}

const granted = (result: AcquireResult): boolean => result.granted;

async function startAll(env: ContractEnv, machines: readonly string[]): Promise<SyncProvider[]> {
  const providers = machines.map((machine) => env.make({ machine }));
  for (const provider of providers) await provider.start();
  // Let every machine's heartbeat see the others.
  await env.advance(BEAT);
  return providers;
}

function record(provider: SyncProvider): HealthEvent[] {
  const events: HealthEvent[] = [];
  provider.onHealth((event) => events.push(event));
  return events;
}

export function defineSyncContract(
  name: string,
  open: () => Promise<ContractEnv>,
  options: { readonly skip?: boolean } = {},
): void {
  const suite = options.skip === true ? describe.skip : describe;
  suite(`sync contract: ${name}`, () => {
    let env: ContractEnv;
    beforeEach(async () => {
      env = await open();
    });
    afterEach(async () => {
      await env.teardown();
    });

    it('never lets concurrent acquires from 3 machines pass the limit', async () => {
      const machines = await startAll(env, ['pc-a', 'pc-b', 'pc-c']);
      const attempts = machines.flatMap((provider, i) =>
        Array.from({ length: 10 }, (_, j) => ({
          provider,
          id: `${String(i)}-${String(j)}`,
        })),
      );
      const results = await Promise.all(
        attempts.map(async (a) => ({ ...a, result: await a.provider.acquire(request(a.id)) })),
      );
      const holders = results.filter((r) => granted(r.result));
      expect(holders).toHaveLength(5);

      // A release frees exactly one place.
      const first = holders[0];
      expect(first).toBeDefined();
      await first?.provider.release(first.id);
      const again = await Promise.all(
        machines.map((provider, i) => provider.acquire(request(`again-${String(i)}`))),
      );
      expect(again.filter(granted)).toHaveLength(1);
    });

    it('checks the group and the global ceiling together, so a denied group start holds nothing', async () => {
      const [a, b] = await startAll(env, ['pc-a', 'pc-b']);
      if (a === undefined || b === undefined) throw new Error('setup');
      const video = (id: string): AcquireRequest =>
        request(id, { group: 'video', limits: { global: 4, group: 2 } });
      expect(granted(await a.acquire(video('v1')))).toBe(true);
      expect(granted(await a.acquire(video('v2')))).toBe(true);
      expect(granted(await b.acquire(video('v3')))).toBe(false);
      // The denied v3 did not take a global place: two more plain starts still fit in 4.
      const plain = (id: string): AcquireRequest => request(id, { global: 4 });
      expect(granted(await b.acquire(plain('p1')))).toBe(true);
      expect(granted(await b.acquire(plain('p2')))).toBe(true);
      expect(granted(await b.acquire(plain('p3')))).toBe(false);
    });

    it('never passes a group limit under concurrent starts from 3 machines', async () => {
      const machines = await startAll(env, ['pc-a', 'pc-b', 'pc-c']);
      const results = await Promise.all(
        machines.flatMap((provider, i) =>
          Array.from({ length: 4 }, (_, j) =>
            provider.acquire(
              request(`${String(i)}-${String(j)}`, {
                group: 'video',
                limits: { global: 9, group: 2 },
              }),
            ),
          ),
        ),
      );
      expect(results.filter(granted)).toHaveLength(2);
    });

    it('enforces a start rate across machines and says when to try again', async () => {
      const [a, b] = await startAll(env, ['pc-a', 'pc-b']);
      if (a === undefined || b === undefined) throw new Error('setup');
      const rated = (id: string): AcquireRequest =>
        request(id, { global: 10, rate: { count: 2, perMs: 1000 } });
      expect(granted(await a.acquire(rated('r1')))).toBe(true);
      expect(granted(await b.acquire(rated('r2')))).toBe(true);
      const denied = await a.acquire(rated('r3'));
      expect(denied).toEqual({ granted: false, retryAfterMs: 1000 });

      // Finishing a command does not give back a start.
      await a.release('r1');
      await b.release('r2');
      await env.advance(400);
      expect(await b.acquire(rated('r4'))).toEqual({ granted: false, retryAfterMs: 600 });
      await env.advance(600);
      expect(granted(await b.acquire(rated('r5')))).toBe(true);
    });

    it('lets one machine at a time own a batch, and frees it when the owner crashes', async () => {
      const [a, b] = await startAll(env, ['pc-a', 'pc-b']);
      if (a === undefined || b === undefined) throw new Error('setup');
      const batch = (id: string): AcquireRequest => ({
        claimId: id,
        kind: 'batch',
        limits: { global: 1 },
      });
      expect(granted(await a.acquire(batch('run-1')))).toBe(true);
      expect(granted(await b.acquire(batch('run-2')))).toBe(false);
      await a.release('run-1');
      expect(granted(await b.acquire(batch('run-2')))).toBe(true);
      expect(granted(await a.acquire(batch('run-3')))).toBe(false);
      await env.advance(30_000, [b]);
      expect(granted(await a.acquire(batch('run-3')))).toBe(true);
    });

    it('counts every start toward the rate, even when a claim id is used again after its release', async () => {
      const [a, b] = await startAll(env, ['pc-a', 'pc-b']);
      if (a === undefined || b === undefined) throw new Error('setup');
      const rated = (id: string): AcquireRequest =>
        request(id, { global: 10, rate: { count: 2, perMs: 60_000 } });
      expect(granted(await a.acquire(rated('j')))).toBe(true);
      await a.release('j');
      expect(granted(await a.acquire(rated('j')))).toBe(true);
      // Two starts happened in the window, so the third is denied.
      expect(granted(await b.acquire(rated('k')))).toBe(false);
    });

    it('frees a group place when its claim is released', async () => {
      const [a, b] = await startAll(env, ['pc-a', 'pc-b']);
      if (a === undefined || b === undefined) throw new Error('setup');
      const video = (id: string): AcquireRequest =>
        request(id, { group: 'video', limits: { global: 4, group: 2 } });
      expect(granted(await a.acquire(video('v1')))).toBe(true);
      expect(granted(await a.acquire(video('v2')))).toBe(true);
      await a.release('v1');
      expect(granted(await b.acquire(video('v3')))).toBe(true);
      expect(granted(await b.acquire(video('v4')))).toBe(false);
    });

    it('prunes the group claims of a machine that crashed', async () => {
      const [a, b] = await startAll(env, ['pc-a', 'pc-b']);
      if (a === undefined || b === undefined) throw new Error('setup');
      const video = (id: string): AcquireRequest =>
        request(id, { group: 'video', limits: { global: 9, group: 2 } });
      await a.acquire(video('v1'));
      await a.acquire(video('v2'));
      expect(granted(await b.acquire(video('v3')))).toBe(false);
      await env.advance(30_000, [a]);
      expect(granted(await b.acquire(video('v3')))).toBe(true);
      expect(granted(await b.acquire(video('v4')))).toBe(true);
    });

    it('removes only its own claims, in every set, when a machine closes cleanly', async () => {
      const [a, b] = await startAll(env, ['pc-a', 'pc-b']);
      if (a === undefined || b === undefined) throw new Error('setup');
      const video = (id: string): AcquireRequest =>
        request(id, { group: 'video', limits: { global: 4, group: 2 } });
      const plain = (id: string): AcquireRequest => request(id, { global: 4 });
      await a.acquire(video('a1'));
      await b.acquire(video('b1'));
      await b.acquire(plain('b2'));
      await a.close();
      // pc-a's global and group claims are gone; pc-b's three... two are still counted.
      expect(granted(await b.acquire(video('b3')))).toBe(true); // group: b1 + b3 = 2
      expect(granted(await b.acquire(video('b4')))).toBe(false); // group is full
      expect(granted(await b.acquire(plain('b5')))).toBe(true); // global: b1, b2, b3, b5 = 4
      expect(granted(await b.acquire(plain('b6')))).toBe(false);
    });

    it('a reconcile fixes the group claims too and leaves other machines claims alone', async () => {
      const a = await env.makeFlaky({ machine: 'pc-a' });
      const b = env.make({ machine: 'pc-b' });
      await a.provider.start();
      await b.start();
      await env.advance(BEAT);
      const video = (id: string): AcquireRequest =>
        request(id, { group: 'video', limits: { global: 9, group: 2 } });
      await a.provider.acquire(video('a1'));
      await b.acquire(video('b1'));
      await a.down();
      await a.provider.release('a1'); // only local: Redis cannot be told
      await a.provider.acquire({ ...video('a2'), group: 'video' });
      await a.up();
      await env.advance(40_000);
      expect(a.provider.health()).toBe('healthy');
      // Group video holds b1 and a2: full. a1 is gone, b1 survived the reconcile.
      expect(granted(await b.acquire(video('b2')))).toBe(false);
      await a.provider.release('a2');
      expect(granted(await b.acquire(video('b2')))).toBe(true);
    });

    it('counts a repeated acquire with the same claim id once', async () => {
      const [a, b] = await startAll(env, ['pc-a', 'pc-b']);
      if (a === undefined || b === undefined) throw new Error('setup');
      const one = (id: string): AcquireRequest => request(id, { global: 1 });
      expect(granted(await a.acquire(one('x')))).toBe(true);
      expect(granted(await a.acquire(one('x')))).toBe(true);
      expect(granted(await b.acquire(one('y')))).toBe(false);
      await a.release('x');
      expect(granted(await b.acquire(one('y')))).toBe(true);
    });

    it('releases idempotently and only its own claim', async () => {
      const [a, b, c] = await startAll(env, ['pc-a', 'pc-b', 'pc-c']);
      if (a === undefined || b === undefined || c === undefined) throw new Error('setup');
      const two = (id: string): AcquireRequest => request(id, { global: 2 });
      // Two machines may use the same claim id: each claim belongs to its machine.
      expect(granted(await a.acquire(two('same')))).toBe(true);
      expect(granted(await b.acquire(two('same')))).toBe(true);
      await a.release('same');
      await a.release('same');
      await a.release('never-held');
      expect(granted(await c.acquire(two('z1')))).toBe(true);
      expect(granted(await c.acquire(two('z2')))).toBe(false);
    });

    it('frees the claims of a machine that crashed, after the staleness time', async () => {
      const [a, b] = await startAll(env, ['pc-a', 'pc-b']);
      if (a === undefined || b === undefined) throw new Error('setup');
      const three = (id: string): AcquireRequest => request(id, { global: 3 });
      for (const id of ['a1', 'a2', 'a3']) expect(granted(await a.acquire(three(id)))).toBe(true);
      expect(granted(await b.acquire(three('b1')))).toBe(false);

      // pc-a stops sending heartbeats without saying goodbye.
      await env.advance(30_000, [a]);
      expect(granted(await b.acquire(three('b1')))).toBe(true);
      expect(granted(await b.acquire(three('b2')))).toBe(true);
      expect(granted(await b.acquire(three('b3')))).toBe(true);
      expect((await b.members()).names.map((n) => n.split('/')[0])).toEqual(['pc-b']);
    });

    it('removes the membership and claims of a machine that closes cleanly', async () => {
      const [a, b] = await startAll(env, ['pc-a', 'pc-b']);
      if (a === undefined || b === undefined) throw new Error('setup');
      const three = (id: string): AcquireRequest => request(id, { global: 3 });
      for (const id of ['a1', 'a2', 'a3']) await a.acquire(three(id));
      await a.close();
      for (const id of ['b1', 'b2', 'b3']) expect(granted(await b.acquire(three(id)))).toBe(true);
      await env.advance(BEAT);
      expect((await b.members()).names.map((n) => n.split('/')[0])).toEqual(['pc-b']);
    });

    it('a loose sync grants without asking and divides the limit so the shares sum to it', async () => {
      const loose = ['pc-a', 'pc-b', 'pc-c'].map((machine) => env.make({ machine, mode: 'loose' }));
      for (const provider of loose) await provider.start();
      // Membership is sampled about once a minute.
      await env.advance(60_000);
      const shares = loose.map((p) => p.share({ global: 8 }).limits.global);
      expect(shares.reduce((a, b) => a + b, 0)).toBe(8);
      expect([...shares].sort()).toEqual([2, 3, 3]);
      const rates = loose.map((p) => p.share({ global: 8 }, { count: 9, perMs: 1000 }).rate?.count);
      expect(rates).toEqual([3, 3, 3]);

      // It never asks: everything is granted, even past the limit.
      const first = loose[0];
      if (first === undefined) throw new Error('setup');
      const results = await Promise.all(
        Array.from({ length: 20 }, (_, i) =>
          first.acquire(request(`l${String(i)}`, { global: 2 })),
        ),
      );
      expect(results.every(granted)).toBe(true);
      expect(first.health()).toBe('healthy');
    });

    it('a loose sync keeps granting, and stays healthy, while the backend is down between heartbeats', async () => {
      const flaky = await env.makeFlaky({ machine: 'pc-a', mode: 'loose' });
      await flaky.provider.start();
      await flaky.down();
      expect(await flaky.provider.acquire(request('l1', { global: 1 }))).toEqual({ granted: true });
      expect(flaky.provider.health()).toBe('healthy');
    });

    it('keeps running on a local share when the backend is down, and warns once', async () => {
      const a = await env.makeFlaky({ machine: 'pc-a' });
      const b = env.make({ machine: 'pc-b' });
      const events = record(a.provider);
      await a.provider.start();
      await b.start();
      await env.advance(BEAT);
      expect((await a.provider.members()).names).toHaveLength(2);

      await a.down();
      const six = (id: string): AcquireRequest => request(id, { global: 6 });
      // The first call finds out; it is granted from the local share, 6 / 2 machines = 3.
      expect(granted(await a.provider.acquire(six('d1')))).toBe(true);
      expect(a.provider.health()).toBe('degraded');
      expect(granted(await a.provider.acquire(six('d2')))).toBe(true);
      expect(granted(await a.provider.acquire(six('d3')))).toBe(true);
      const denied = await a.provider.acquire(six('d4'));
      expect(denied.granted).toBe(false);
      if (!denied.granted) expect(denied.retryAfterMs).toBeGreaterThan(0);
      // Nothing throws, and membership is the last sample.
      await a.provider.release('d3');
      const members = await a.provider.members();
      expect(members.names).toHaveLength(2);
      expect(members.stale).toBe(true);
      expect(events.map((e) => e.status)).toEqual(['degraded']);
      expect(events[0]?.reason).toBeTypeOf('string');
    });

    it('never grows the local share while degraded, even when another machine leaves', async () => {
      const a = await env.makeFlaky({ machine: 'pc-a' });
      const b = env.make({ machine: 'pc-b' });
      await a.provider.start();
      await b.start();
      await env.advance(BEAT);
      await a.down();
      await a.provider.acquire(request('d1', { global: 6 }));
      await b.close();
      await env.advance(60_000, [b]);
      expect(a.provider.share({ global: 6 }).limits.global).toBe(3);
    });

    it('starts degraded when the backend is unreachable, on the full limit for a lone machine', async () => {
      const dead = env.makeDead({ machine: 'pc-a' });
      const events = record(dead);
      await dead.start();
      expect(dead.health()).toBe('degraded');
      expect(events.map((e) => e.status)).toEqual(['degraded']);
      const four = (id: string): AcquireRequest => request(id, { global: 4 });
      for (const id of ['1', '2', '3', '4'])
        expect(granted(await dead.acquire(four(id)))).toBe(true);
      expect(granted(await dead.acquire(four('5')))).toBe(false);
      await dead.release('1');
      expect(granted(await dead.acquire(four('6')))).toBe(true);
      expect((await dead.members()).names).toHaveLength(1);
      await dead.close();
    });

    it('reconciles the claims of running jobs after recovery, before it reports healthy', async () => {
      const a = await env.makeFlaky({ machine: 'pc-a' });
      const b = env.make({ machine: 'pc-b' });
      const events = record(a.provider);
      await a.provider.start();
      await b.start();
      await env.advance(BEAT);
      const six = (id: string): AcquireRequest => request(id, { global: 6 });
      await a.provider.acquire(six('a1'));
      await a.provider.acquire(six('a2'));

      await a.down();
      expect(granted(await a.provider.acquire(six('a3')))).toBe(true); // uncertain, local
      await a.provider.release('a1'); // only local: Redis cannot be told
      expect(a.provider.health()).toBe('degraded');

      await a.up();
      await env.advance(40_000);
      expect(a.provider.health()).toBe('healthy');
      expect(events.map((e) => e.status)).toEqual(['degraded', 'healthy']);

      // Seen from the other machine, pc-a holds exactly a2 and a3: 4 of 6 places are free.
      const results = await Promise.all(
        Array.from({ length: 6 }, (_, i) => b.acquire(six(`b${String(i)}`))),
      );
      expect(results.filter(granted)).toHaveLength(4);
    });

    it('restores claims that another machine pruned during a long outage', async () => {
      const a = await env.makeFlaky({ machine: 'pc-a' });
      const b = env.make({ machine: 'pc-b' });
      await a.provider.start();
      await b.start();
      await env.advance(BEAT);
      const six = (id: string): AcquireRequest => request(id, { global: 6 });
      await a.provider.acquire(six('a1'));
      await a.down();
      await a.provider.acquire(six('a2'));
      // Long enough for pc-b to declare pc-a dead and prune its claims.
      await env.advance(30_000);
      await a.up();
      await env.advance(40_000);
      expect(a.provider.health()).toBe('healthy');
      const results = await Promise.all(
        Array.from({ length: 6 }, (_, i) => b.acquire(six(`b${String(i)}`))),
      );
      expect(results.filter(granted)).toHaveLength(4);
    });
  });
}
