// The provider's own behavior on the in-memory backend: the timeout, the degraded mode, the backoff
// and the order of recovery. These need a fault that a real Redis cannot be told to produce on cue
// (a hang, a late answer), so they use the memory store with a flaky backend.

import { describe, expect, it } from 'vitest';
import { CoordinatedSync } from '../../src/sync/coordinated.js';
import { MemoryBackend, MemoryStore } from '../../src/sync/memory.js';
import type { AcquireRequest, HealthEvent, SyncBackend } from '../../src/sync/types.js';
import { FlakyBackend } from './flaky.js';
import { World } from './helpers.js';

interface Machine {
  readonly provider: CoordinatedSync;
  readonly backend: FlakyBackend;
  readonly events: HealthEvent[];
}

function setup(mode: 'accurate' | 'loose' = 'accurate') {
  const world = new World();
  const store = new MemoryStore(() => world.clock.now);
  const machine = (name: string, wrap: (b: SyncBackend) => SyncBackend = (b) => b): Machine => {
    const scheduler = world.scheduler();
    const backend = new FlakyBackend(
      wrap(new MemoryBackend({ store, key: 'k', owner: `${name}/i1` })),
    );
    const provider = world.register(
      new CoordinatedSync({ id: 'lan', mode, machine: name, instance: 'i1', backend, scheduler }),
      scheduler,
    );
    const events: HealthEvent[] = [];
    provider.onHealth((event) => events.push(event));
    return { provider, backend, events };
  };
  return { world, store, machine };
}

const req = (claimId: string, global = 4): AcquireRequest => ({
  claimId,
  kind: 'each',
  limits: { global },
});

describe('backend call timeout (D-208)', () => {
  it('treats a call that does not answer within 500 ms as an outage', async () => {
    const { world, machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    a.backend.hang = true;
    const pending = a.provider.acquire(req('x'));
    await world.advance(499);
    expect(a.provider.health()).toBe('healthy');
    await world.advance(1);
    // Granted from the local share once the timeout has passed.
    expect(await pending).toEqual({ granted: true });
    expect(a.provider.health()).toBe('degraded');
    expect(a.events.map((e) => e.status)).toEqual(['degraded']);
    expect(a.events[0]?.reason).toContain('500 ms');
  });

  it('uses the configured timeout', async () => {
    const world = new World();
    const store = new MemoryStore(() => world.clock.now);
    const scheduler = world.scheduler();
    const backend = new FlakyBackend(new MemoryBackend({ store, key: 'k', owner: 'pc-a/i1' }));
    const provider = world.register(
      new CoordinatedSync({
        id: 'lan',
        mode: 'accurate',
        machine: 'pc-a',
        instance: 'i1',
        backend,
        scheduler,
        callTimeoutMs: 50,
      }),
      scheduler,
    );
    await provider.start();
    backend.hang = true;
    const pending = provider.acquire(req('x'));
    await world.advance(50);
    await pending;
    expect(provider.health()).toBe('degraded');
  });

  it('drops the connection it gave up on, so the next call starts fresh', async () => {
    const { world, machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    a.backend.hang = true;
    const pending = a.provider.acquire(req('x'));
    await world.advance(500);
    await pending;
    expect(a.backend.resets).toBeGreaterThan(0);
  });
});

describe('degraded mode', () => {
  it('reports one health event for the whole outage, however many calls fail', async () => {
    const { machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    a.backend.down = true;
    for (let i = 0; i < 5; i += 1) await a.provider.acquire(req(`x${String(i)}`, 10));
    await a.provider.release('x0');
    await a.provider.close();
    expect(a.events.map((e) => e.status)).toEqual(['degraded']);
  });

  it('stops asking the backend once degraded (no call per item)', async () => {
    const { machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    a.backend.down = true;
    await a.provider.acquire(req('x1', 10));
    const calls = a.backend.calls.length;
    await a.provider.acquire(req('x2', 10));
    await a.provider.release('x2');
    expect(a.backend.calls.length).toBe(calls);
  });

  it('denies from a local rate window while degraded and says when to retry', async () => {
    const { world, machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    a.backend.down = true;
    const rated = (id: string): AcquireRequest => ({
      ...req(id, 10),
      rate: { count: 2, perMs: 1000 },
    });
    expect(await a.provider.acquire(rated('r1'))).toEqual({ granted: true });
    expect(await a.provider.acquire(rated('r2'))).toEqual({ granted: true });
    expect(await a.provider.acquire(rated('r3'))).toEqual({ granted: false, retryAfterMs: 1000 });
    await world.advance(250);
    expect(await a.provider.acquire(rated('r3'))).toEqual({ granted: false, retryAfterMs: 750 });
  });

  it('applies a group limit to the local share', async () => {
    const { machine } = setup();
    const a = machine('pc-a');
    a.backend.down = true;
    await a.provider.start();
    const video = (id: string): AcquireRequest => ({
      ...req(id, 9),
      group: 'video',
      limits: { global: 9, group: 2 },
    });
    expect((await a.provider.acquire(video('v1'))).granted).toBe(true);
    expect((await a.provider.acquire(video('v2'))).granted).toBe(true);
    expect((await a.provider.acquire(video('v3'))).granted).toBe(false);
    expect((await a.provider.acquire(req('p1', 9))).granted).toBe(true);
  });

  it('degrades when a heartbeat fails, without any call being made by the user', async () => {
    const { world, machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    a.backend.down = true;
    await world.advance(5000);
    expect(a.provider.health()).toBe('degraded');
  });

  it('never throws from acquire, release, members or close while the backend is down', async () => {
    const { machine } = setup();
    const a = machine('pc-a');
    a.backend.down = true;
    await a.provider.start();
    await expect(a.provider.acquire(req('x'))).resolves.toBeDefined();
    await expect(a.provider.release('x')).resolves.toBeUndefined();
    await expect(a.provider.members()).resolves.toBeDefined();
    await expect(a.provider.close()).resolves.toBeUndefined();
  });

  it('a late answer that lists more machines does not grow the share while degraded', async () => {
    const { world, machine } = setup();
    const a = machine('pc-a');
    const b = machine('pc-b');
    const c = machine('pc-c');
    await a.provider.start();
    await b.provider.start();
    await world.advance(5000);
    expect(a.provider.share({ global: 6 }).limits.global).toBe(6); // healthy accurate: unchanged
    // A heartbeat of pc-a is in flight and will answer with three machines...
    let release: (() => void) | undefined;
    const real = a.backend.beat;
    a.backend.beat = (meta) =>
      real(meta).then(
        (names) =>
          new Promise((resolve) => {
            release = () => {
              resolve(names);
            };
          }),
      );
    await c.provider.start();
    const tick = world.advance(5000);
    await Promise.resolve();
    // ...but before it lands, a claim finds the backend down.
    a.backend.down = true;
    await a.provider.acquire(req('x', 6));
    expect(a.provider.health()).toBe('degraded');
    const before = a.provider.share({ global: 6 }).limits.global;
    expect(before).toBe(3); // two machines: 6 / 2
    release?.();
    await tick;
    expect(a.provider.share({ global: 6 }).limits.global).toBe(before);
  });

  it('keeps the last sampled machines as its membership while degraded', async () => {
    const { world, machine } = setup();
    const a = machine('pc-a');
    const b = machine('pc-b');
    const c = machine('pc-c');
    for (const m of [a, b, c]) await m.provider.start();
    await world.advance(5000);
    a.backend.down = true;
    await a.provider.acquire(req('x', 9));
    expect(a.provider.share({ global: 9 }).limits.global).toBe(3);
    const members = await a.provider.members();
    expect(members.names).toHaveLength(3);
    expect(members.stale).toBe(true);
  });
});

describe('recovery', () => {
  it('backs off, bounded, and never runs in a tight loop', async () => {
    const world = new World();
    const store = new MemoryStore(() => world.clock.now);
    const scheduler = world.scheduler();
    const backend = new FlakyBackend(new MemoryBackend({ store, key: 'k', owner: 'pc-a/i1' }));
    backend.down = true;
    const provider = world.register(
      new CoordinatedSync({
        id: 'lan',
        mode: 'accurate',
        machine: 'pc-a',
        instance: 'i1',
        backend,
        scheduler,
      }),
      scheduler,
    );
    await provider.start();
    await world.advance(120_000);
    const attempts = scheduler.delays.filter((delay) => delay !== 500);
    expect(attempts.slice(0, 7)).toEqual([1000, 2000, 4000, 8000, 16_000, 30_000, 30_000]);
    expect(Math.max(...attempts)).toBe(30_000);
    // About a handful of attempts in two minutes, not hundreds.
    expect(backend.calls.filter((c) => c === 'beat').length).toBeLessThan(10);
  });

  it('reconciles before it reports healthy', async () => {
    const { world, machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    a.backend.down = true;
    await a.provider.acquire(req('x', 10));
    const order: string[] = [];
    a.provider.onHealth((event) => order.push(`event:${event.status}`));
    const reconcile = a.backend.reconcile;
    a.backend.reconcile = (running, meta) => {
      order.push(`reconcile:${running.map((claim) => claim.claimId).join(',')}`);
      return reconcile(running, meta);
    };
    a.backend.down = false;
    await world.advance(1000);
    expect(order).toEqual(['reconcile:x', 'event:healthy']);
  });

  it('does not touch the backend again when it is closed while a recovery is under way', async () => {
    const { world, machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    a.backend.down = true;
    await a.provider.acquire(req('x', 10));
    a.backend.down = false;
    // The recovery's first call is held in flight.
    let answer: ((names: readonly string[]) => void) | undefined;
    a.backend.beat = () =>
      new Promise((resolve) => {
        answer = resolve;
      });
    const tick = world.advance(1000);
    await Promise.resolve();
    await a.provider.close();
    const callsAtClose = a.backend.calls.length;
    answer?.(['pc-a/i1']);
    await tick;
    expect(a.backend.calls.slice(callsAtClose)).toEqual([]);
    expect(a.events.map((e) => e.status)).toEqual(['degraded']);
  });

  it('keeps trying after a failed attempt, and reports healthy only once', async () => {
    const { world, machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    a.backend.down = true;
    await a.provider.acquire(req('x', 10));
    await world.advance(10_000); // several failed attempts
    expect(a.provider.health()).toBe('degraded');
    a.backend.down = false;
    await world.advance(30_000);
    expect(a.provider.health()).toBe('healthy');
    expect(a.events.map((e) => e.status)).toEqual(['degraded', 'healthy']);
  });

  it('counts a claim granted during the reconcile, so it is not lost', async () => {
    const { world, store, machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    a.backend.down = true;
    await a.provider.acquire(req('x', 10));
    a.backend.down = false;
    const reconcile = a.backend.reconcile;
    let injected = false;
    a.backend.reconcile = async (running, meta) => {
      await reconcile(running, meta);
      if (!injected) {
        injected = true;
        // A start is granted locally while the reconcile is under way.
        await a.provider.acquire(req('y', 10));
      }
    };
    await world.advance(1000);
    expect(a.provider.health()).toBe('healthy');
    const snapshot = await new MemoryBackend({ store, key: 'k', owner: 'reader/i' }).read();
    expect(snapshot.claims).toHaveLength(2);
  });

  it('removes a claim it finds in the backend that this process no longer holds', async () => {
    const { world, store, machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    // The claim call "timed out" from this process's view, but landed.
    await new MemoryBackend({ store, key: 'k', owner: 'pc-a/i1' }).claim({ ...req('late', 10) });
    a.backend.down = true;
    await a.provider.acquire(req('x', 10));
    a.backend.down = false;
    await world.advance(1000);
    const snapshot = await new MemoryBackend({ store, key: 'k', owner: 'reader/i' }).read();
    expect(snapshot.claims).toHaveLength(1);
  });
});

describe('loose mode', () => {
  it('makes no backend call per item, only heartbeats and a sample about once a minute', async () => {
    const { world, machine } = setup('loose');
    const a = machine('pc-a');
    await a.provider.start();
    const afterStart = a.backend.calls.length;
    for (let i = 0; i < 50; i += 1) {
      await a.provider.acquire(req(`x${String(i)}`, 2));
      await a.provider.release(`x${String(i)}`);
    }
    expect(a.backend.calls.length).toBe(afterStart);
    await world.advance(60_000);
    const calls = a.backend.calls.slice(afterStart);
    expect(calls.filter((c) => c === 'claim' || c === 'release')).toEqual([]);
    expect(calls.filter((c) => c === 'sample')).toHaveLength(1);
    expect(calls.filter((c) => c === 'beat')).toHaveLength(12);
  });

  it('writes the limits it was asked about with a heartbeat, for `limitful status`', async () => {
    const { world, store, machine } = setup('loose');
    const a = machine('pc-a');
    await a.provider.start();
    await a.provider.acquire({ ...req('x', 8), group: 'video', limits: { global: 8, group: 3 } });
    await world.advance(5000);
    const snapshot = await new MemoryBackend({ store, key: 'k', owner: 'reader/i' }).read();
    expect(snapshot.meta).toEqual({
      kind: 'each',
      limit: 8,
      groups: [{ name: 'video', limit: 3 }],
    });
  });

  it('keeps the last share when the sample fails', async () => {
    const { world, machine } = setup('loose');
    const a = machine('pc-a');
    const b = machine('pc-b');
    await a.provider.start();
    await b.provider.start();
    await world.advance(60_000);
    expect(a.provider.share({ global: 8 }).limits.global).toBe(4);
    a.backend.down = true;
    await world.advance(60_000);
    expect(a.provider.health()).toBe('degraded');
    expect(a.provider.share({ global: 8 }).limits.global).toBe(4);
    expect(await a.provider.acquire(req('x', 1))).toEqual({ granted: true });
  });
});

describe('lifecycle', () => {
  it('stops its timers on close', async () => {
    const world = new World();
    const store = new MemoryStore(() => world.clock.now);
    const scheduler = world.scheduler();
    const backend = new MemoryBackend({ store, key: 'k', owner: 'pc-a/i1' });
    const provider = world.register(
      new CoordinatedSync({
        id: 'lan',
        mode: 'loose',
        machine: 'pc-a',
        instance: 'i1',
        backend,
        scheduler,
      }),
      scheduler,
    );
    await provider.start();
    expect(scheduler.pending()).toBeGreaterThan(0);
    await provider.close();
    expect(scheduler.pending()).toBe(0);
    expect((await backend.read()).members).toEqual([]);
  });

  it('stops listening when asked', async () => {
    const { machine } = setup();
    const a = machine('pc-a');
    const seen: string[] = [];
    const stop = a.provider.onHealth((event) => seen.push(event.status));
    stop();
    a.backend.down = true;
    await a.provider.start();
    expect(seen).toEqual([]);
  });

  it('starting twice joins once', async () => {
    const { machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    await a.provider.start();
    expect(a.backend.calls.filter((c) => c === 'beat')).toHaveLength(1);
  });
});

describe('onShareChange', () => {
  it('fires when the live machines change, and not when nothing changed', async () => {
    const { world, machine } = setup();
    const a = machine('pc-a');
    const b = machine('pc-b');
    let fired = 0;
    a.provider.onShareChange(() => {
      fired += 1;
    });
    await a.provider.start();
    await world.advance(5000);
    expect(fired).toBe(0); // the first sample changed nothing yet: only pc-a is there
    await b.provider.start();
    await world.advance(5000);
    expect(fired).toBe(1); // pc-b joined
    await world.advance(5000);
    expect(fired).toBe(1); // same members again
  });

  it('fires when a loose sync takes a new sample with other machines in it', async () => {
    const { world, machine } = setup('loose');
    const a = machine('pc-a');
    const b = machine('pc-b');
    let fired = 0;
    a.provider.onShareChange(() => {
      fired += 1;
    });
    await a.provider.start();
    await b.provider.start();
    await world.advance(60_000);
    expect(fired).toBe(1);
    expect(a.provider.share({ global: 8 }).limits.global).toBe(4);
  });

  it('fires when the provider degrades and again when it recovers', async () => {
    const { world, machine } = setup();
    const a = machine('pc-a');
    await a.provider.start();
    const seen: string[] = [];
    a.provider.onShareChange(() => {
      seen.push(a.provider.health());
    });
    a.backend.down = true;
    await a.provider.acquire(req('x', 4));
    a.backend.down = false;
    await world.advance(1000);
    expect(seen).toEqual(['degraded', 'healthy']);
  });

  it('stops firing once the listener is removed', async () => {
    const { world, machine } = setup();
    const a = machine('pc-a');
    const b = machine('pc-b');
    let fired = 0;
    const stop = a.provider.onShareChange(() => {
      fired += 1;
    });
    stop();
    await a.provider.start();
    await b.provider.start();
    await world.advance(5000);
    expect(fired).toBe(0);
  });
});

describe('a listener that throws', () => {
  it('never escapes: admission goes on, and the failure is counted and reported to onError', async () => {
    const world = new World();
    const store = new MemoryStore(() => world.clock.now);
    const scheduler = world.scheduler();
    const backend = new FlakyBackend(new MemoryBackend({ store, key: 'k', owner: 'pc-a/i1' }));
    const reported: unknown[] = [];
    const provider = world.register(
      new CoordinatedSync({
        id: 'lan',
        mode: 'accurate',
        machine: 'pc-a',
        instance: 'i1',
        backend,
        scheduler,
        onError: (error) => reported.push(error),
      }),
      scheduler,
    );
    provider.onHealth(() => {
      throw new Error('health listener broke');
    });
    provider.onShareChange(() => {
      throw new Error('share listener broke');
    });
    await provider.start();
    backend.down = true;
    expect(await provider.acquire(req('x', 4))).toEqual({ granted: true });
    backend.down = false;
    await world.advance(1000);
    expect(provider.health()).toBe('healthy');
    // degraded: one health + one share; recovered: one health + one share.
    expect(provider.listenerErrors).toBe(4);
    expect(reported.map((e) => (e as Error).message)).toEqual([
      'health listener broke',
      'share listener broke',
      'health listener broke',
      'share listener broke',
    ]);
  });

  it('is still counted, and does not throw, without an onError option', async () => {
    const { machine } = setup();
    const a = machine('pc-a');
    a.provider.onHealth(() => {
      throw new Error('broke');
    });
    await a.provider.start();
    a.backend.down = true;
    await expect(a.provider.acquire(req('x', 4))).resolves.toEqual({ granted: true });
    expect(a.provider.listenerErrors).toBe(1);
  });
});
