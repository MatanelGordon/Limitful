// A backend that can be cut off, or made to hang, for tests: the same failure seen from the provider
// as a dropped Redis connection or a Redis that never answers.

import type { SyncBackend } from '../../src/sync/types.js';

export class FlakyBackend implements SyncBackend {
  /** Calls reject immediately. */
  down = false;
  /** Calls never settle, like a Redis that accepts and stays silent. */
  hang = false;
  /** Every call that reached the inner backend, by name. */
  readonly calls: string[] = [];
  resets = 0;

  constructor(private readonly inner: SyncBackend) {}

  private pass<T>(name: string, run: () => Promise<T>): Promise<T> {
    this.calls.push(name);
    if (this.hang) return new Promise<T>(() => undefined);
    if (this.down) return Promise.reject(new Error('backend down'));
    return run();
  }

  beat: SyncBackend['beat'] = (meta) => this.pass('beat', () => this.inner.beat(meta));
  sample: SyncBackend['sample'] = () => this.pass('sample', () => this.inner.sample());
  claim: SyncBackend['claim'] = (request) => this.pass('claim', () => this.inner.claim(request));
  release: SyncBackend['release'] = (claim) =>
    this.pass('release', () => this.inner.release(claim));
  reconcile: SyncBackend['reconcile'] = (running, meta) =>
    this.pass('reconcile', () => this.inner.reconcile(running, meta));
  leave: SyncBackend['leave'] = () => this.pass('leave', () => this.inner.leave());
  read: SyncBackend['read'] = () => this.pass('read', () => this.inner.read());
  reset(): void {
    this.resets += 1;
    this.inner.reset();
  }
  close: SyncBackend['close'] = () => this.inner.close();
}
