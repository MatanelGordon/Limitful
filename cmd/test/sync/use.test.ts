// Which syncs may be attached to what (README `[async-accumulator]` `sync-id`, open question 9).

import { describe, expect, it } from 'vitest';
import { ConfigError } from '../../src/config/index.js';
import { assertSyncFitsUse } from '../../src/sync/index.js';

describe('assertSyncFitsUse', () => {
  it('lets an accurate sync serve both each and batch', () => {
    expect(() => {
      assertSyncFitsUse({ id: 'lan', mode: 'accurate' }, 'each');
    }).not.toThrow();
    expect(() => {
      assertSyncFitsUse({ id: 'lan', mode: 'accurate' }, 'batch');
    }).not.toThrow();
  });

  it('lets a loose sync serve each', () => {
    expect(() => {
      assertSyncFitsUse({ id: 'lan', mode: 'loose' }, 'each');
    }).not.toThrow();
  });

  it('rejects a loose sync for a batch, as a configuration error that names the sync', () => {
    let error: unknown;
    try {
      assertSyncFitsUse({ id: 'cloud', mode: 'loose' }, 'batch');
    } catch (caught) {
      error = caught;
    }
    expect(error).toBeInstanceOf(ConfigError);
    expect((error as ConfigError).message).toContain('sync "cloud"');
    expect((error as ConfigError).message).toContain(
      'a loose sync cannot guarantee one batch at a time',
    );
  });
});
