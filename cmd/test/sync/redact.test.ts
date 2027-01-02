// The Redis url is a secret: no message, event or error may carry its password.

import { describe, expect, it } from 'vitest';
import { redactMessage, redactUrl } from '../../src/sync/redis/redact.js';

describe('redactUrl', () => {
  it('hides the password and keeps the rest', () => {
    expect(redactUrl('redis://user:s3cret@10.0.0.5:6379/2')).toBe(
      'redis://user:***@10.0.0.5:6379/2',
    );
    expect(redactUrl('rediss://:s3cret@host')).toBe('rediss://:***@host');
  });

  it('leaves a url without a password alone', () => {
    expect(redactUrl('redis://10.0.0.5:6379')).toBe('redis://10.0.0.5:6379');
  });

  it('does not echo a value that is not a url', () => {
    expect(redactUrl('not a url s3cret')).toBe('<invalid url>');
  });
});

describe('redactMessage', () => {
  const url = 'redis://user:p%40ss@10.0.0.5:6379';

  it('removes the whole url, the password and a url-shaped credential from any text', () => {
    const text = `connect failed for ${url}: auth p@ss and p%40ss rejected; also redis://x:other@h`;
    const clean = redactMessage(text, url);
    expect(clean).not.toContain('p%40ss');
    expect(clean).not.toContain('p@ss');
    expect(clean).not.toContain('other');
    expect(clean).toContain('10.0.0.5');
  });

  it('leaves text without secrets alone', () => {
    expect(redactMessage('connect ECONNREFUSED 127.0.0.1:1', 'redis://127.0.0.1:1')).toBe(
      'connect ECONNREFUSED 127.0.0.1:1',
    );
  });
});
