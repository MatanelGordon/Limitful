// Every example and table row of the README sections this module owns.

import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { resolve } from './helpers.js';

const BIG_EXAMPLE = readFileSync(
  new URL('../fixtures/config/readme.toml', import.meta.url),
  'utf8',
);

describe('README: the big limitful.toml example', () => {
  const run = () =>
    resolve({
      project: BIG_EXAMPLE,
      files: { '/p/.env': 'LAN_REDIS_URL=redis://:secret@10.0.0.5:6379/0\n' },
    });

  it('loads as-is', () => {
    const { config, warnings } = run();
    expect(warnings).toEqual([]);
    expect(config.timeoutMs).toBe(20 * 60_000);
    expect(config.envFiles).toEqual(['/p/.env']);
  });

  it('builds the sync with its url injected from the env-file', () => {
    expect(run().config.syncs).toEqual([
      {
        id: 'lan',
        backend: 'redis',
        url: 'redis://:secret@10.0.0.5:6379/0',
        key: 'team/nightly',
        mode: 'accurate',
      },
    ]);
  });

  it('builds both retry entries', () => {
    expect(run().config.retries).toEqual([
      {
        id: 'patient',
        attempts: 4,
        delayMs: 2000,
        backoff: 'exponential',
        maxDelayMs: 60_000,
      },
      { id: 'quick', attempts: 2, backoff: 'fixed' },
    ]);
  });

  it('builds the rate controller with its groups, in file order', () => {
    const { rateController } = run().config;
    expect(rateController).toMatchObject({
      concurrency: 8,
      rate: { count: 20, unit: 's' },
      syncId: 'lan',
      retryId: 'patient',
      defaultGroup: 'other',
      keepGoing: false,
      stream: false,
    });
    expect(rateController.groups).toEqual([
      {
        name: 'video',
        match: ['**/*.mov', '**/*.mp4'],
        concurrency: 2,
        retryId: 'quick',
        params: {},
        args: [],
      },
      { name: 'image', match: ['**/*.jpg', '**/*.png'], concurrency: 6, params: {}, args: [] },
      { name: 'other', match: [], concurrency: 2, params: {}, args: [] },
    ]);
  });

  it('builds the async accumulator', () => {
    expect(run().config.asyncAccumulator).toEqual({
      watch: ['src/**/*.ts'],
      windowMs: 300,
      max: 1000,
      command: ['tsc', '-p', '.'],
    });
  });

  it('records the file and line each value came from, and the reference for injected values', () => {
    const { sources } = run();
    expect(sources['timeout']?.source).toEqual({ kind: 'file', file: '/p/limitful.toml', line: 3 });
    expect(sources['sync.lan.url']).toEqual({
      source: { kind: 'file', file: '/p/limitful.toml', line: 8 },
      reference: '${LAN_REDIS_URL}',
    });
    expect(sources['rate-controller.groups.video.retry-id']?.source).toMatchObject({ line: 33 });
    expect(sources['rate-controller.rate']?.source).toMatchObject({ line: 25 });
  });
});

describe('README: defaults', () => {
  const { config, sources } = resolve({});

  it('uses the documented default of every key', () => {
    expect(config.shell).toBe('none');
    expect(config.machine).toBe('test-pc');
    expect(config.timeoutMs).toBeUndefined();
    expect(config.env).toEqual({});
    expect(config.params).toEqual({});
    expect(config.retries).toEqual([]);
    expect(config.syncs).toEqual([]);
    expect(config.profile).toBeUndefined();
    expect(config.rateController).toEqual({
      concurrency: 4,
      keepGoing: false,
      stream: false,
      groups: [],
    });
    expect(config.asyncAccumulator).toEqual({ watch: [], windowMs: 200, max: 1000 });
  });

  it('records the built-in default as the source', () => {
    expect(sources['rate-controller.concurrency']).toEqual({ source: { kind: 'default' } });
    expect(sources['async-accumulator.window']).toEqual({ source: { kind: 'default' } });
    expect(sources['shell']).toEqual({ source: { kind: 'default' } });
  });

  it('defaults the machine to the host name when none is injected', async () => {
    const { hostname } = await import('node:os');
    const { resolveConfig } = await import('../../src/config/resolve.js');
    const { memoryIo } = await import('./helpers.js');
    const resolved = resolveConfig({
      cwd: '/p',
      env: {},
      platform: 'linux',
      io: memoryIo({}),
    });
    expect(resolved.config.machine).toBe(hostname());
  });

  it('defaults a retry entry to one attempt, fixed backoff, and any non-zero exit', () => {
    const { config: withRetry } = resolve({ project: '[[retry]]\nid = "r"' });
    expect(withRetry.retries).toEqual([
      { id: 'r', attempts: 1, attemptsImplicit: true, backoff: 'fixed' },
    ]);
  });

  it('defaults a sync to accurate mode', () => {
    const { config: withSync } = resolve({
      project: '[[sync]]\nid = "s"\nbackend = "redis"\nurl = "redis://h"\nkey = "k"',
    });
    expect(withSync.syncs[0]?.mode).toBe('accurate');
  });
});

describe('README: general keys', () => {
  it('reads timeout, shell, machine, env and params', () => {
    const { config } = resolve({
      project: [
        'timeout = "90s"',
        'shell = "pwsh"',
        'machine = "pc-studio"',
        '[env]',
        'NODE_ENV = "production"',
        '[params]',
        'crf = "23"',
        'out = "encoded"',
      ].join('\n'),
    });
    expect(config.timeoutMs).toBe(90_000);
    expect(config.shell).toBe('pwsh');
    expect(config.machine).toBe('pc-studio');
    expect(config.env).toEqual({ NODE_ENV: 'production' });
    expect(config.params).toEqual({ crf: '23', out: 'encoded' });
  });

  it.each(['none', 'auto', 'bash', 'sh', 'pwsh', 'powershell', 'cmd'])(
    'accepts shell %s',
    (shell) => {
      expect(resolve({ project: `shell = "${shell}"` }).config.shell).toBe(shell);
    },
  );
});

describe('README: [rate-controller] and groups', () => {
  it('reads every documented key, including group params and args', () => {
    const { config } = resolve({
      project: [
        '[params]',
        'crf = "23"',
        '[rate-controller]',
        'concurrency = 3',
        'rate = "5/m"',
        'command = ["ffmpeg", "-i", "{}", "-crf", "{crf}", "out/{name}.mkv"]',
        'keep-going = true',
        'stream = true',
        '[rate-controller.groups.video]',
        'match = ["**/*.mov"]',
        'concurrency = 2',
        'params = { crf = "18" }',
        'args = ["-preset", "slow"]',
        '[rate-controller.groups.image]',
        'match = ["**/*.jpg"]',
        'concurrency = 6',
      ].join('\n'),
    });
    expect(config.rateController).toEqual({
      concurrency: 3,
      rate: { count: 5, unit: 'm' },
      command: ['ffmpeg', '-i', '{}', '-crf', '{crf}', 'out/{name}.mkv'],
      keepGoing: true,
      stream: true,
      groups: [
        {
          name: 'video',
          match: ['**/*.mov'],
          concurrency: 2,
          params: { crf: '18' },
          args: ['-preset', 'slow'],
        },
        { name: 'image', match: ['**/*.jpg'], concurrency: 6, params: {}, args: [] },
      ],
    });
    expect(config.params).toEqual({ crf: '23' });
  });
});

describe('README: [async-accumulator]', () => {
  it('reads every documented key, and window = "off"', () => {
    const { config } = resolve({
      project: [
        '[async-accumulator]',
        'watch = ["a/**", "b/**"]',
        'window = "off"',
        'max = 50',
        'command = ["./import", "{files}"]',
        'retry-id = "r"',
        'sync-id = "s"',
        '[[retry]]',
        'id = "r"',
        '[[sync]]',
        'id = "s"',
        'backend = "redis"',
        'url = "redis://h"',
        'key = "k"',
      ].join('\n'),
    });
    expect(config.asyncAccumulator).toEqual({
      watch: ['a/**', 'b/**'],
      windowMs: 'off',
      max: 50,
      command: ['./import', '{files}'],
      retryId: 'r',
      syncId: 's',
    });
  });
});

describe('README: [[retry]] and [[sync]]', () => {
  it('reads every retry key', () => {
    const { config } = resolve({
      project: [
        '[[retry]]',
        'id = "patient"',
        'attempts = 5',
        'delay = "1s"',
        'backoff = "exponential"',
        'max-delay = "8s"',
        'retry-on = [1, 75]',
      ].join('\n'),
    });
    expect(config.retries).toEqual([
      {
        id: 'patient',
        attempts: 5,
        delayMs: 1000,
        backoff: 'exponential',
        maxDelayMs: 8000,
        retryOn: [1, 75],
      },
    ]);
  });

  it('reads two syncs, one loose, both used', () => {
    const { config, warnings } = resolve({
      project: [
        '[[sync]]',
        'id = "lan"',
        'backend = "redis"',
        'url = "${LAN_REDIS_URL}"',
        'key = "team/nightly"',
        'mode = "loose"',
        '[[sync]]',
        'id = "cloud"',
        'backend = "redis"',
        'url = "${CLOUD_REDIS_URL}"',
        'key = "acme/deploy-lock"',
        '[rate-controller]',
        'sync-id = "lan"',
        '[async-accumulator]',
        'sync-id = "cloud"',
      ].join('\n'),
      env: { LAN_REDIS_URL: 'redis://lan', CLOUD_REDIS_URL: 'redis://cloud' },
    });
    expect(config.syncs.map((s) => [s.id, s.mode, s.url])).toEqual([
      ['lan', 'loose', 'redis://lan'],
      ['cloud', 'accurate', 'redis://cloud'],
    ]);
    expect(warnings).toEqual([]);
  });
});

describe('README: profiles', () => {
  const PROFILES = [
    '[[retry]]',
    'id = "patient"',
    'attempts = 4',
    'delay = "2s"',
    '[rate-controller]',
    'concurrency = 8',
    '',
    '[profiles.ci.rate-controller]',
    'concurrency = 2',
    '',
    '[[profiles.ci.retry]]',
    'id       = "patient"',
    'attempts = 2',
    '',
    '[profiles.web.rate-controller]',
    'command = ["curl", "-fsS", "{}"]',
    '',
    '[profiles.win]',
    'extends = "ci"',
    'shell   = "pwsh"',
  ].join('\n');

  it('applies a profile over the top-level tables, merging entries by id', () => {
    const { config } = resolve({ project: PROFILES, profile: 'ci' });
    expect(config.profile).toBe('ci');
    expect(config.rateController.concurrency).toBe(2);
    expect(config.retries).toEqual([
      { id: 'patient', attempts: 2, delayMs: 2000, backoff: 'fixed' },
    ]);
  });

  it('merges single tables key by key', () => {
    const { config } = resolve({ project: PROFILES, profile: 'web' });
    expect(config.rateController.concurrency).toBe(8);
    expect(config.rateController.command).toEqual(['curl', '-fsS', '{}']);
  });

  it('inherits everything from the extended profile, then overrides', () => {
    const { config } = resolve({ project: PROFILES, profile: 'win' });
    expect(config.shell).toBe('pwsh');
    expect(config.rateController.concurrency).toBe(2);
    expect(config.retries[0]?.attempts).toBe(2);
  });

  it('leaves everything alone without a profile', () => {
    const { config } = resolve({ project: PROFILES });
    expect(config.rateController.concurrency).toBe(8);
    expect(config.retries[0]?.attempts).toBe(4);
  });

  it('selects a profile with LIMITFUL_PROFILE, and the argument wins', () => {
    expect(
      resolve({ project: PROFILES, env: { LIMITFUL_PROFILE: 'ci' } }).config.rateController
        .concurrency,
    ).toBe(2);
    const both = resolve({ project: PROFILES, env: { LIMITFUL_PROFILE: 'ci' }, profile: 'web' });
    expect(both.config.profile).toBe('web');
    expect(both.config.rateController.concurrency).toBe(8);
  });

  it('records how the profile was chosen', () => {
    expect(resolve({ project: PROFILES, profile: 'ci' }).sources['profile']?.source).toEqual({
      kind: 'flag',
    });
    expect(
      resolve({ project: PROFILES, env: { LIMITFUL_PROFILE: 'ci' } }).sources['profile']?.source,
    ).toEqual({ kind: 'env', variable: 'LIMITFUL_PROFILE' });
  });
});

describe('README: params', () => {
  it('merges a profile over the top-level params, key by key', () => {
    const text = [
      '[params]',
      'crf = "23"',
      'out = "encoded"',
      '[profiles.hq.params]',
      'crf = "18"',
    ].join('\n');
    expect(resolve({ project: text, profile: 'hq' }).config.params).toEqual({
      crf: '18',
      out: 'encoded',
    });
    expect(resolve({ project: text }).config.params).toEqual({ crf: '23', out: 'encoded' });
  });
});

describe('README: environment injection examples', () => {
  const EXAMPLE = [
    'env-file = ".env"',
    '',
    '[env]',
    'NODE_ENV = "production"',
    'API_TOKEN = "${API_TOKEN}"',
    '',
    '[profiles.api.env]',
    'API_BASE = "${API_BASE:-https://api.example.com}"',
  ].join('\n');

  it('passes a variable through explicitly and keeps literals', () => {
    const { config } = resolve({
      project: EXAMPLE,
      files: { '/p/.env': 'API_TOKEN=from-file\nEXTRA=1\n' },
    });
    // EXTRA is in the env-file only: it is for injection, not for spawned commands.
    expect(config.env).toEqual({ API_TOKEN: 'from-file', NODE_ENV: 'production' });
  });

  it('lets the real environment win over the env-file', () => {
    const { config } = resolve({
      project: EXAMPLE,
      env: { API_TOKEN: 'from-env' },
      files: { '/p/.env': 'API_TOKEN=from-file\n' },
    });
    expect(config.env['API_TOKEN']).toBe('from-env');
  });

  it('uses the fallback in a profile', () => {
    const { config } = resolve({
      project: EXAMPLE,
      profile: 'api',
      files: { '/p/.env': 'API_TOKEN=t\n' },
    });
    expect(config.env['API_BASE']).toBe('https://api.example.com');
    const overridden = resolve({
      project: EXAMPLE,
      profile: 'api',
      env: { API_BASE: 'http://localhost' },
      files: { '/p/.env': 'API_TOKEN=t\n' },
    });
    expect(overridden.config.env['API_BASE']).toBe('http://localhost');
  });
});
