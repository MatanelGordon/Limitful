// README "Precedence": flags > environment > profile > project file > per-user file > defaults.

import { describe, expect, it } from 'vitest';
import { resolve, resolveError, PROJECT, USER } from './helpers.js';

describe('precedence across all six layers: a scalar key', () => {
  const user = '[rate-controller]\nconcurrency = 2';
  const project =
    '[rate-controller]\nconcurrency = 3\n[profiles.ci.rate-controller]\nconcurrency = 5';
  const env = { LIMITFUL_RATE_CONTROLLER_CONCURRENCY: '6' };
  const overrides = { 'rate-controller': { concurrency: 7 } };

  it.each([
    ['built-in default', {}, 4, { kind: 'default' }],
    ['per-user file', { user }, 2, { kind: 'file', file: USER, line: 2 }],
    [
      'project file over the user file',
      { user, project: project.split('\n').slice(0, 2).join('\n') },
      3,
      { kind: 'file', file: PROJECT, line: 2 },
    ],
    [
      'profile over the project file',
      { user, project, profile: 'ci' },
      5,
      { kind: 'file', file: PROJECT, line: 4 },
    ],
    [
      'environment over the profile',
      { user, project, profile: 'ci', env },
      6,
      { kind: 'env', variable: 'LIMITFUL_RATE_CONTROLLER_CONCURRENCY' },
    ],
    [
      'flags over everything',
      { user, project, profile: 'ci', env, overrides },
      7,
      { kind: 'flag' },
    ],
  ])('%s', (_name, scenario, expected, source) => {
    const { config, sources } = resolve(scenario);
    expect(config.rateController.concurrency).toBe(expected);
    expect(sources['rate-controller.concurrency']?.source).toEqual(source);
  });

  it('does not let a lower layer hide a key a higher layer leaves alone', () => {
    const { config } = resolve({
      user: '[rate-controller]\nconcurrency = 2\nrate = "5/s"',
      project: '[rate-controller]\nconcurrency = 3',
      env: { LIMITFUL_RATE_CONTROLLER_KEEP_GOING: 'true' },
      overrides: { 'rate-controller': { stream: true } },
    });
    expect(config.rateController).toMatchObject({
      concurrency: 3,
      rate: { count: 5, unit: 's' },
      keepGoing: true,
      stream: true,
    });
  });
});

describe('precedence across all six layers: a retry entry by id', () => {
  const user = `[[retry]]\nid = "patient"\nattempts = 1\ndelay = "1s"`;
  const project =
    '[[retry]]\nid = "patient"\nattempts = 2\n[[profiles.ci.retry]]\nid = "patient"\nattempts = 3';
  const env = { LIMITFUL_RETRY_PATIENT_ATTEMPTS: '4' };
  const overrides = { retry: [{ id: 'patient', attempts: 5 }] };

  it.each([
    ['per-user', { user }, 1],
    ['project', { user, project }, 2],
    ['profile', { user, project, profile: 'ci' }, 3],
    ['environment', { user, project, profile: 'ci', env }, 4],
    ['flags', { user, project, profile: 'ci', env, overrides }, 5],
  ])('%s', (_name, scenario, attempts) => {
    const { config } = resolve(scenario);
    expect(config.retries).toHaveLength(1);
    expect(config.retries[0]).toMatchObject({ id: 'patient', attempts, delayMs: 1000 });
  });

  it('adds a new id from a higher layer and keeps first-seen order', () => {
    const { config } = resolve({
      user: '[[retry]]\nid = "a"',
      project: '[[retry]]\nid = "b"\n[[retry]]\nid = "a"\nattempts = 2',
    });
    expect(config.retries.map((r) => [r.id, r.attempts])).toEqual([
      ['a', 2],
      ['b', 1],
    ]);
  });

  it('merges entries of a sync by id across layers, overriding single keys', () => {
    const base =
      '[[sync]]\nid = "lan"\nbackend = "redis"\nurl = "redis://base"\nkey = "base-key"\n';
    const { config } = resolve({
      project: `${base}[[profiles.ci.sync]]\nid = "lan"\nkey = "ci-key"\n[rate-controller]\nsync-id = "lan"`,
      profile: 'ci',
    });
    expect(config.syncs).toEqual([
      { id: 'lan', backend: 'redis', url: 'redis://base', key: 'ci-key', mode: 'accurate' },
    ]);
  });
});

describe('precedence across all six layers: a param', () => {
  const user = '[params]\ncrf = "1"';
  const project = '[params]\ncrf = "2"\n[profiles.hq.params]\ncrf = "3"';

  it.each([
    ['per-user file', { user }, '1'],
    ['project file', { user, project }, '2'],
    ['profile', { user, project, profile: 'hq' }, '3'],
    ['environment', { user, project, profile: 'hq', env: { LIMITFUL_PARAM_CRF: '4' } }, '4'],
  ])('%s', (_name, scenario, expected) => {
    expect(resolve(scenario).config.params['crf']).toBe(expected);
  });

  it('records the environment variable as the source of an env param', () => {
    const { sources } = resolve({ user, project, env: { LIMITFUL_PARAM_CRF: '4' } });
    expect(sources['params.crf']?.source).toEqual({ kind: 'env', variable: 'LIMITFUL_PARAM_CRF' });
  });

  it('keeps the spelling of a param known from a file', () => {
    const { config } = resolve({
      project: '[params]\noutDir = "a"',
      env: { LIMITFUL_PARAM_OUTDIR: 'b' },
    });
    expect(config.params).toEqual({ outDir: 'b' });
    expect(config.envParams).toEqual({ outDir: 'b' });
  });

  it('lowercases a param known only from the environment', () => {
    expect(resolve({ env: { LIMITFUL_PARAM_QUALITY: 'high' } }).config.params).toEqual({
      quality: 'high',
    });
  });

  it('rejects a reserved name from the environment', () => {
    const error = resolveError({ env: { LIMITFUL_PARAM_NAME: 'x' } });
    expect(error.detail).toContain('"name" is reserved');
    expect(error.variable).toBe('LIMITFUL_PARAM_NAME');
  });
});

describe('the per-user file', () => {
  it('sits under the project file and is used alone when there is no project file', () => {
    expect(resolve({ user: 'machine = "from-user"' }).config.machine).toBe('from-user');
    expect(
      resolve({ user: 'machine = "from-user"', project: 'machine = "from-project"' }).config
        .machine,
    ).toBe('from-project');
  });

  it('shares its profiles with the project file; the project wins on a name clash', () => {
    const user = '[profiles.ci]\nshell = "sh"\n[profiles.mine]\nshell = "bash"';
    const project = '[profiles.ci]\nmachine = "project-ci"';
    expect(resolve({ user, project, profile: 'mine' }).config.shell).toBe('bash');
    const ci = resolve({ user, project, profile: 'ci' }).config;
    expect(ci.machine).toBe('project-ci');
    expect(ci.shell).toBe('none');
  });

  it('lets a profile from the user file beat top-level keys of the project file', () => {
    const { config } = resolve({
      user: '[profiles.mine]\nmachine = "mine"',
      project: 'machine = "project"',
      profile: 'mine',
    });
    expect(config.machine).toBe('mine');
  });
});

describe('environment variables', () => {
  it.each([
    ['LIMITFUL_TIMEOUT', '45s', (c: ReturnType<typeof resolve>['config']) => c.timeoutMs, 45_000],
    ['LIMITFUL_SHELL', 'bash', (c: ReturnType<typeof resolve>['config']) => c.shell, 'bash'],
    ['LIMITFUL_MACHINE', 'pc', (c: ReturnType<typeof resolve>['config']) => c.machine, 'pc'],
    [
      'LIMITFUL_RATE_CONTROLLER_RATE',
      '3/m',
      (c: ReturnType<typeof resolve>['config']) => c.rateController.rate,
      { count: 3, unit: 'm' },
    ],
    [
      'LIMITFUL_RATE_CONTROLLER_STREAM',
      'TRUE',
      (c: ReturnType<typeof resolve>['config']) => c.rateController.stream,
      true,
    ],
    [
      'LIMITFUL_ASYNC_ACCUMULATOR_WINDOW',
      'off',
      (c: ReturnType<typeof resolve>['config']) => c.asyncAccumulator.windowMs,
      'off',
    ],
    [
      'LIMITFUL_ASYNC_ACCUMULATOR_MAX',
      '7',
      (c: ReturnType<typeof resolve>['config']) => c.asyncAccumulator.max,
      7,
    ],
    [
      'LIMITFUL_ASYNC_ACCUMULATOR_WATCH',
      'a/**, b/**',
      (c: ReturnType<typeof resolve>['config']) => c.asyncAccumulator.watch,
      ['a/**', 'b/**'],
    ],
  ])('%s sets its key', (variable, value, pick, expected) => {
    expect(pick(resolve({ env: { [variable]: value } }).config)).toEqual(expected);
  });

  it('sets a key of an existing retry entry, a group and a sync', () => {
    const { config } = resolve({
      project: [
        '[[retry]]',
        'id = "my-retry"',
        'delay = "1s"',
        '[[retry]]',
        'id = "r2"',
        '[rate-controller.groups.video]',
        'match = ["*.mov"]',
        'concurrency = 2',
        '[[sync]]',
        'id = "lan"',
        'backend = "redis"',
        'url = "redis://file"',
        'key = "k"',
      ].join('\n'),
      env: {
        LIMITFUL_RETRY_MY_RETRY_MAX_DELAY: '1m',
        LIMITFUL_RETRY_MY_RETRY_BACKOFF: 'exponential',
        LIMITFUL_RETRY_MY_RETRY_RETRY_ON: '1, 75',
        LIMITFUL_RATE_CONTROLLER_GROUPS_VIDEO_CONCURRENCY: '5',
        LIMITFUL_SYNC_LAN_URL: 'redis://env',
        LIMITFUL_SYNC_LAN_MODE: 'loose',
      },
    });
    expect(config.retries[0]).toMatchObject({
      id: 'my-retry',
      maxDelayMs: 60_000,
      backoff: 'exponential',
      retryOn: [1, 75],
    });
    expect(config.rateController.groups[0]?.concurrency).toBe(5);
    expect(config.syncs[0]).toMatchObject({ url: 'redis://env', mode: 'loose' });
  });

  it('ignores empty values and unrelated LIMITFUL_ variables', () => {
    const { config } = resolve({
      env: {
        LIMITFUL_RATE_CONTROLLER_CONCURRENCY: '',
        LIMITFUL_INPUT: 'x',
        LIMITFUL_FILES: 'a\nb',
        LIMITFUL_TEST_REDIS_URL: 'redis://x',
        LIMITFUL_BUILD_JOBS: '1',
      },
    });
    expect(config.rateController.concurrency).toBe(4);
  });

  it.each([
    ['LIMITFUL_RATE_CONTROLLER_CONCURRENCY', 'many', 'expected an integer'],
    ['LIMITFUL_RATE_CONTROLLER_KEEP_GOING', 'maybe', 'expected true or false'],
    ['LIMITFUL_TIMEOUT', 'soon', 'invalid duration'],
    ['LIMITFUL_RATE_CONTROLLER_CONCURRENCY', '0', 'at least 1'],
  ])('rejects %s=%s naming the variable', (variable, value, detail) => {
    const error = resolveError({ env: { [variable]: value } });
    expect(error.detail).toContain(detail);
    expect(error.message).toContain(variable);
  });

  describe('open question 8: LIMITFUL_SYNC_<ID>_URL alone creates that sync', () => {
    it('creates a sync from the environment when key is also given', () => {
      const { config, sources } = resolve({
        env: { LIMITFUL_SYNC_LAN_URL: 'redis://env', LIMITFUL_SYNC_LAN_KEY: 'team/nightly' },
      });
      expect(config.syncs).toEqual([
        { id: 'lan', backend: 'redis', url: 'redis://env', key: 'team/nightly', mode: 'accurate' },
      ]);
      expect(sources['sync.lan.url']?.source).toEqual({
        kind: 'env',
        variable: 'LIMITFUL_SYNC_LAN_URL',
      });
    });

    it('still requires key', () => {
      const error = resolveError({ env: { LIMITFUL_SYNC_LAN_URL: 'redis://env' } });
      expect(error.detail).toBe('missing required key `key`');
      expect(error.key).toBe('sync.lan');
      expect(error.message).toContain('LIMITFUL_SYNC_LAN_URL');
    });

    it('can be used by a controller', () => {
      const { config, warnings } = resolve({
        project: '[rate-controller]\nsync-id = "lan"',
        env: { LIMITFUL_SYNC_LAN_URL: 'redis://env', LIMITFUL_SYNC_LAN_KEY: 'k' },
      });
      expect(config.rateController.syncId).toBe('lan');
      expect(warnings).toEqual([]);
    });

    it('lowercases the id and keeps underscores', () => {
      const { config } = resolve({
        env: { LIMITFUL_SYNC_MY_LAN_URL: 'u', LIMITFUL_SYNC_MY_LAN_KEY: 'k' },
      });
      expect(config.syncs[0]?.id).toBe('my_lan');
    });
  });
});

describe('flag overrides', () => {
  it('are checked like the file: unknown keys and types are errors naming the command line', () => {
    const typo = resolveError({ overrides: { 'rate-controller': { concurency: 2 } } });
    expect(typo.message).toContain('command line');
    expect(typo.detail).toContain('did you mean `concurrency`?');
    const wrongType = resolveError({ overrides: { 'rate-controller': { concurrency: '2' } } });
    expect(wrongType.detail).toContain('expected an integer');
    expect(wrongType.key).toBe('rate-controller.concurrency');
  });

  it('are validated like everything else', () => {
    const error = resolveError({ overrides: { 'rate-controller': { concurrency: 0 } } });
    expect(error.detail).toContain('at least 1');
    expect(error.message).toContain('command line');
  });

  it('can set top-level keys and params', () => {
    const { config } = resolve({
      overrides: { timeout: '9s', shell: 'cmd', params: { crf: '12' } },
      project: '[params]\ncrf = "18"',
    });
    expect(config.timeoutMs).toBe(9000);
    expect(config.shell).toBe('cmd');
    expect(config.params).toEqual({ crf: '12' });
  });
});

describe('names that exist on every JavaScript object', () => {
  it('keeps a parameter called __proto__ as an ordinary parameter', () => {
    const { config } = resolve({ project: '[params]\n"__proto__" = "x"\nconstructor = "y"' });
    expect(Object.hasOwn(config.params, '__proto__')).toBe(true);
    expect(Object.getOwnPropertyDescriptor(config.params, '__proto__')?.value).toBe('x');
    expect(config.params['constructor']).toBe('y');
    expect(Object.getPrototypeOf(config.params)).toBe(Object.prototype);
  });

  it('keeps an env entry called __proto__, and a variable called toString', () => {
    const { config } = resolve({ project: '[env]\n"__proto__" = "x"\ntoString = "y"' });
    expect(Object.getOwnPropertyDescriptor(config.env, '__proto__')?.value).toBe('x');
    expect(Object.getOwnPropertyDescriptor(config.env, 'toString')?.value).toBe('y');
  });

  it('keeps LIMITFUL_PARAM___PROTO__ as a parameter rather than changing a prototype', () => {
    const { config } = resolve({ env: { LIMITFUL_PARAM___PROTO__: 'x' } });
    expect(Object.getOwnPropertyDescriptor(config.params, '__proto__')?.value).toBe('x');
    expect(Object.getPrototypeOf(config.params)).toBe(Object.prototype);
  });
});
