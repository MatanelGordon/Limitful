import { describe, expect, it } from 'vitest';
import { PROJECT, resolve, resolveError } from './helpers.js';

const SYNC = '[[sync]]\nid = "lan"\nbackend = "redis"\nurl = "redis://h"\nkey = "k"\n';

function expectError(project: string, detail: RegExp | string, line?: number, key?: string) {
  const error = resolveError({ project });
  expect(error.detail).toMatch(detail);
  expect(error.file).toBe(PROJECT);
  if (line !== undefined) expect(error.line).toBe(line);
  if (key !== undefined) expect(error.key).toBe(key);
  expect(error.message).toContain(`${PROJECT}:`);
}

describe('validation: ranges', () => {
  it('rejects concurrency below 1', () => {
    expectError(
      '[rate-controller]\nconcurrency = 0',
      /at least 1, got 0/,
      2,
      'rate-controller.concurrency',
    );
  });

  it('rejects group concurrency below 1', () => {
    expectError(
      '[rate-controller.groups.a]\nmatch = ["*"]\nconcurrency = -2',
      /at least 1/,
      3,
      'rate-controller.groups.a.concurrency',
    );
  });

  it('rejects attempts below 1', () => {
    expectError('[[retry]]\nid = "r"\nattempts = 0', /at least 1/, 3, 'retry.r.attempts');
  });

  it('rejects max below 1', () => {
    expectError('[async-accumulator]\nmax = 0', /at least 1/, 2, 'async-accumulator.max');
  });

  it('rejects a zero timeout and a zero max-delay', () => {
    expectError('timeout = "0s"', /longer than 0/, 1, 'timeout');
    expectError(
      '[[retry]]\nid="r"\ndelay="1s"\nbackoff="exponential"\nmax-delay = "0s"',
      /longer than 0/,
      5,
    );
  });

  it('rejects max-delay shorter than delay', () => {
    expectError(
      '[[retry]]\nid="r"\ndelay="5s"\nbackoff="exponential"\nmax-delay = "1s"',
      /must not be shorter than `delay`/,
      5,
    );
  });
});

describe('validation: formats', () => {
  it.each(['20', '5d', 'fast', '1.5.2', '-1s'])('rejects the bad duration %j', (value) => {
    expectError(`timeout = "${value}"`, /invalid duration/, 1, 'timeout');
  });

  it('rejects a bad window but accepts "off"', () => {
    expectError('[async-accumulator]\nwindow = "soon"', /invalid duration/, 2);
    expect(
      resolve({ project: '[async-accumulator]\nwindow = "off"' }).config.asyncAccumulator.windowMs,
    ).toBe('off');
  });

  it.each(['20', '20/h', '0/s', 'fast/s', '20/ s', '-1/s', '1.5/s'])(
    'rejects the bad rate %j',
    (value) => {
      expectError(
        `[rate-controller]\nrate = "${value}"`,
        /expected "<n>\/s" or "<n>\/m"/,
        2,
        'rate-controller.rate',
      );
    },
  );

  it.each(['20/s', '1/m', '100/m'])('accepts the rate %s', (value) => {
    expect(
      resolve({ project: `[rate-controller]\nrate = "${value}"` }).config.rateController.rate,
    ).toBeDefined();
  });

  it('rejects an unknown shell', () => {
    expectError(
      'shell = "zsh"',
      /expected one of "none", "auto", "bash", "sh", "pwsh", "powershell", "cmd"/,
      1,
      'shell',
    );
  });

  it('rejects an unknown backoff, mode and backend', () => {
    expectError(
      '[[retry]]\nid="r"\nbackoff = "linear"',
      /expected one of "fixed", "exponential"/,
      3,
    );
    expectError(`${SYNC}mode = "sloppy"`, /expected one of "accurate", "loose"/, 6);
    expectError(
      '[[sync]]\nid="s"\nbackend = "postgres"\nurl="u"\nkey="k"',
      /expected one of "redis"/,
      3,
    );
  });

  it('rejects retry-on that is empty or holds a success code', () => {
    expectError('[[retry]]\nid="r"\nretry-on = []', /must not be empty/, 3);
    expectError('[[retry]]\nid="r"\nretry-on = [0, 1]', /exit code 0 is not a failure/, 3);
  });

  it('rejects an empty command', () => {
    expectError('[rate-controller]\ncommand = []', /non-empty array/, 2);
    expectError('[async-accumulator]\ncommand = [""]', /non-empty array/, 2);
  });

  it('rejects empty globs', () => {
    expectError('[async-accumulator]\nwatch = [""]', /must not be empty/, 2);
    expectError(
      '[rate-controller.groups.a]\nconcurrency = 1\nmatch = [""]',
      /must not be empty/,
      3,
    );
  });

  it('rejects an empty machine, url and key', () => {
    expectError('machine = ""', /must not be empty/, 1);
    expectError(SYNC.replace('redis://h', ''), /must not be empty/, 4);
    expectError(SYNC.replace('"k"', '"  "'), /must not be empty/, 5);
  });
});

describe('validation: backoff = "exponential" needs delay (recorded choice)', () => {
  it('fails at the backoff key', () => {
    expectError(
      '[[retry]]\nid = "r"\nbackoff = "exponential"',
      /backoff "exponential" needs a `delay`/,
      3,
      'retry.r.backoff',
    );
  });

  it('is satisfied by a delay from another layer', () => {
    const { config } = resolve({
      user: '[[retry]]\nid = "r"\ndelay = "1s"',
      project: '[[retry]]\nid = "r"\nbackoff = "exponential"',
    });
    expect(config.retries[0]).toMatchObject({ delayMs: 1000, backoff: 'exponential' });
  });

  it('warns that max-delay does nothing with fixed backoff', () => {
    const { warnings } = resolve({ project: '[[retry]]\nid="r"\ndelay="1s"\nmax-delay = "5s"' });
    expect(warnings).toHaveLength(1);
    expect(warnings[0]?.message).toContain('max-delay');
    expect(warnings[0]?.line).toBe(4);
  });
});

describe('validation: references', () => {
  it('rejects a retry-id that points nowhere, listing the known ids', () => {
    expectError(
      '[[retry]]\nid = "quick"\n[rate-controller]\nretry-id = "patient"',
      /"patient" matches no \[\[retry\]\] entry \(known: "quick"\)/,
      4,
      'rate-controller.retry-id',
    );
  });

  it('says so when nothing is defined at all', () => {
    expectError('[async-accumulator]\nretry-id = "x"', /no \[\[retry\]\] entry is defined/, 2);
    expectError('[rate-controller]\nsync-id = "x"', /no \[\[sync\]\] entry is defined/, 2);
  });

  it('rejects a sync-id that points nowhere', () => {
    expectError(
      `${SYNC}[async-accumulator]\nsync-id = "cloud"`,
      /"cloud" matches no \[\[sync\]\] entry \(known: "lan"\)/,
      7,
      'async-accumulator.sync-id',
    );
  });

  it('rejects a group retry-id that points nowhere', () => {
    expectError(
      '[rate-controller.groups.a]\nconcurrency = 1\nmatch = ["*"]\nretry-id = "nope"',
      /"nope" matches no \[\[retry\]\] entry/,
      4,
      'rate-controller.groups.a.retry-id',
    );
  });

  it('rejects a default-group that names no group', () => {
    expectError(
      '[rate-controller]\ndefault-group = "other"\n[rate-controller.groups.a]\nconcurrency = 1\nmatch = ["*"]',
      /"other" matches no group \(known: "a"\)/,
      2,
      'rate-controller.default-group',
    );
    expectError('[rate-controller]\ndefault-group = "x"', /no groups are defined/, 2);
  });
});

describe('validation: entries and groups', () => {
  it('rejects a [[sync]] without an id', () => {
    const error = resolveError({
      project: '[[sync]]\nbackend = "redis"\nurl = "redis://h"\nkey = "k"',
    });
    expect(error.detail).toContain('needs an `id`');
    expect(error.line).toBe(1);
  });

  it.each(['backend', 'url', 'key'])('rejects a sync without %s', (missing) => {
    const lines = ['[[sync]]', 'id = "lan"', 'backend = "redis"', 'url = "u"', 'key = "k"'].filter(
      (line) => !line.startsWith(missing),
    );
    const error = resolveError({ project: lines.join('\n') });
    expect(error.detail).toBe(`missing required key \`${missing}\``);
    expect(error.key).toBe('sync.lan');
    expect(error.line).toBe(1);
  });

  it('rejects duplicate ids in one file, but not across layers', () => {
    const error = resolveError({ project: '[[retry]]\nid = "a"\n[[retry]]\nid = "a"' });
    expect(error.detail).toContain('duplicate id "a"');
    expect(
      resolve({ user: '[[retry]]\nid = "a"', project: '[[retry]]\nid = "a"' }).config.retries,
    ).toHaveLength(1);
  });

  it('rejects an id or group name that cannot appear in an environment variable name', () => {
    expect(resolveError({ project: '[[retry]]\nid = "a b"' }).detail).toContain('invalid id');
    expect(resolveError({ project: '[[retry]]\nid = "#x"' }).detail).toContain('invalid id');
    expect(
      resolveError({ project: '[rate-controller.groups."a.b"]\nconcurrency = 1' }).detail,
    ).toContain('invalid name');
  });

  it('rejects a group without concurrency', () => {
    expectError(
      '[rate-controller.groups.video]\nmatch = ["*.mov"]',
      /missing required key `concurrency`/,
      1,
      'rate-controller.groups.video',
    );
  });

  it('rejects a group with no globs unless it is the default group', () => {
    expectError(
      '[rate-controller.groups.other]\nconcurrency = 2',
      /no `match` globs/,
      1,
      'rate-controller.groups.other',
    );
    expectError(
      '[rate-controller.groups.other]\nconcurrency = 2\nmatch = []',
      /no `match` globs/,
      1,
    );
    const { config } = resolve({
      project:
        '[rate-controller]\ndefault-group = "other"\n[rate-controller.groups.other]\nconcurrency = 2',
    });
    expect(config.rateController.groups[0]).toMatchObject({ name: 'other', match: [] });
  });

  it.each(['name', '1', '5', '9'])('rejects the reserved parameter name %s', (name) => {
    expectError(`[params]\n"${name}" = "x"`, /is reserved/, 2, `params.${name}`);
    expectError(
      `[rate-controller.groups.a]\nconcurrency = 1\nmatch = ["*"]\nparams = { "${name}" = "x" }`,
      /is reserved/,
      4,
    );
  });

  it('accepts parameter names that only look like reserved ones', () => {
    const { config } = resolve({ project: '[params]\nnames = "a"\n"10" = "b"\nfile = "c"' });
    expect(config.params).toEqual({ names: 'a', '10': 'b', file: 'c' });
  });

  it('rejects an env name with an equals sign', () => {
    expectError('[env]\n"A=B" = "x"', /must not be empty or contain "="/, 2);
  });
});

describe('validation: warnings', () => {
  it('warns about a sync nothing uses, at its location', () => {
    const { warnings } = resolve({ project: `\n${SYNC}` });
    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toMatchObject({ file: PROJECT, line: 2 });
    expect(warnings[0]?.message).toContain('sync "lan" is not used');
    expect(warnings[0]?.message).toContain('may be used by a profile');
  });

  it('does not warn when either controller uses it', () => {
    expect(resolve({ project: `${SYNC}[rate-controller]\nsync-id = "lan"` }).warnings).toEqual([]);
    expect(resolve({ project: `${SYNC}[async-accumulator]\nsync-id = "lan"` }).warnings).toEqual(
      [],
    );
  });

  it('does not warn about a sync a profile uses, when that profile is selected', () => {
    const text = `${SYNC}[profiles.x.rate-controller]\nsync-id = "lan"`;
    expect(resolve({ project: text }).warnings).toHaveLength(1);
    expect(resolve({ project: text, profile: 'x' }).warnings).toEqual([]);
  });
});

describe('validation: profiles', () => {
  it('rejects an unknown profile and lists the available ones', () => {
    const error = resolveError({
      project: '[profiles.ci]\nshell = "sh"\n[profiles.web]\nshell = "sh"',
      profile: 'nope',
    });
    expect(error.detail).toBe('unknown profile "nope" (available: "ci", "web")');
    expect(error.message).toContain('--profile');
  });

  it('points at LIMITFUL_PROFILE when that chose it', () => {
    const error = resolveError({ project: 'shell = "sh"', env: { LIMITFUL_PROFILE: 'nope' } });
    expect(error.message).toContain('LIMITFUL_PROFILE');
    expect(error.detail).toContain('no profiles are defined');
  });

  it('rejects extending an unknown profile', () => {
    const error = resolveError({ project: '[profiles.a]\nextends = "b"', profile: 'a' });
    expect(error.detail).toContain('profile "a" extends unknown profile "b"');
    expect(error.line).toBe(2);
  });

  it('prints the chain of a cycle', () => {
    const text = [
      '[profiles.a]',
      'extends = "b"',
      '[profiles.b]',
      'extends = "c"',
      '[profiles.c]',
      'extends = "a"',
    ].join('\n');
    const error = resolveError({ project: text, profile: 'a' });
    expect(error.detail).toBe('profiles extend each other in a cycle: a -> b -> c -> a');
    expect(resolveError({ project: '[profiles.a]\nextends = "a"', profile: 'a' }).detail).toContain(
      'a -> a',
    );
  });

  it('follows a long extends chain, base first', () => {
    const text = [
      '[profiles.a]',
      'shell = "sh"',
      'machine = "from-a"',
      '[profiles.b]',
      'extends = "a"',
      'machine = "from-b"',
      '[profiles.c]',
      'extends = "b"',
    ].join('\n');
    const { config } = resolve({ project: text, profile: 'c' });
    expect(config.shell).toBe('sh');
    expect(config.machine).toBe('from-b');
  });

  it('still checks keys of profiles that are not selected', () => {
    const error = resolveError({ project: '[profiles.ci]\nshel = "sh"' });
    expect(error.detail).toContain('unknown key `shel`');
  });

  it('does not expand or validate values of profiles that are not selected', () => {
    const { config } = resolve({
      project: '[profiles.bad]\ntimeout = "${MISSING}"\n[rate-controller]\nconcurrency = 2',
    });
    expect(config.rateController.concurrency).toBe(2);
  });
});

describe('anonymous [[retry]] entries of a file and its profile', () => {
  it('stay two entries, as the README describes (entries without an id cannot merge)', () => {
    const { config } = resolve({
      project: '[[retry]]\nattempts = 2\n[[profiles.ci.retry]]\ndelay = "1s"',
      profile: 'ci',
    });
    expect(config.retries).toHaveLength(2);
    expect(config.retries.map((retry) => retry.attempts)).toEqual([2, 1]);
    expect(config.retries[1]?.delayMs).toBe(1000);
  });
});

describe('an unused [[sync]] never fails loading because of an unset variable', () => {
  const CLOUD = '[[sync]]\nid = "cloud"\nbackend = "redis"\nurl = "${CLOUD}"\nkey = "k"';

  it('loads, with the unused-sync warning and a note about the variable', () => {
    const { config, warnings } = resolve({ project: `\n${CLOUD}` });
    expect(config.syncs.map((sync) => sync.id)).toEqual(['cloud']);
    expect(warnings.map((warning) => warning.message).join('\n')).toContain(
      'sync "cloud" is not used',
    );
    expect(warnings.map((warning) => warning.message).join('\n')).toContain('CLOUD');
    expect(warnings.every((warning) => warning.line !== undefined)).toBe(true);
  });

  it('expands an unused sync when its variables are set', () => {
    const { config } = resolve({ project: CLOUD, env: { CLOUD: 'redis://cloud' } });
    expect(config.syncs[0]?.url).toBe('redis://cloud');
  });

  it('still fails when a rate-controller attaches it, naming the variable', () => {
    const error = resolveError({ project: `${CLOUD}\n[rate-controller]\nsync-id = "cloud"` });
    expect(error.detail).toBe('environment variable CLOUD is not set');
    expect(error.key).toBe('sync.cloud.url');
    expect(error.line).toBe(4);
  });

  it('still fails when an async-accumulator attaches it', () => {
    const error = resolveError({ project: `${CLOUD}\n[async-accumulator]\nsync-id = "cloud"` });
    expect(error.detail).toContain('CLOUD');
  });

  it('does not let an unused sync hide an unset variable in a used one', () => {
    const lan = '[[sync]]\nid = "lan"\nbackend = "redis"\nurl = "${LAN}"\nkey = "k"';
    const error = resolveError({ project: `${lan}\n${CLOUD}\n[rate-controller]\nsync-id = "lan"` });
    expect(error.detail).toContain('LAN');
  });
});

describe('environment variables that name something that does not exist', () => {
  it('warns about a retry entry that is not defined', () => {
    const { warnings } = resolve({
      project: '[[retry]]\nid = "patient"',
      env: { LIMITFUL_RETRY_PATEINT_ATTEMPTS: '3', LIMITFUL_RETRY_PATIENT_ATTEMPTS: '2' },
    });
    expect(warnings).toHaveLength(1);
    expect(warnings[0]?.message).toContain('LIMITFUL_RETRY_PATEINT_ATTEMPTS');
    expect(warnings[0]?.message).toContain('PATEINT');
  });

  it('warns about a group that is not defined', () => {
    const { warnings } = resolve({
      project: '[rate-controller.groups.video]\nmatch = ["*"]\nconcurrency = 1',
      env: {
        LIMITFUL_RATE_CONTROLLER_GROUPS_VIDO_CONCURRENCY: '3',
        LIMITFUL_RATE_CONTROLLER_GROUPS_VIDEO_CONCURRENCY: '2',
      },
    });
    expect(warnings).toHaveLength(1);
    expect(warnings[0]?.message).toContain('LIMITFUL_RATE_CONTROLLER_GROUPS_VIDO_CONCURRENCY');
  });

  it('does not warn for a multi-word key of an existing entry, or for an empty value', () => {
    const { warnings } = resolve({
      project: '[[retry]]\nid = "a"\ndelay = "1s"\nbackoff = "exponential"',
      env: { LIMITFUL_RETRY_A_MAX_DELAY: '2s', LIMITFUL_RETRY_B_ATTEMPTS: '' },
    });
    expect(warnings).toEqual([]);
  });
});
