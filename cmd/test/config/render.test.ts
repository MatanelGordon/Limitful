// `limitful config`: resolved values plus where each one came from; never a secret.

import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { renderConfig } from '../../src/config/index.js';
import { resolve, type Scenario } from './helpers.js';

const BIG_EXAMPLE = readFileSync(
  new URL('../fixtures/config/readme.toml', import.meta.url),
  'utf8',
);

const SCENARIO: Scenario = {
  project: `${BIG_EXAMPLE}\n[env]\nNODE_ENV = "production"\nAPI_TOKEN = "\${API_TOKEN}"\n[params]\ncrf = "23"\n`,
  files: { '/p/.env': 'LAN_REDIS_URL=redis://:secret@10.0.0.5:6379/0\nSECRET=hunter2\n' },
  env: {
    API_TOKEN: 'tok-123',
    LIMITFUL_PARAM_OUT: 'sekret-out',
    LIMITFUL_RATE_CONTROLLER_CONCURRENCY: '9',
  },
};

function render(scenario: Scenario): string {
  const { config, sources } = resolve(scenario);
  return renderConfig(config, sources);
}

describe('renderConfig', () => {
  it('prints every value with its source, in a fixed order', () => {
    expect(render(SCENARIO)).toBe(
      [
        'profile: (none)  (default)',
        'timeout: "20m"  (/p/limitful.toml:3)',
        'shell: "none"  (default)',
        'machine: "test-pc"  (default)',
        'env-file: ["/p/.env"]  (/p/limitful.toml:2)',
        'env:',
        '  API_TOKEN: ${API_TOKEN}  (/p/limitful.toml:49)',
        '  LAN_REDIS_URL: <hidden>  (env-file /p/.env:1)',
        '  NODE_ENV: <hidden>  (/p/limitful.toml:48)',
        '  SECRET: <hidden>  (env-file /p/.env:2)',
        'params:',
        '  crf: "23"  (/p/limitful.toml:51)',
        '  out: <hidden>  (env LIMITFUL_PARAM_OUT)',
        'rate-controller:',
        '  concurrency: 9  (env LIMITFUL_RATE_CONTROLLER_CONCURRENCY)',
        '  rate: "20/s"  (/p/limitful.toml:25)',
        '  keep-going: false  (default)',
        '  stream: false  (default)',
        '  retry-id: "patient"  (/p/limitful.toml:27)',
        '  sync-id: "lan"  (/p/limitful.toml:26)',
        '  default-group: "other"  (/p/limitful.toml:28)',
        '  groups:',
        '    video:',
        '      match: ["**/*.mov", "**/*.mp4"]  (/p/limitful.toml:31)',
        '      concurrency: 2  (/p/limitful.toml:32)',
        '      retry-id: "quick"  (/p/limitful.toml:33)',
        '    image:',
        '      match: ["**/*.jpg", "**/*.png"]  (/p/limitful.toml:36)',
        '      concurrency: 6  (/p/limitful.toml:37)',
        '    other:',
        '      concurrency: 2  (/p/limitful.toml:40)',
        'async-accumulator:',
        '  watch: ["src/**/*.ts"]  (/p/limitful.toml:43)',
        '  window: "300ms"  (/p/limitful.toml:44)',
        '  max: 1000  (default)',
        '  command: ["tsc", "-p", "."]  (/p/limitful.toml:45)',
        'retry:',
        '  patient:',
        '    attempts: 4  (/p/limitful.toml:14)',
        '    delay: "2s"  (/p/limitful.toml:15)',
        '    backoff: "exponential"  (/p/limitful.toml:16)',
        '    max-delay: "1m"  (/p/limitful.toml:17)',
        '  quick:',
        '    attempts: 2  (/p/limitful.toml:21)',
        '    backoff: "fixed"  (default)',
        'sync:',
        '  lan:',
        '    backend: "redis"  (/p/limitful.toml:7)',
        '    url: <hidden>  (/p/limitful.toml:8)',
        '    key: "team/nightly"  (/p/limitful.toml:9)',
        '    mode: "accurate"  (/p/limitful.toml:10)',
        '',
      ].join('\n'),
    );
  });

  it('never prints a secret', () => {
    const text = render(SCENARIO);
    for (const secret of ['redis://:secret', 'hunter2', 'tok-123', 'sekret-out', 'production']) {
      expect(text).not.toContain(secret);
    }
    expect(text).toContain('url: <hidden>');
  });

  it('never prints a sync url, even one that came from the environment or a flag', () => {
    const fromEnv = render({
      env: { LIMITFUL_SYNC_LAN_URL: 'redis://user:pw@h', LIMITFUL_SYNC_LAN_KEY: 'k' },
    });
    expect(fromEnv).not.toContain('pw@h');
    expect(fromEnv).toContain('url: <hidden>  (env LIMITFUL_SYNC_LAN_URL)');
    const fromFlag = render({
      overrides: { sync: [{ id: 'x', backend: 'redis', url: 'redis://flag-secret', key: 'k' }] },
    });
    expect(fromFlag).not.toContain('flag-secret');
    expect(fromFlag).toContain('url: <hidden>  (command line)');
  });

  it('shows the reference, not the value, for every injected value', () => {
    const text = render({
      project: 'timeout = "${T}"\n[rate-controller]\ncommand = ["run", "${ARG}"]',
      env: { T: '5s', ARG: 'secret-arg' },
    });
    expect(text).toContain('timeout: ${T}  (/p/limitful.toml:1)');
    expect(text).toContain('command: ["run", "${ARG}"]  (/p/limitful.toml:3)');
    expect(text).not.toContain('secret-arg');
  });

  it('shows the selected profile and where it was chosen', () => {
    const text = render({
      project: '[profiles.ci.rate-controller]\nconcurrency = 2',
      profile: 'ci',
    });
    expect(text.split('\n')[0]).toBe('profile: "ci"  (command line)');
    expect(text).toContain('concurrency: 2  (/p/limitful.toml:2)');
  });

  it('shows flag-sourced values as coming from the command line', () => {
    const text = render({ overrides: { 'rate-controller': { concurrency: 3 } } });
    expect(text).toContain('concurrency: 3  (command line)');
  });

  it('names anonymous retry entries by position', () => {
    const text = render({ project: '[[retry]]\nattempts = 3' });
    expect(text).toContain('  #1:\n    attempts: 3  (/p/limitful.toml:2)');
  });

  it('prints group params and args', () => {
    const text = render({
      project:
        '[rate-controller.groups.v]\nconcurrency = 1\nmatch = ["*"]\nparams = { crf = "18" }\nargs = ["-x"]',
    });
    expect(text).toContain('      params:\n        crf: "18"  (/p/limitful.toml:4)');
    expect(text).toContain('      args: ["-x"]  (/p/limitful.toml:5)');
  });

  it('is deterministic: the same input renders the same text, whatever the variable order', () => {
    const a = render({ ...SCENARIO, env: { ...SCENARIO.env, A_X: '1', B_X: '2' } });
    const b = render({ ...SCENARIO, env: { B_X: '2', ...SCENARIO.env, A_X: '1' } });
    expect(a).toBe(b);
    expect(render(SCENARIO)).toBe(render(SCENARIO));
  });

  it('lists env and params alphabetically', () => {
    const text = render({ project: '[params]\nz = "1"\na = "2"\n[env]\nZ = "1"\nA = "2"' });
    expect(text.indexOf('  a:')).toBeLessThan(text.indexOf('  z:'));
    expect(text.indexOf('  A:')).toBeLessThan(text.indexOf('  Z:'));
  });
});
