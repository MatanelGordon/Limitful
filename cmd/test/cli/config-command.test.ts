// `limitful config`: the resolved configuration, with where each value came from.

import { describe, expect, it } from 'vitest';
import { main } from '../../src/cli.js';
import { captureIo, makeProject } from './io.js';

const TOML = `
timeout = "20m"

[rate-controller]
concurrency = 3
rate = "5/s"
sync-id = "lan"

[[sync]]
id = "lan"
backend = "redis"
url = "\${LAN_URL}"
key = "team/nightly"

[profiles.ci.rate-controller]
concurrency = 2
`;

async function run(argv: string[], toml = TOML, env: Record<string, string> = {}) {
  const project = makeProject(toml);
  const captured = captureIo({
    cwd: project.dir,
    env: { ...project.env, LAN_URL: 'redis://:pw@h', ...env },
  });
  const code = await main(argv, captured.io);
  return { code, out: captured.stdout(), err: captured.stderr(), project };
}

describe('limitful config', () => {
  it('prints the resolved configuration and where each value came from, exit 0', async () => {
    const { code, out, err, project } = await run(['config']);
    expect(code).toBe(0);
    expect(err).toBe('');
    expect(out).toContain('concurrency: 3');
    expect(out).toContain('timeout: "20m"');
    expect(out).toContain(project.file);
    expect(out).toContain('(default)');
  });

  it('never prints a secret', async () => {
    const { out } = await run(['config']);
    expect(out).not.toContain('pw@h');
    expect(out).toContain('url: <hidden>');
  });

  it('--profile selects a profile', async () => {
    const { code, out } = await run(['config', '--profile', 'ci']);
    expect(code).toBe(0);
    expect(out).toContain('concurrency: 2');
    expect(out).toContain('profile: "ci"');
  });

  it('accepts the profile before the command', async () => {
    const { out } = await run(['--profile', 'ci', 'config']);
    expect(out).toContain('concurrency: 2');
  });

  it('reads LIMITFUL_PROFILE, and --profile wins over it', async () => {
    const viaEnv = await run(['config'], TOML, { LIMITFUL_PROFILE: 'ci' });
    expect(viaEnv.out).toContain('concurrency: 2');
    const toml = `${TOML}\n[profiles.other.rate-controller]\nconcurrency = 9\n`;
    const both = await run(['config', '--profile', 'other'], toml, { LIMITFUL_PROFILE: 'ci' });
    expect(both.out).toContain('concurrency: 9');
  });

  it('applies the environment layer', async () => {
    const { out } = await run(['config'], TOML, { LIMITFUL_RATE_CONTROLLER_CONCURRENCY: '7' });
    expect(out).toContain('concurrency: 7');
    expect(out).toContain('env LIMITFUL_RATE_CONTROLLER_CONCURRENCY');
  });

  it('prints defaults when there is no file at all', async () => {
    const project = makeProject('');
    const captured = captureIo({ cwd: project.dir, env: project.env });
    expect(await main(['config'], captured.io)).toBe(0);
    expect(captured.stdout()).toContain('concurrency: 4');
  });
});

describe('limitful config errors', () => {
  it('prints file:line and a suggestion, exit 2, and nothing on stdout', async () => {
    const { code, out, err, project } = await run(
      ['config'],
      '[rate-controller]\nconcurency = 3\n',
    );
    expect(code).toBe(2);
    expect(out).toBe('');
    expect(err.startsWith('limitful: ')).toBe(true);
    expect(err).toContain(`${project.file}:2`);
    expect(err).toContain('concurrency');
  });

  it('reports an unknown profile', async () => {
    const { code, err } = await run(['config', '--profile', 'nope']);
    expect(code).toBe(2);
    expect(err).toContain('nope');
  });

  it('reports a missing environment variable by name', async () => {
    const project = makeProject(
      '[[sync]]\nid = "a"\nbackend = "redis"\nurl = "${NOPE_URL}"\nkey = "k"\n[rate-controller]\nsync-id = "a"\n',
    );
    const captured = captureIo({ cwd: project.dir, env: project.env });
    expect(await main(['config'], captured.io)).toBe(2);
    expect(captured.stderr()).toContain('NOPE_URL');
  });

  it('reports a bad toml file with its line', async () => {
    const { code, err } = await run(['config'], '[rate-controller\n');
    expect(code).toBe(2);
    expect(err).toContain('limitful.toml');
  });
});

describe('warnings', () => {
  it('prints each warning once on stderr and still succeeds', async () => {
    const project = makeProject(
      '[[sync]]\nid = "unused"\nbackend = "redis"\nurl = "redis://x"\nkey = "k"\n',
    );
    const captured = captureIo({ cwd: project.dir, env: project.env });
    expect(await main(['config'], captured.io)).toBe(0);
    const lines = captured
      .stderr()
      .split('\n')
      .filter((line) => line.includes('unused'));
    expect(lines).toHaveLength(1);
    expect(lines[0]).toMatch(/^limitful: warning: /);
    expect(captured.stdout()).not.toContain('warning');
  });
});
