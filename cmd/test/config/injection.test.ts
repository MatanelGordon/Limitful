// README "Environment injection" and relative paths.

import { describe, expect, it } from 'vitest';
import { resolveConfig } from '../../src/config/resolve.js';
import { memoryIo, PROJECT, USER, resolve, resolveError } from './helpers.js';

describe('${NAME} injection', () => {
  it('expands string values, array elements and table values', () => {
    const { config } = resolve({
      project: [
        'shell = "${SH}"',
        '[env]',
        'TOKEN = "t-${TOKEN}"',
        '[params]',
        'out = "${OUT}/x"',
        '[rate-controller]',
        'command = ["run", "--dir=${DIR}"]',
        '[rate-controller.groups.a]',
        'concurrency = 1',
        'match = ["${EXT}/**"]',
        'args = ["-x", "${ARG}"]',
        'params = { p = "${P}" }',
        '[async-accumulator]',
        'watch = ["src/${EXT}/**"]',
      ].join('\n'),
      env: { SH: 'bash', TOKEN: 's3', OUT: 'o', DIR: '/d', EXT: 'ts', ARG: 'y', P: 'q' },
    });
    expect(config.shell).toBe('bash');
    expect(config.env).toEqual({ TOKEN: 't-s3' });
    expect(config.params).toEqual({ out: 'o/x' });
    expect(config.rateController.command).toEqual(['run', '--dir=/d']);
    expect(config.rateController.groups[0]).toMatchObject({
      match: ['ts/**'],
      args: ['-x', 'y'],
      params: { p: 'q' },
    });
    expect(config.asyncAccumulator.watch).toEqual(['src/ts/**']);
  });

  it('never expands keys', () => {
    const { config } = resolve({
      project: '[env]\n"${KEY}" = "v"',
      env: { KEY: 'expanded' },
    });
    expect(config.env).toEqual({ '${KEY}': 'v' });
  });

  it('applies ${NAME:-fallback} and $$', () => {
    const { config } = resolve({
      project: '[env]\nA = "${NOPE:-dflt}"\nB = "cost $$5"\nC = "$${NOT_EXPANDED}"',
    });
    expect(config.env).toEqual({ A: 'dflt', B: 'cost $5', C: '${NOT_EXPANDED}' });
  });

  it('expands only once: a value that looks like a reference stays as it is', () => {
    const { config } = resolve({
      project: '[env]\nA = "${X}"',
      env: { X: '${Y}', Y: 'deep' },
    });
    expect(config.env['A']).toBe('${Y}');
  });

  it('fails on a missing variable naming the variable, the key and the line', () => {
    const error = resolveError({
      project:
        'timeout = "1s"\n\n[[sync]]\nid = "lan"\nbackend = "redis"\nkey = "k"\nurl = "${LAN_REDIS_URL}"\n[rate-controller]\nsync-id = "lan"',
    });
    expect(error.detail).toBe('environment variable LAN_REDIS_URL is not set');
    expect(error.key).toBe('sync.lan.url');
    expect(error.file).toBe(PROJECT);
    expect(error.line).toBe(7);
    expect(error.message).toBe(
      `${PROJECT}:7: sync.lan.url: environment variable LAN_REDIS_URL is not set`,
    );
  });

  it('never turns a missing variable into an empty string', () => {
    expect(() => resolve({ project: '[env]\nA = "${NOPE}"' })).toThrow(/NOPE/);
  });

  it('fails with the caller message on ${NAME:?message}', () => {
    const error = resolveError({ project: '[env]\nA = "${TOKEN:?export TOKEN first}"' });
    expect(error.detail).toContain('export TOKEN first');
    expect(error.line).toBe(2);
  });

  it('reports a malformed reference at its line', () => {
    const error = resolveError({ project: '\n[env]\nA = "${OOPS"' });
    expect(error.detail).toContain('unterminated');
    expect(error.line).toBe(3);
  });

  it('points at the right element line for an array value', () => {
    const error = resolveError({
      project: '[rate-controller]\ncommand = [\n  "a",\n  "${NOPE}",\n]',
    });
    expect(error.key).toBe('rate-controller.command');
    expect(error.line).toBe(2);
  });

  it('only expands the winning value: an overridden reference needs no variable', () => {
    const text = '[[sync]]\nid = "lan"\nbackend = "redis"\nurl = "${LAN_REDIS_URL}"\nkey = "k"';
    const { config } = resolve({ project: text, env: { LIMITFUL_SYNC_LAN_URL: 'redis://env' } });
    expect(config.syncs[0]?.url).toBe('redis://env');
  });

  it('keeps the reference in sources instead of the value', () => {
    const { sources } = resolve({
      project: '[env]\nTOKEN = "${TOKEN}"\nPLAIN = "x"\n[rate-controller]\ncommand = ["a", "${B}"]',
      env: { TOKEN: 'secret', B: 'b' },
    });
    expect(sources['env.TOKEN']?.reference).toBe('${TOKEN}');
    expect(sources['env.PLAIN']?.reference).toBeUndefined();
    expect(sources['rate-controller.command']?.reference).toBe('["a", "${B}"]');
  });

  it('looks up variables case-insensitively on Windows only', () => {
    const files = { 'C:\\p\\limitful.toml': '[env]\nA = "${path_x}"' };
    const windows = resolveConfig({
      cwd: 'C:\\p',
      env: { PATH_X: 'win' },
      platform: 'win32',
      machine: 'm',
      io: memoryIo(files),
    });
    expect(windows.config.env['A']).toBe('win');
    expect(() =>
      resolveConfig({
        cwd: 'C:\\p',
        env: { PATH_X: 'win' },
        platform: 'linux',
        machine: 'm',
        io: memoryIo({ '/p/limitful.toml': '[env]\nA = "${path_x}"' }),
        configPath: '/p/limitful.toml',
      }),
    ).toThrow(/path_x/);
  });
});

describe('env-file', () => {
  const USE = (names: string): string =>
    `\n[params]\n${names
      .split(' ')
      .map((n) => `${n.toLowerCase()} = "\${${n}}"`)
      .join('\n')}`;

  it('reads KEY=value files, with comments and quotes, for injection', () => {
    const { config } = resolve({
      project: `env-file = ".env"${USE('A B C')}`,
      files: { '/p/.env': '# c\nA=1\nB="two words"\nC=\'x y\'\n' },
    });
    expect(config.params).toEqual({ a: '1', b: 'two words', c: 'x y' });
    expect(config.envFiles).toEqual(['/p/.env']);
  });

  it('never adds env-file variables to the environment of spawned commands', () => {
    const { config, sources } = resolve({
      project: 'env-file = ".env"\n[env]\nONLY = "table"',
      files: { '/p/.env': 'A=1\nSECRET=hunter2' },
    });
    expect(config.env).toEqual({ ONLY: 'table' });
    expect(Object.keys(sources).filter((k) => k.startsWith('env.'))).toEqual(['env.ONLY']);
  });

  it('lets later files win over earlier ones', () => {
    const { config } = resolve({
      project: `env-file = [".env", ".env.local"]${USE('A B C')}`,
      files: { '/p/.env': 'A=1\nB=1', '/p/.env.local': 'B=2\nC=3' },
    });
    expect(config.params).toEqual({ a: '1', b: '2', c: '3' });
  });

  it('lets the real environment win over file values', () => {
    const { config } = resolve({
      project: `env-file = ".env"${USE('URL')}`,
      env: { URL: 'real' },
      files: { '/p/.env': 'URL=from-file\nOTHER=1' },
    });
    expect(config.params['url']).toBe('real');
    expect(config.env).toEqual({});
  });

  it('makes file values available to injection into [env] without copying the rest', () => {
    const { config } = resolve({
      project: 'env-file = ".env"\n[env]\nA = "${URL}"',
      files: { '/p/.env': 'URL=from-file\nOTHER=1' },
    });
    expect(config.env).toEqual({ A: 'from-file' });
  });

  it('can use real variables in the path', () => {
    const { config } = resolve({
      project: `env-file = "\${DIR}/x.env"${USE('A')}`,
      env: { DIR: '/elsewhere' },
      files: { '/elsewhere/x.env': 'A=1' },
    });
    expect(config.params).toEqual({ a: '1' });
  });

  it('fails when a file is missing, at the env-file line', () => {
    const error = resolveError({ project: '\nenv-file = ".env"' });
    expect(error.detail).toBe('env-file not found: /p/.env');
    expect(error.line).toBe(2);
    expect(error.key).toBe('env-file');
  });

  it('fails on a malformed env file, at that file and line', () => {
    const error = resolveError({
      project: 'env-file = ".env"',
      files: { '/p/.env': 'A=1\nbroken line' },
    });
    expect(error.file).toBe('/p/.env');
    expect(error.line).toBe(2);
  });

  it.each(['TOKEN s3cr3t', 'TOKEN="abc" s3cr3t', 'TOKEN="abc', "TOKEN='abc", 's3cr3t'])(
    'does not echo the content of a malformed line (%s)',
    (line) => {
      const error = resolveError({
        project: 'env-file = ".env"',
        files: { '/p/.env': `A=1\n${line}` },
      });
      expect(error.file).toBe('/p/.env');
      expect(error.line).toBe(2);
      expect(error.message).not.toContain('s3cr3t');
      expect(error.message).not.toContain('abc');
    },
  );

  it('does not echo an invalid variable name either', () => {
    const error = resolveError({
      project: 'env-file = ".env"',
      files: { '/p/.env': '1s3cr3t=x' },
    });
    expect(error.message).not.toContain('s3cr3t');
  });

  it('points at the winning (last) definition of a variable inside a file', () => {
    // Exercised through the env-file loader: a duplicate key reports the last line.
    const { config } = resolve({
      project: `env-file = ".env"${USE('A')}`,
      files: { '/p/.env': 'A=first\nB=2\nexport A=last' },
    });
    expect(config.params['a']).toBe('last');
  });

  it('records the env-file setting itself as a source', () => {
    const { sources } = resolve({
      project: 'env-file = ".env"',
      files: { '/p/.env': '\nA=secret' },
    });
    expect(sources['env-file']?.source).toMatchObject({ kind: 'file', line: 1 });
  });
});

describe('relative paths resolve from the file directory', () => {
  it('reads env-file next to the toml file, not from the working directory', () => {
    const { config } = resolve({
      project: 'env-file = "conf/.env"\n[params]\na = "${A}"',
      files: { '/p/conf/.env': 'A=1' },
      cwd: '/p/deep/down',
    });
    expect(config.params).toEqual({ a: '1' });
  });

  it('resolves a per-user file relative to its own directory', () => {
    const { config } = resolve({
      user: 'env-file = "secrets.env"\n[params]\na = "${A}"',
      files: { '/home/ana/.config/limitful/secrets.env': 'A=user' },
    });
    expect(config.params).toEqual({ a: 'user' });
    expect(USER).toContain('/home/ana/.config/limitful/');
  });

  it('resolves an env-file set by a flag from the working directory', () => {
    const { config } = resolve({
      overrides: { 'env-file': 'flag.env', params: { a: 'x' } },
      project: '[env]\nB = "${A}"',
      files: { '/p/sub/flag.env': 'A=flag' },
      cwd: '/p/sub',
    });
    expect(config.env).toEqual({ B: 'flag' });
  });
});

describe('Windows paths with a fake platform', () => {
  const io = memoryIo({
    'C:\\proj\\limitful.toml': 'env-file = "conf\\\\.env"\n[env]\nB = "${A}"',
    'C:\\proj\\conf\\.env': 'A=1',
  });

  it('finds the file, resolves env-file from its directory, and injects', () => {
    const { config, files } = resolveConfig({
      cwd: 'C:\\proj\\src',
      env: { APPDATA: 'C:\\Users\\Ana\\AppData\\Roaming' },
      platform: 'win32',
      machine: 'm',
      io,
    });
    expect(files.project).toBe('C:\\proj\\limitful.toml');
    expect(config.envFiles).toEqual(['C:\\proj\\conf\\.env']);
    expect(config.env).toEqual({ B: '1' });
  });

  it('reads the per-user file under %APPDATA%', () => {
    const { config } = resolveConfig({
      cwd: 'C:\\somewhere',
      env: { APPDATA: 'C:\\Users\\Ana\\AppData\\Roaming' },
      platform: 'win32',
      machine: 'm',
      io: memoryIo({
        'C:\\Users\\Ana\\AppData\\Roaming\\limitful\\limitful.toml': 'machine = "win-user"',
      }),
    });
    expect(config.machine).toBe('win-user');
  });
});

describe('--config', () => {
  it('uses the explicit file and still reads the per-user file underneath', () => {
    const { config, files } = resolveConfig({
      cwd: '/work',
      env: { HOME: '/home/ana' },
      platform: 'linux',
      machine: 'm',
      configPath: '/elsewhere/custom.toml',
      io: memoryIo({
        '/work/limitful.toml': 'shell = "sh"',
        '/elsewhere/custom.toml': 'timeout = "5s"',
        [USER]: 'shell = "cmd"',
      }),
    });
    expect(files.project).toBe('/elsewhere/custom.toml');
    expect(config.timeoutMs).toBe(5000);
    expect(config.shell).toBe('cmd');
  });
});
