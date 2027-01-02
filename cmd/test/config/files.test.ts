import { mkdirSync, mkdtempSync, realpathSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { describe, expect, it } from 'vitest';
import { findConfigFiles, userConfigPath } from '../../src/config/files.js';

function fake(...files: string[]): (candidate: string) => boolean {
  const set = new Set(files);
  return (candidate) => set.has(candidate);
}

describe('userConfigPath', () => {
  it('uses ~/.config/limitful on POSIX', () => {
    expect(userConfigPath({ HOME: '/home/ana' }, 'linux')).toBe(
      '/home/ana/.config/limitful/limitful.toml',
    );
    expect(userConfigPath({ HOME: '/Users/ana' }, 'darwin')).toBe(
      '/Users/ana/.config/limitful/limitful.toml',
    );
  });

  it('uses %APPDATA% on Windows', () => {
    expect(userConfigPath({ APPDATA: 'C:\\Users\\Ana\\AppData\\Roaming' }, 'win32')).toBe(
      'C:\\Users\\Ana\\AppData\\Roaming\\limitful\\limitful.toml',
    );
  });

  it('falls back to the user profile on Windows and is absent without any home', () => {
    expect(userConfigPath({ USERPROFILE: 'C:\\Users\\Ana' }, 'win32')).toBe(
      'C:\\Users\\Ana\\AppData\\Roaming\\limitful\\limitful.toml',
    );
    expect(userConfigPath({}, 'win32')).toBeUndefined();
  });
});

describe('findConfigFiles (fake file system)', () => {
  it('finds the nearest project file walking up to the root', () => {
    const exists = fake('/work/limitful.toml', '/work/app/sub/limitful.toml');
    const found = findConfigFiles('/work/app/sub/deep', {}, 'linux', { exists });
    expect(found.project).toBe('/work/app/sub/limitful.toml');
  });

  it('walks up to a file at the filesystem root', () => {
    const found = findConfigFiles('/a/b', {}, 'linux', { exists: fake('/limitful.toml') });
    expect(found.project).toBe('/limitful.toml');
  });

  it('reads only the nearest project file, plus the per-user file', () => {
    const exists = fake(
      '/work/limitful.toml',
      '/work/app/limitful.toml',
      '/home/ana/.config/limitful/limitful.toml',
    );
    const found = findConfigFiles('/work/app', { HOME: '/home/ana' }, 'linux', { exists });
    expect(found).toEqual({
      project: '/work/app/limitful.toml',
      user: '/home/ana/.config/limitful/limitful.toml',
    });
  });

  it('finds nothing when no file exists', () => {
    expect(findConfigFiles('/work', { HOME: '/h' }, 'linux', { exists: fake() })).toEqual({});
  });

  it('uses Windows paths with a fake win32 platform', () => {
    const exists = fake(
      'C:\\proj\\limitful.toml',
      'C:\\Users\\Ana\\AppData\\Roaming\\limitful\\limitful.toml',
    );
    const found = findConfigFiles(
      'C:\\proj\\src\\deep',
      { APPDATA: 'C:\\Users\\Ana\\AppData\\Roaming' },
      'win32',
      { exists },
    );
    expect(found).toEqual({
      project: 'C:\\proj\\limitful.toml',
      user: 'C:\\Users\\Ana\\AppData\\Roaming\\limitful\\limitful.toml',
    });
  });

  it('stops at a Windows drive root', () => {
    const found = findConfigFiles('D:\\a', {}, 'win32', { exists: fake('D:\\limitful.toml') });
    expect(found.project).toBe('D:\\limitful.toml');
    expect(findConfigFiles('D:\\a', {}, 'win32', { exists: fake('C:\\limitful.toml') })).toEqual(
      {},
    );
  });

  it('honours an explicit config path instead of walking up', () => {
    const exists = fake('/work/limitful.toml', '/elsewhere/custom.toml');
    const found = findConfigFiles('/work/app', {}, 'linux', {
      exists,
      configPath: '../../elsewhere/custom.toml',
    });
    expect(found.project).toBe('/elsewhere/custom.toml');
  });

  it('fails when an explicit config path does not exist', () => {
    expect(() =>
      findConfigFiles('/work', {}, 'linux', { exists: fake(), configPath: 'nope.toml' }),
    ).toThrow(/nope\.toml/);
  });

  it('does not load the per-user file twice', () => {
    const user = '/home/ana/.config/limitful/limitful.toml';
    const found = findConfigFiles('/home/ana/.config/limitful', { HOME: '/home/ana' }, 'linux', {
      exists: fake(user),
    });
    expect(found).toEqual({ project: user });
  });
});

describe('findConfigFiles (real file system)', () => {
  it('finds a file above the working directory', () => {
    const root = realpathSync(mkdtempSync(path.join(tmpdir(), 'limitful-files-')));
    const nested = path.join(root, 'a', 'b');
    mkdirSync(nested, { recursive: true });
    writeFileSync(path.join(root, 'limitful.toml'), '');
    const found = findConfigFiles(nested, { HOME: path.join(root, 'nohome') }, process.platform);
    expect(found.project).toBe(path.join(root, 'limitful.toml'));
  });
});
