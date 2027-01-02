// Packs the package, installs the tarball in an empty folder, and runs the installed binary
// with every directory that holds a Rust tool removed from PATH: proof it needs no toolchain.
import { spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm';
const work = mkdtempSync(join(tmpdir(), 'limitful-pack-'));

function run(cmd, args, options = {}) {
  const r = spawnSync(cmd, args, {
    encoding: 'utf8',
    shell: process.platform === 'win32' && cmd.endsWith('.cmd'),
    ...options,
  });
  if (r.status !== 0) {
    console.error(
      `${cmd} ${args.join(' ')} failed (${String(r.status)})\n${r.stdout}\n${r.stderr}`,
    );
    process.exit(1);
  }
  return r.stdout;
}

try {
  run(npm, ['pack', '--pack-destination', work], { cwd: root });
  const tgz = readdirSync(work).find((f) => f.endsWith('.tgz'));
  if (!tgz) throw new Error('npm pack produced no tarball');
  const app = join(work, 'app');
  run(process.execPath, ['-e', `require('fs').mkdirSync(${JSON.stringify(app)})`]);
  writeFileSync(join(app, 'package.json'), '{"name":"pack-check","private":true}');
  run(npm, ['install', '--no-audit', '--no-fund', join(work, tgz)], { cwd: app });

  const rustTools = ['cargo', 'rustc', 'wasm-bindgen', 'rustup'];
  const exts = process.platform === 'win32' ? ['.exe', '.cmd', '.bat'] : [''];
  const path = (process.env.PATH ?? '')
    .split(delimiter)
    .filter((dir) => !rustTools.some((t) => exts.some((e) => existsSync(join(dir, t + e)))))
    .join(delimiter);

  const bin = join(app, 'node_modules', '@limitful', 'cmd', 'dist', 'cli.js');
  const out = run(process.execPath, [bin, '--version'], { env: { ...process.env, PATH: path } });
  console.log(`pack check ok: ${out.trim()}`);
} finally {
  rmSync(work, { recursive: true, force: true });
}
