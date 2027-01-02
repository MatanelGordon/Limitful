// Builds the Rust engine to WebAssembly and generates the JS glue into cmd/wasm/.
// Needs: rustup target wasm32-unknown-unknown, and wasm-bindgen-cli matching the crate version.
import { spawnSync } from 'node:child_process';
import { mkdirSync, rmSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const manifest = join(root, 'engine', 'Cargo.toml');
const outDir = join(root, 'wasm');
const jobs = process.env.LIMITFUL_BUILD_JOBS ?? '2';

function run(cmd, args) {
  const r = spawnSync(cmd, args, { stdio: 'inherit', cwd: root });
  if (r.error) {
    console.error(`could not start ${cmd}: ${r.error.message}`);
    process.exit(1);
  }
  if (r.status !== 0) process.exit(r.status ?? 1);
}

run('cargo', [
  'build',
  '--release',
  '--locked',
  '--target',
  'wasm32-unknown-unknown',
  '--manifest-path',
  manifest,
  '-j',
  jobs,
]);

const targetDir = process.env.CARGO_TARGET_DIR ?? join(root, 'engine', 'target');
rmSync(outDir, { recursive: true, force: true });
mkdirSync(outDir, { recursive: true });
run('wasm-bindgen', [
  join(targetDir, 'wasm32-unknown-unknown', 'release', 'limitful_cmd_engine.wasm'),
  '--target',
  'web',
  '--out-dir',
  outDir,
]);
