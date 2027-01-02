// Marks the CLI entry point executable (no-op on Windows) and checks it has a shebang.
import { chmodSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const cli = join(dirname(fileURLToPath(import.meta.url)), '..', 'dist', 'cli.js');
if (!readFileSync(cli, 'utf8').startsWith('#!/usr/bin/env node')) {
  console.error('dist/cli.js must start with a node shebang');
  process.exit(1);
}
try {
  chmodSync(cli, 0o755);
} catch {
  // Windows
}
