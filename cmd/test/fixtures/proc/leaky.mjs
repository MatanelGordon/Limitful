// leaky.mjs <pidfile>: exits at once but leaves a detached process holding its stdout and stderr.
import { spawn } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const hang = fileURLToPath(new URL('./hang.mjs', import.meta.url));
const leaked = spawn(process.execPath, [hang], {
  detached: true,
  stdio: ['ignore', 'inherit', 'inherit'],
});
writeFileSync(process.argv[2], String(leaked.pid));
leaked.unref();
process.stdout.write('done\n');
