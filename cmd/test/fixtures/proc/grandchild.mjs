// grandchild.mjs <pidfile>: starts a long-lived child, records both pids, then waits forever.
import { spawn } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const hang = fileURLToPath(new URL('./hang.mjs', import.meta.url));
const child = spawn(process.execPath, [hang], { stdio: 'ignore' });
writeFileSync(process.argv[2], JSON.stringify({ parent: process.pid, child: child.pid }));
setInterval(() => undefined, 1000);
