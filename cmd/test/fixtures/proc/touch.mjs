// touch.mjs <file>: proves that it was started by creating the file.
import { writeFileSync } from 'node:fs';
writeFileSync(process.argv[2], 'started');
