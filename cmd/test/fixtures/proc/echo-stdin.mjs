// Copies stdin to stdout, and a marker line to stderr once stdin has ended.
process.stdin.pipe(process.stdout);
process.stdin.on('end', () => process.stderr.write('stdin-closed\n'));
