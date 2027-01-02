// env.mjs NAME...: prints the listed variables as JSON, plus the working directory.
const names = process.argv.slice(2);
process.stdout.write(
  JSON.stringify({
    env: Object.fromEntries(names.map((n) => [n, process.env[n] ?? null])),
    cwd: process.cwd(),
  }),
);
