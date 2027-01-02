// Marks the named built files executable, so `./dist/cli.js` runs where the
// shebang is honoured. npm does the same when it installs the package; on
// Windows this changes nothing.
import { chmodSync } from "node:fs";
import { resolve, sep } from "node:path";

for (const name of process.argv.slice(2)) {
  const target = resolve(name);
  if (!target.startsWith(process.cwd() + sep)) {
    throw new Error(`${name} is not inside ${process.cwd()}.`);
  }
  chmodSync(target, 0o755);
}
