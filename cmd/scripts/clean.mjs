// Deletes the named folders of the package it runs in. `rm -rf` does not exist on Windows.
import { rmSync } from "node:fs";
import { resolve, sep } from "node:path";

for (const name of process.argv.slice(2)) {
  const target = resolve(name);
  if (!target.startsWith(process.cwd() + sep)) {
    throw new Error(`${name} is not inside ${process.cwd()}.`);
  }
  rmSync(target, { recursive: true, force: true });
}
