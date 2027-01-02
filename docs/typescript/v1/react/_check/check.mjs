// Type-checks the `ts` and `tsx` blocks of the pages in ../ and ../../node/
// against the real `limitful` package, the proposed declarations of
// `@limitful/react` in limitful-react.d.ts, and the public types of
// `@limitful/node` as copied from the branch ts/node into
// ../../node/_check/limitful-node.d.ts.
//
// The core is not on this branch, so it is read from a git ref (by default
// origin/feat/typescript-v1), built, and used through its declarations. React,
// TanStack Query, SWR and the Node types come from npm. Everything lands in a
// work folder outside the repository, which is reused on the next run.
//
// Every block is a module of its own. A comment on the line above a block
// changes that:
//
//   <!-- dx: continues -->  Uses the names of the block before it.
//   <!-- dx: skip -->       Not checked. Used for output and shell text only.
//
// Names of the reader's application are declared in the app.d.ts next to each
// declaration file.
import { spawnSync } from "node:child_process";
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const CORE_REF = process.env.LIMITFUL_CORE_REF ?? "origin/feat/typescript-v1";
const WORK = process.env.LIMITFUL_CHECK_DIR ?? join(tmpdir(), "limitful-docs-check");
const DEPENDENCIES = {
  "@tanstack/react-query": "5.109.0",
  "@types/node": "24.10.1",
  "@types/react": "19.2.7",
  react: "19.3.1",
  swr: "2.5.1",
  typescript: "7.0.2",
};

const here = dirname(fileURLToPath(import.meta.url));
const folders = {
  react: dirname(here),
  node: join(dirname(here), "../node"),
};

function run(command, args, options = {}) {
  const result = spawnSync(command, args, {
    encoding: "utf8",
    shell: process.platform === "win32" && command === "npm",
    ...options,
  });
  if (result.status !== 0) {
    console.error(result.stdout ?? "", result.stderr ?? "");
    throw new Error(`${command} ${args.join(" ")} failed`);
  }
  return result;
}

/** Installs the dependencies once. A changed list installs again. */
function installDependencies() {
  const manifest = JSON.stringify(
    { private: true, type: "module", dependencies: DEPENDENCIES },
    null,
    2,
  );
  const file = join(WORK, "package.json");
  if (existsSync(file) && readFileSync(file, "utf8") === manifest) return;
  mkdirSync(WORK, { recursive: true });
  writeFileSync(file, manifest);
  run("npm", ["install", "--no-audit", "--no-fund"], { cwd: WORK });
}

/** Builds the declarations of the core at CORE_REF. A new commit builds again. */
function buildCore() {
  const commit = run("git", ["rev-parse", CORE_REF], { cwd: here }).stdout.trim();
  const root = run("git", ["rev-parse", "--show-toplevel"], { cwd: here }).stdout.trim();
  const stamp = join(WORK, "core-commit");
  if (existsSync(stamp) && readFileSync(stamp, "utf8") === commit) return commit;
  const source = join(WORK, "core");
  rmSync(source, { recursive: true, force: true });
  rmSync(join(WORK, "core-dist"), { recursive: true, force: true });
  mkdirSync(source, { recursive: true });
  const archive = spawnSync(
    "git",
    ["archive", commit, "typescript/main", "typescript/tsconfig.base.json"],
    { cwd: root, encoding: "buffer", maxBuffer: 256 * 1024 * 1024 },
  );
  if (archive.status !== 0) throw new Error(`git archive ${commit} failed`);
  run("tar", ["-x", "-f", "-"], { cwd: source, input: archive.stdout, encoding: "buffer" });
  run(process.execPath, [
    join(WORK, "node_modules/typescript/bin/tsc"),
    "--project",
    join(source, "typescript/main/tsconfig.json"),
    "--outDir",
    join(WORK, "core-dist"),
  ]);
  writeFileSync(stamp, commit);
  return commit;
}

/** Every block of a page, with its marker and the page line of its first line. */
function readBlocks(folder, page) {
  const lines = readFileSync(join(folders[folder], page), "utf8").split(/\r?\n/);
  const blocks = [];
  for (let index = 0; index < lines.length; index++) {
    if (!/^```tsx?$/.test(lines[index])) continue;
    const end = lines.indexOf("```", index + 1);
    if (end < 0) throw new Error(`${page}:${index + 1}: the block has no end`);
    const marker = /^<!-- dx: (.+) -->$/.exec(lines[index - 1] ?? "")?.[1];
    if (marker !== undefined && !["continues", "skip"].includes(marker)) {
      throw new Error(`${folder}/${page}:${index}: unknown marker "${marker}"`);
    }
    blocks.push({ marker, line: index + 2, code: lines.slice(index + 1, end) });
    index = end;
  }
  return blocks;
}

/** Joins each block with the blocks that continue it, and writes one module per chain. */
function writeModules(folder, page, blocksDir) {
  const modules = [];
  for (const block of readBlocks(folder, page)) {
    if (block.marker === "skip") continue;
    if (block.marker === "continues") {
      const previous = modules.at(-1);
      if (previous === undefined) throw new Error(`${folder}/${page}:${block.line}: nothing to continue`);
      previous.parts.push(block);
    } else {
      modules.push({ parts: [block] });
    }
  }
  return modules.map(({ parts }) => {
    const name = `${folder}-${page.replace(/\.md$/, "")}-L${parts[0].line}.tsx`;
    const lines = [];
    const map = [];
    for (const part of parts) {
      map.push({ from: lines.length + 1, pageLine: part.line });
      lines.push(...part.code);
    }
    lines.push("export {};");
    writeFileSync(join(blocksDir, name), lines.join("\n"));
    return { name, folder, page, map };
  });
}

/** Turns `blocks/x.tsx(3,7): error ...` into the page and line the reader sees. */
function toPageLocation(output, modules) {
  return output.replace(/(?:^|\n)(?:[^\n(]*[\\/])?([\w.-]+\.tsx)\((\d+),(\d+)\)/g, (match, name, line) => {
    const found = modules.find((it) => it.name === name);
    if (found === undefined) return match;
    const part = found.map.findLast((it) => it.from <= Number(line)) ?? found.map[0];
    const pageLine = part.pageLine + (Number(line) - part.from);
    return `\ndocs/typescript/v1/${found.folder}/${found.page}:${pageLine}`;
  });
}

installDependencies();
const commit = buildCore();

const blocksDir = join(WORK, "blocks");
const apiDir = join(WORK, "api");
rmSync(blocksDir, { recursive: true, force: true });
rmSync(apiDir, { recursive: true, force: true });
mkdirSync(blocksDir, { recursive: true });
mkdirSync(apiDir, { recursive: true });

const ambient = [];
for (const folder of Object.keys(folders)) {
  const source = join(folders[folder], "_check");
  copyFileSync(join(source, `limitful-${folder}.d.ts`), join(apiDir, `limitful-${folder}.d.ts`));
  copyFileSync(join(source, "app.d.ts"), join(apiDir, `app-${folder}.d.ts`));
  ambient.push(`api/app-${folder}.d.ts`);
}

const modules = Object.keys(folders).flatMap((folder) =>
  readdirSync(folders[folder])
    .filter((page) => page.endsWith(".md"))
    .flatMap((page) => writeModules(folder, page, blocksDir)),
);

writeFileSync(
  join(WORK, "tsconfig.json"),
  JSON.stringify(
    {
      compilerOptions: {
        target: "ES2023",
        module: "ESNext",
        moduleResolution: "Bundler",
        lib: ["ES2023", "DOM", "DOM.Iterable"],
        types: ["node"],
        jsx: "react-jsx",
        strict: true,
        exactOptionalPropertyTypes: true,
        noUncheckedIndexedAccess: true,
        noImplicitReturns: true,
        noFallthroughCasesInSwitch: true,
        skipLibCheck: true,
        noEmit: true,
        paths: {
          limitful: ["./core-dist/index.d.ts"],
          "@limitful/react": ["./api/limitful-react.d.ts"],
          "@limitful/node": ["./api/limitful-node.d.ts"],
        },
      },
      include: ["blocks/*.tsx", "api/*.d.ts"],
    },
    null,
    2,
  ),
);

const checked = spawnSync(
  process.execPath,
  [join(WORK, "node_modules/typescript/bin/tsc"), "--project", join(WORK, "tsconfig.json"), "--pretty", "false"],
  { encoding: "utf8" },
);
const perFolder = Object.keys(folders)
  .map((folder) => `${modules.filter((it) => it.folder === folder).length} in ${folder}/`)
  .join(", ");
if (checked.status !== 0) {
  console.error(toPageLocation(`\n${checked.stdout}${checked.stderr}`, modules).trim());
  console.error(`\nFAILED: the examples do not type-check against limitful at ${commit.slice(0, 7)}.`);
  process.exit(1);
}
console.log(`OK: ${modules.length} example modules (${perFolder}) type-check against limitful at ${commit.slice(0, 7)} (${CORE_REF}).`);
