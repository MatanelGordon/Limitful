// Checks the `ts` blocks of ../*.md against the package in typescript/main.
//
// The package is built and laid out like an installed one, so the examples see
// its real `exports`. Every block is a module of its own. A comment on the line
// above a block changes that:
//
//   <!-- dx: continues -->        Uses names of the block before it.
//   <!-- dx: run one-request -->  The same, and the module is also run.
//   <!-- dx: reference -->        Shows types of the package. Each must equal the real one.
//   <!-- dx: later -->            Needs something that is not built yet. Left out.
//
// Names exported by `limitful` are imported automatically, unless the block has
// its own import. Names of the reader's application are declared in app.d.ts.
import { spawnSync } from "node:child_process";
import {
  copyFileSync,
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

/**
 * NOT CHECKED YET: pages of utilities that are not built. Remove a page from
 * this list when its utility is exported, and its examples are checked too.
 */
const PAGES_FOR_LATER = [
  "adaptive-capacity-policy.md",
  "dynamic-group-controller.md",
  "probe.md",
  "redis-synchronization.md",
  "synchronization-provider.md",
];

/** Modules whose types are final but which index.ts does not export yet. */
const UNEXPORTED_MODULES = ["async-accumulator"];

const here = dirname(fileURLToPath(import.meta.url));
const guide = dirname(here);
const workspace = join(here, "../../../../typescript");
const tsc = join(workspace, "node_modules/typescript/bin/tsc");

function fail(message) {
  console.error(message);
  process.exitCode = 1;
}

const node = (...args) =>
  spawnSync(process.execPath, args, { encoding: "utf8" });

/** Every `ts` block of a page, with its marker and the page line of its first line. */
function readBlocks(page) {
  const lines = readFileSync(join(guide, page), "utf8").split(/\r?\n/);
  const blocks = [];
  for (let index = 0; index < lines.length; index++) {
    if (!lines[index].startsWith("```ts")) continue;
    const end = lines.indexOf("```", index + 1);
    if (end < 0) throw new Error(`${page}:${index + 1}: the block has no end`);
    const marker = /^<!-- dx: (.+) -->$/.exec(lines[index - 1] ?? "")?.[1];
    const known = ["continues", "run one-request", "reference", "later"];
    if (marker !== undefined && !known.includes(marker)) {
      throw new Error(`${page}:${index}: unknown marker "${marker}"`);
    }
    blocks.push({
      page,
      marker,
      line: index + 2,
      code: lines.slice(index + 1, end),
    });
    index = end;
  }
  return blocks;
}

/** Groups blocks into modules. A continued block joins the module before it. */
function toModules(blocks) {
  const modules = [];
  for (const block of blocks) {
    if (block.marker === "later") continue;
    const joins =
      block.marker === "continues" || block.marker === "run one-request";
    if (!joins) modules.push([block]);
    else if (modules.length > 0) modules.at(-1).push(block);
    else throw new Error(`${block.page}:${block.line}: nothing to continue`);
  }
  return modules;
}

const exportedNames = (declarations) =>
  [...declarations.matchAll(/export (?:type )?\{([^}]*)\}/g)]
    .flatMap((match) => match[1].split(","))
    .map((name) => name.trim().split(" ").pop())
    .filter(Boolean);

const declaredNames = (declarations) =>
  [
    ...declarations.matchAll(
      /^export (?:declare )?(?:type|interface|class|function|const) (\w+)/gm,
    ),
  ].map((match) => match[1]);

/** Where each public name comes from. index.ts wins over an unexported module. */
function readPackageNames(dist) {
  const sources = new Map();
  for (const module of UNEXPORTED_MODULES) {
    const file = join(dist, `${module}.d.ts`);
    for (const name of declaredNames(readFileSync(file, "utf8"))) {
      sources.set(name, `../node_modules/limitful/dist/${module}.js`);
    }
  }
  for (const name of exportedNames(
    readFileSync(join(dist, "index.d.ts"), "utf8"),
  )) {
    sources.set(name, "limitful");
  }
  return sources;
}

/** The type parameters in `<...>` at the start of `text`, or none. */
function typeParameters(text) {
  const parameters = [];
  let depth = 0;
  let start = 1;
  for (let index = 0; index < text.length; index++) {
    const character = text[index];
    if (character === "<") depth++;
    if (character === ">") depth--;
    if (depth === 0 || (depth === 1 && character === ",")) {
      parameters.push(text.slice(start, index).trim());
      start = index + 1;
    }
    if (depth === 0) break;
  }
  return parameters.filter(Boolean);
}

/** One sample argument per type parameter, to compare generic types. */
function sampleArguments(text) {
  const samples = typeParameters(text).map((parameter) =>
    parameter.includes("extends string")
      ? '"sample"'
      : 'Readonly<{ type: "sample" }>',
  );
  return samples.length === 0 ? "" : `<${samples.join(", ")}>`;
}

/** Lines that fail to compile if a type in a reference block is not the package's own. */
function compareWithPackage(text, sources, at) {
  const lines = [
    "type Keys<T> = T extends unknown ? keyof T : never;",
    'type Same<A, B> = [A, Keys<A>] extends [B, Keys<B>] ? [B, Keys<B>] extends [A, Keys<A>] ? "same" : "different" : "different";',
  ];
  const types = text.matchAll(/^export (?:type|interface|class) (\w+)/gm);
  for (const { 0: head, 1: name, index } of types) {
    const source = sources.get(name);
    if (source === undefined) {
      throw new Error(`${at}: the package has no type called ${name}`);
    }
    const args = sampleArguments(text.slice(index + head.length));
    lines.push(
      `const same${name}: Same<${name}${args}, import("${source}").${name}${args}> = "same";`,
    );
  }
  return lines;
}

/** The source of a module, and for each of its lines the page line it came from. */
function render(blocks, sources) {
  const source = [];
  const origin = [];
  const add = (line, from) => {
    source.push(line);
    origin.push(from);
  };
  const [first] = blocks;
  const at = `${first.page}:${first.line}`;
  const text = blocks.flatMap((block) => block.code).join("\n");

  // Imports have to stay outside the nested scopes below.
  const importPattern = /^import [^;]*;$/gm;
  const ownImports = text.match(importPattern) ?? [];
  for (const line of ownImports) add(line.replace(/\s*\n\s*/g, " "), at);
  if (!ownImports.some((line) => line.includes('"limitful"'))) {
    const declared = new Set(
      [
        ...text.matchAll(/\b(?:type|interface|class|function|const) (\w+)/g),
      ].map((match) => match[1]),
    );
    const words = new Set(text.match(/\w+/g));
    for (const [name, from] of sources) {
      if (words.has(name) && !declared.has(name)) {
        add(`import { ${name} } from "${from}";`, at);
      }
    }
  }
  // A continued block may declare a name again, so it gets a scope of its own.
  for (const [index, block] of blocks.entries()) {
    if (index > 0) add("{", at);
    const body = block.code.join("\n").replace(importPattern, (line) =>
      // Keeps the line count, and so the reported position.
      "\n".repeat(line.split("\n").length - 1),
    );
    for (const [offset, line] of body.split("\n").entries()) {
      add(line, `${block.page}:${block.line + offset}`);
    }
  }
  const last = blocks.at(-1);
  if (last.marker === "run one-request") {
    for (const line of readFileSync(join(here, "one-request.ts"), "utf8").split(
      /\r?\n/,
    )) {
      add(line, "_dx-harness/one-request.ts");
    }
  }
  for (const _ of blocks.slice(1)) add("}", at);
  if (first.marker === "reference") {
    for (const line of compareWithPackage(text, sources, at)) add(line, at);
  }
  add("export {};", at);
  return {
    source: source.join("\n"),
    origin,
    runs: last.marker === "run one-request",
  };
}

function main(folder) {
  const installed = join(folder, "node_modules/limitful");
  const dist = join(installed, "dist");
  mkdirSync(installed, { recursive: true });
  const build = node(
    tsc,
    "--project",
    join(workspace, "main/tsconfig.json"),
    "--outDir",
    dist,
    "--pretty",
    "false",
  );
  if (build.status !== 0) {
    return fail(
      `The package does not compile.\n${build.stdout}${build.stderr}`,
    );
  }
  copyFileSync(
    join(workspace, "main/package.json"),
    join(installed, "package.json"),
  );
  const sources = readPackageNames(dist);

  const pages = readdirSync(guide).filter((file) => file.endsWith(".md"));
  for (const page of PAGES_FOR_LATER) {
    if (!pages.includes(page)) throw new Error(`There is no page ${page}`);
  }
  const src = join(folder, "src");
  mkdirSync(src);
  const origins = new Map();
  const runs = ["results.js"];
  let examples = 0;
  const leftOut = [];
  for (const page of pages) {
    const blocks = readBlocks(page);
    if (PAGES_FOR_LATER.includes(page)) {
      leftOut.push(`${page} (${blocks.length} examples)`);
      continue;
    }
    for (const { line, marker } of blocks) {
      if (marker === "later") leftOut.push(`${page}:${line}`);
      else examples++;
    }
    for (const [index, blocksOfModule] of toModules(blocks).entries()) {
      const name = `${page.replace(/\.md$/, "")}-${index + 1}`;
      const module = render(blocksOfModule, sources);
      writeFileSync(join(src, `${name}.ts`), module.source);
      origins.set(`${name}.ts`, module.origin);
      if (module.runs) runs.push(`${name}.js`);
    }
  }
  cpSync(join(here, "results.ts"), join(src, "results.ts"));
  cpSync(join(here, "app.d.ts"), join(src, "app.d.ts"));
  cpSync(join(here, "app.mjs"), join(folder, "app.mjs"));
  writeFileSync(join(folder, "package.json"), '{ "type": "module" }');
  writeFileSync(
    join(folder, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        strict: true,
        target: "ES2022",
        module: "NodeNext",
        lib: ["ES2022", "DOM"],
        types: [],
        rootDir: "src",
        outDir: "out",
      },
      include: ["src"],
    }),
  );

  const check = node(tsc, "--project", folder, "--pretty", "false");
  if (check.status !== 0) {
    const report = `${check.stdout}${check.stderr}`.replace(
      /^.*?([\w-]+\.ts)\((\d+),(\d+)\)/gm,
      (position, file, line, column) => {
        const from = origins.get(file)?.[Number(line) - 1];
        return from === undefined ? position : `${from} (column ${column})`;
      },
    );
    return fail(`The examples do not compile.\n${report}`);
  }
  if (runs.length !== 2) throw new Error("Expected one example to run");
  for (const file of runs) {
    const run = node(
      "--import",
      pathToFileURL(join(folder, "app.mjs")).href,
      join(folder, "out", file),
    );
    if (run.status !== 0) {
      return fail(`${file} failed.\n${run.stdout}${run.stderr}`);
    }
  }
  console.log(
    `Checked ${examples} examples and ran ${runs.length} modules. Left out until built:\n  ${leftOut.join("\n  ")}`,
  );
}

if (!existsSync(tsc)) {
  fail("Install the workspace dependencies with npm --prefix typescript ci");
} else {
  const folder = mkdtempSync(join(tmpdir(), "limitful-guide-"));
  try {
    main(folder);
  } finally {
    rmSync(folder, { recursive: true, force: true, maxRetries: 5 });
  }
}
