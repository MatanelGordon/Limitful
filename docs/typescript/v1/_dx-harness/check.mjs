// Checks the `ts` blocks of ../*.md against the packages in typescript/.
//
// They are built and laid out like installed ones, so the examples see their real
// `exports`. Every block is a module of its own. A comment on the line
// above a block changes that:
//
//   <!-- dx: continues -->   Uses names of the block before it.
//   <!-- dx: run NAME -->    The same, and the module is also run, with NAME.ts of
//                            this folder at its end.
//   <!-- dx: reference -->   Shows types of a package. Each must equal the real one.
//   <!-- dx: later -->       Needs something that is not built yet. Left out.
//
// Names exported by these packages are imported automatically, unless the block
// imports from one of them itself. Names of the reader's application are declared in app.d.ts.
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
 * NOT CHECKED YET: pages of utilities that are not built, each with its creator.
 * The check fails once a package exports that creator. Remove the page from this
 * list then, and its examples are checked too.
 */
const PAGES_FOR_LATER = new Map([]);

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

/** The file whose lines a `run` block gets at its end, or undefined for other blocks. */
const runFileOf = ({ marker }) => /^run ([\w-]+)$/.exec(marker ?? "")?.[1];

/** The text of the marker in `line`, or undefined if the line has none. */
function readMarker(line, next, at) {
  if (!/<!--\s*dx\b/i.test(line)) return undefined;
  const marker = /^<!-- dx: (.+) -->$/.exec(line)?.[1];
  const file = runFileOf({ marker });
  const isKnown =
    file === undefined
      ? ["continues", "reference", "later"].includes(marker)
      : existsSync(join(here, `${file}.ts`));
  if (!isKnown) throw new Error(`${at}: unknown marker ${line}`);
  if (!next?.startsWith("```ts")) {
    throw new Error(`${at}: a marker must be directly above a ts block`);
  }
  return marker;
}

/** Every `ts` block of a page, with its marker and the page line of its first line. */
function readBlocks(page) {
  const lines = readFileSync(join(guide, page), "utf8").split(/\r?\n/);
  const blocks = [];
  let marker;
  for (let index = 0; index < lines.length; index++) {
    const line = lines[index];
    if (!line.startsWith("```")) {
      marker = readMarker(line, lines[index + 1], `${page}:${index + 1}`);
      continue;
    }
    const end = lines.indexOf("```", index + 1);
    if (end < 0) throw new Error(`${page}:${index + 1}: the block has no end`);
    if (line.startsWith("```ts")) {
      const code = lines.slice(index + 1, end);
      blocks.push({ page, marker, line: index + 2, code });
    }
    marker = undefined;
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
      block.marker === "continues" || runFileOf(block) !== undefined;
    if (!joins) modules.push([block]);
    else if (modules.length > 0) modules.at(-1).push(block);
    else throw new Error(`${block.page}:${block.line}: nothing to continue`);
  }
  return modules;
}

const exportedNames = (declarations) => {
  const listed = [...declarations.matchAll(/export (?:type )?\{([^}]*)\}/g)]
    .flatMap((match) => match[1].split(","))
    .map((name) => name.trim().split(" ").pop());
  const declared = declarations.matchAll(
    /^export (?:declare )?(?:type|interface|class|function|const) (\w+)/gm,
  );
  return [...listed, ...[...declared].map((match) => match[1])].filter(Boolean);
};

/** The packages that are published, `limitful` first because the others need it. */
function findPackages() {
  const packages = readdirSync(workspace)
    .map((folder) => join(workspace, folder))
    .filter((folder) => existsSync(join(folder, "src/index.ts")))
    .map((folder) => ({
      folder,
      manifest: JSON.parse(readFileSync(join(folder, "package.json"), "utf8")),
    }));
  return packages.sort(
    (a, b) =>
      (b.manifest.name === "limitful") - (a.manifest.name === "limitful"),
  );
}

/**
 * Builds a package into `modules`, like an installed one. Adds the names that it
 * exports to `names`, each with the path to import it from.
 */
function install({ folder, manifest }, modules, names) {
  const installed = join(modules, manifest.name);
  mkdirSync(installed, { recursive: true });
  const project = join(installed, "tsconfig.json");
  writeFileSync(
    project,
    JSON.stringify({
      extends: join(folder, "tsconfig.json"),
      compilerOptions: {
        outDir: join(installed, "dist"),
        // The workspace may not be built, or may have an old build.
        paths: { limitful: [join(modules, "limitful/dist/index.d.ts")] },
        typeRoots: [join(workspace, "node_modules/@types")],
      },
    }),
  );
  const build = node(tsc, "--project", project, "--pretty", "false");
  if (build.status !== 0) {
    throw new Error(
      `${manifest.name} does not compile.\n${build.stdout}${build.stderr}`,
    );
  }
  rmSync(project);
  copyFileSync(join(folder, "package.json"), join(installed, "package.json"));
  for (const [path, { types }] of Object.entries(manifest.exports)) {
    const from = manifest.name + path.slice(1);
    const declarations = readFileSync(join(installed, types), "utf8");
    for (const name of exportedNames(declarations)) {
      if (!names.has(name)) names.set(name, from);
    }
  }
  // Required ones only. An example that needs another one has to import it, and
  // app.d.ts can declare it.
  for (const peer of Object.keys(manifest.peerDependencies ?? {})) {
    const isOptional = manifest.peerDependenciesMeta?.[peer]?.optional;
    if (isOptional || existsSync(join(modules, peer))) continue;
    cpSync(join(workspace, "node_modules", peer), join(modules, peer), {
      recursive: true,
    });
  }
}

/** Whether any package of the workspace exports `name`. */
const isBuilt = (name) =>
  readdirSync(workspace)
    .map((folder) => join(workspace, folder, "src/index.ts"))
    .some(
      (file) =>
        existsSync(file) &&
        exportedNames(readFileSync(file, "utf8")).includes(name),
    );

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

/** A different sample argument for each type parameter, to compare generic types. */
function sampleArguments(text) {
  const samples = typeParameters(text).map((parameter, index) =>
    parameter.includes("extends string")
      ? `"sample ${index}"`
      : `Readonly<{ type: "sample ${index}" }>`,
  );
  return samples.length === 0 ? "" : `<${samples.join(", ")}>`;
}

/** Lines that fail to compile if a type in a reference block is not the package's own. */
function compareWithPackage(text, names, at) {
  const lines = [
    // Assignable in both directions is not enough: that hides an optional or
    // readonly property. This compares identity.
    'type Same<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? "same" : "different";',
  ];
  const other = /^export (?!type |interface |class ).*/m.exec(text)?.[0];
  if (other !== undefined) {
    throw new Error(`${at}: only types can be compared, not "${other}"`);
  }
  const types = text.matchAll(/^export (?:type|interface|class) (\w+)/gm);
  for (const { 0: head, 1: name, index } of types) {
    if (!names.has(name)) {
      throw new Error(`${at}: no package has a type called ${name}`);
    }
    const args = sampleArguments(text.slice(index + head.length));
    lines.push(
      `const same${name}: Same<${name}${args}, import("${names.get(name)}").${name}${args}> = "same";`,
    );
  }
  return lines;
}

/** The source of a module, and for each of its lines the page line it came from. */
function render(blocks, names) {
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
  if (!ownImports.some((line) => /"(?:limitful|@limitful\/.*)"/.test(line))) {
    const declared = new Set(
      [
        ...text.matchAll(/\b(?:type|interface|class|function|const) (\w+)/g),
      ].map((match) => match[1]),
    );
    const words = new Set(text.match(/\w+/g));
    for (const [name, from] of names) {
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
  const runFile = runFileOf(blocks.at(-1));
  if (runFile !== undefined) {
    const lines = readFileSync(join(here, `${runFile}.ts`), "utf8");
    for (const line of lines.split(/\r?\n/)) {
      add(line, `_dx-harness/${runFile}.ts`);
    }
  }
  for (const _ of blocks.slice(1)) add("}", at);
  if (first.marker === "reference") {
    for (const line of compareWithPackage(text, names, at)) add(line, at);
  }
  add("export {};", at);
  return { source: source.join("\n"), origin, runFile };
}

function main(folder) {
  const names = new Map();
  for (const entry of findPackages()) {
    install(entry, join(folder, "node_modules"), names);
  }

  const pages = readdirSync(guide).filter((file) => file.endsWith(".md"));
  for (const [page, creator] of PAGES_FOR_LATER) {
    if (!pages.includes(page)) throw new Error(`There is no page ${page}`);
    if (isBuilt(creator)) {
      throw new Error(
        `${creator} is exported now. Remove ${page} from PAGES_FOR_LATER and update it.`,
      );
    }
  }
  const src = join(folder, "src");
  mkdirSync(src);
  const origins = new Map();
  const runs = ["results.js"];
  const unused = new Set(
    readdirSync(here).filter((file) => /^(?!results\.ts$)[\w-]+\.ts$/.test(file)),
  );
  let examples = 0;
  const leftOut = [];
  for (const page of pages) {
    const blocks = readBlocks(page);
    if (PAGES_FOR_LATER.has(page)) {
      leftOut.push(`${page} (${blocks.length} examples)`);
      continue;
    }
    for (const { line, marker } of blocks) {
      if (marker === "later") leftOut.push(`${page}:${line}`);
      else examples++;
    }
    for (const [index, blocksOfModule] of toModules(blocks).entries()) {
      const name = `${page.replace(/\.md$/, "")}-${index + 1}`;
      const module = render(blocksOfModule, names);
      writeFileSync(join(src, `${name}.ts`), module.source);
      origins.set(`${name}.ts`, module.origin);
      if (module.runFile !== undefined) {
        runs.push(`${name}.js`);
        unused.delete(`${module.runFile}.ts`);
      }
    }
  }
  if (unused.size > 0) {
    throw new Error(`No example is run with ${[...unused].join(", ")}`);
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
    `Checked ${examples} examples and ran ${runs.length} modules. Left out until built:\n  ${leftOut.join("\n  ") || "none"}`,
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
