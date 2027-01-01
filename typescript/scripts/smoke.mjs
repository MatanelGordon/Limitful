// Consumer smoke test: install the packed tarballs in a project outside the
// workspace, then typecheck and run the README examples. Needs a prior build.
import { execFileSync } from "node:child_process";
import {
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const workspace = fileURLToPath(new URL("..", import.meta.url));
const MARKER = "<!-- smoke -->";

const readJson = (path) => JSON.parse(readFileSync(path, "utf8"));

const run = (command, args, cwd) =>
  execFileSync(command, args, { cwd, stdio: "inherit", timeout: 300_000 });

// `npm` is a .cmd file on Windows, which cannot be started directly. `npm run`
// says where its own JavaScript is.
const npm = (args, cwd) => {
  const cli = process.env.npm_execpath;
  if (cli === undefined) run("npm", args, cwd);
  else run(process.execPath, [cli, ...args], cwd);
};

const publishablePackages = () =>
  readdirSync(workspace, { withFileTypes: true })
    .filter((entry) => entry.isDirectory() && entry.name !== "node_modules")
    .map((entry) => join(workspace, entry.name))
    .filter((directory) => existsSync(join(directory, "package.json")))
    .map((directory) => ({
      directory,
      manifest: readJson(join(directory, "package.json")),
    }))
    .filter(({ manifest }) => manifest.private !== true);

/** Returns the body of every ```ts block that has the marker line above it. */
const markedBlocks = (readmePath) => {
  const lines = readFileSync(readmePath, "utf8").split(/\r?\n/);
  return lines.flatMap((line, index) => {
    if (line.trim() !== MARKER) return [];
    const where = `${readmePath}:${index + 1}`;
    // Prettier puts an empty line after the marker.
    const fence = lines[index + 1]?.trim() === "" ? index + 2 : index + 1;
    if (lines[fence]?.trim() !== "```ts") {
      throw new Error(`${where}: ${MARKER} must be directly above a \`\`\`ts`);
    }
    const end = lines.findIndex(
      (candidate, at) => at > fence && candidate.trim() === "```",
    );
    if (end === -1) throw new Error(`${where}: unterminated code block`);
    return [`${lines.slice(fence + 1, end).join("\n")}\n`];
  });
};

/** One import-only file per package, plus one file per marked README block. */
const sourcesFor = ({ directory, manifest }) => {
  const slug = manifest.name.replace(/^@/, "").replace("/", "-");
  const importOnly = `import * as library from "${manifest.name}";\n\nif (typeof library !== "object") throw new Error("import failed");\n`;
  const blocks = markedBlocks(join(directory, "README.md"));
  console.log(`${manifest.name}: ${blocks.length} marked README block(s)`);
  return [
    [`${slug}-import`, importOnly],
    ...blocks.map((block, index) => [`${slug}-readme-${index + 1}`, block]),
  ];
};

const pack = ({ directory }, destination) => {
  mkdirSync(destination);
  npm(
    ["pack", "--ignore-scripts", "--pack-destination", destination],
    directory,
  );
  const [tarball] = readdirSync(destination);
  return join(destination, tarball);
};

const consumerTsconfig = {
  compilerOptions: {
    target: "ES2022",
    module: "NodeNext",
    moduleResolution: "NodeNext",
    lib: ["ES2022", "DOM"],
    types: [],
    strict: true,
    exactOptionalPropertyTypes: true,
    noUncheckedIndexedAccess: true,
    verbatimModuleSyntax: true,
    skipLibCheck: false,
    rootDir: "src",
    outDir: "out",
  },
  include: ["src"],
};

const smoke = (temporary) => {
  const packages = publishablePackages();
  if (packages.length === 0) throw new Error("No publishable packages found");

  const tarballs = packages.map((entry, index) =>
    pack(entry, join(temporary, `tarball-${index}`)),
  );
  const consumer = join(temporary, "consumer");
  mkdirSync(join(consumer, "src"), { recursive: true });
  const writeJson = (name, value) =>
    writeFileSync(join(consumer, name), JSON.stringify(value, null, 2));
  writeJson("package.json", { private: true, type: "module" });
  writeJson("tsconfig.json", consumerTsconfig);

  const { devDependencies } = readJson(join(workspace, "package.json"));
  npm(
    [
      "install",
      "--no-audit",
      "--no-fund",
      ...tarballs,
      `typescript@${devDependencies.typescript}`,
    ],
    consumer,
  );
  for (const { manifest } of packages) {
    const installed = join(consumer, "node_modules", manifest.name);
    if (lstatSync(installed).isSymbolicLink()) {
      throw new Error(`${manifest.name} is a link, not the packed tarball`);
    }
  }

  const sources = packages.flatMap(sourcesFor);
  for (const [name, code] of sources) {
    writeFileSync(join(consumer, "src", `${name}.ts`), code);
  }
  run(
    process.execPath,
    [join(consumer, "node_modules", "typescript", "bin", "tsc")],
    consumer,
  );
  for (const [name] of sources) {
    console.log(`run ${name}`);
    run(process.execPath, [join("out", `${name}.js`)], consumer);
  }
  console.log(`smoke test passed (${sources.length} file(s))`);
};

const temporary = mkdtempSync(join(tmpdir(), "limitful-smoke-"));
try {
  smoke(temporary);
} finally {
  rmSync(temporary, { recursive: true, force: true });
}
