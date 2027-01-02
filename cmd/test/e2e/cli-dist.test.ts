import { spawnSync } from "node:child_process";
import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const cli = fileURLToPath(new URL("../../dist/cli.js", import.meta.url));
const built = existsSync(cli);

// The built bin is the only thing users run, so it gets one real-process test.
// `npm run ci` builds before testing, so it always runs there.
describe.skipIf(!built)(
  built
    ? "the built dist/cli.js"
    : "the built dist/cli.js (skipped: dist/ is missing, run `npm run build` first)",
  () => {
    it("prints the version and exits 0", () => {
      const child = spawnSync(process.execPath, [cli, "--version"], {
        encoding: "utf8",
      });

      expect(child.status).toBe(0);
      expect(child.stderr).toBe("");
      expect(child.stdout).toMatch(/^\d+\.\d+\.\d+\S*\n$/);
    });

    it("exits 2 for a command that is not implemented yet", () => {
      const child = spawnSync(process.execPath, [cli, "each"], {
        encoding: "utf8",
      });

      expect(child.status).toBe(2);
      expect(child.stdout).toBe("");
      expect(child.stderr).toContain("not implemented yet");
    });
  },
);
