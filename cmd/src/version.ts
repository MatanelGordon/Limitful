import { readFileSync } from "node:fs";

/**
 * The version in this package's package.json. The file is one level above both
 * `src/` and `dist/`, so the same path works in tests and in the built package.
 */
export const readVersion = (): string => {
  const path = new URL("../package.json", import.meta.url);
  const manifest: unknown = JSON.parse(readFileSync(path, "utf8"));
  if (
    typeof manifest === "object" &&
    manifest !== null &&
    "version" in manifest &&
    typeof manifest.version === "string"
  ) {
    return manifest.version;
  }
  throw new Error(`${path.pathname} has no "version" string.`);
};
