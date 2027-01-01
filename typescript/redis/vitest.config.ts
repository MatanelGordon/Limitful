import { fileURLToPath } from "node:url";
import { defineConfig, mergeConfig } from "vitest/config";
import shared from "../vitest.shared.mts";

export default mergeConfig(
  shared,
  defineConfig({
    resolve: {
      // The source, so that tests need no build and share its test helpers.
      alias: {
        limitful: fileURLToPath(
          new URL("../main/src/index.ts", import.meta.url),
        ),
      },
    },
  }),
);
