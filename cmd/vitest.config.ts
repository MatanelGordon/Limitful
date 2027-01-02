import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    include: ["test/**/*.{test,spec}.ts"],
    // One worker: these tests start real child processes and must be gentle on
    // a machine that is also doing other work.
    maxWorkers: 1,
    testTimeout: 30_000,
    coverage: {
      provider: "v8",
      include: ["src/**/*.ts"],
      // cli.ts only forwards process.argv to main(); test/e2e runs the built
      // file in a child process, which coverage does not see.
      exclude: ["src/cli.ts"],
      reporter: ["text-summary", "json-summary", "lcov"],
      thresholds: { lines: 80, branches: 80, functions: 80, statements: 80 },
    },
  },
});
