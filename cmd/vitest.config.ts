import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['test/**/*.test.ts'],
    // Real process tests and one Redis: never run suites in parallel.
    maxWorkers: 2,
    testTimeout: 30_000,
  },
});
