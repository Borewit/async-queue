import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vitest/config';

// The tests import the package by its name.
// By default that resolves to the TypeScript sources, with `--mode build` to the compiled JavaScript which gets published.
export default defineConfig(({ mode }) => {
  const target = fileURLToPath(new URL(mode === 'build' ? './lib/queue.js' : './lib/queue.ts', import.meta.url));
  if (!existsSync(target)) {
    // Without this check, a missing build is silently replaced by the TypeScript source
    throw new Error(`${target} not found, run the build first`);
  }
  return {
    resolve: {
      alias: {
        '@borewit/async-queue': target
      }
    },
    test: {
      coverage: {
        include: ['lib/**/*.ts'],
        reporter: ['text', 'lcov']
      }
    }
  };
});
