import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    // Integration files share real databases, so files run one at a time.
    fileParallelism: false,
    projects: [
      { test: { name: 'unit', include: ['services/**/test/**/*.test.ts'], environment: 'node' } },
      {
        test: {
          name: 'integration',
          include: ['tests/integration/**/*.test.ts'],
          environment: 'node',
          testTimeout: 30_000,
          hookTimeout: 30_000,
          fileParallelism: false,
        },
      },
    ],
  },
});
