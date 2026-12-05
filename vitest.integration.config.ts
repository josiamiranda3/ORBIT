import { defineConfig } from 'vitest/config';

/**
 * Integration tests hit real PostgreSQL/Redis/RabbitMQ. They are excluded from
 * the unit run and are executed only when the infrastructure is reachable.
 */
export default defineConfig({
  test: {
    environment: 'node',
    include: ['tests/integration/**/*.test.ts', 'packages/**/test/**/*.integration.test.ts'],
    // Restore i.stubGlobal between tests: a stubbed etch in one file would
    // otherwise leak into the next file and break its real HTTP calls.
    unstubGlobals: true,
    testTimeout: 60_000,
    hookTimeout: 60_000,
    pool: 'forks',
    poolOptions: { forks: { singleFork: true } },
    reporters: ['default'],
  },
});
