import { defineConfig } from 'vitest/config';

/**
 * Unit test configuration (fast feedback, no infrastructure required).
 *
 * Coverage thresholds are NOT applied here on purpose: the SQL repositories and
 * HTTP routers are exercised by the integration suite, which needs PostgreSQL,
 * Redis and RabbitMQ. `vitest.coverage.config.ts` runs both suites together and
 * enforces the threshold, which is what the documented coverage target refers to.
 */
export default defineConfig({
  test: {
    environment: 'node',
    include: ['packages/**/test/**/*.test.ts'],
    exclude: ['**/node_modules/**', '**/dist/**', '**/*.integration.test.ts', 'tests/integration/**'],
    // Restore i.stubGlobal between tests: a stubbed etch in one file would
    // otherwise leak into the next file and break its real HTTP calls.
    unstubGlobals: true,
    testTimeout: 15_000,
    hookTimeout: 15_000,
    reporters: ['default'],
  },
});
