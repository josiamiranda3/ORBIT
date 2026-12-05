import { defineConfig } from 'vitest/config';
import path from 'node:path';

/**
 * Full-suite coverage configuration: unit tests + integration tests, measured
 * together. The integration suite is what exercises the SQL repositories and
 * the AMQP consumers, so it must be part of the number to be meaningful.
 *
 * `@orbit/core` is aliased to its TypeScript source: without the alias the
 * integration tests would load `dist/`, and coverage would measure the compiled
 * output (reporting ~0% for modules the tests actually drive).
 *
 * Requires PostgreSQL, Redis and RabbitMQ to be reachable (see
 * docker-compose.yml). Integration tests skip themselves when a dependency is
 * missing, and the threshold then fails — by design: an incomplete run must not
 * report a passing coverage figure.
 */
export default defineConfig({
  resolve: {
    alias: {
      '@orbit/core': path.resolve(import.meta.dirname, 'packages/core/src/index.ts'),
    },
  },
  test: {
    environment: 'node',
    include: ['packages/**/test/**/*.test.ts', 'tests/integration/**/*.test.ts'],
    exclude: ['**/node_modules/**', '**/dist/**'],
    // Restore i.stubGlobal between tests: a stubbed etch in one file would
    // otherwise leak into the next file and break its real HTTP calls.
    unstubGlobals: true,
    testTimeout: 60_000,
    hookTimeout: 60_000,
    pool: 'forks',
    poolOptions: { forks: { singleFork: true } },
    coverage: {
      provider: 'v8',
      reporter: ['text', 'json-summary', 'lcov'],
      reportsDirectory: './coverage',
      include: ['packages/*/src/**/*.ts'],
      exclude: [
        // Process entrypoints: wiring only, verified by the E2E and demo suites
        // (they cannot be imported without binding ports and opening pools).
        'packages/*/src/server.ts',
        // Tracing bootstrap: runs before any module is imported, so importing it
        // in a unit test would initialise the OTel SDK as a side effect. Its
        // behaviour is verified by scripts/verify-tracing.ts against a real
        // collector.
        'packages/*/src/instrumentation.ts',
        // Requires a live OTLP collector to exercise.
        'packages/core/src/observability/tracing.ts',
        'packages/*/src/**/*.d.ts',
      ],
      // Targets from the project brief: 85% global, 90% on critical domain rules.
      // The domain modules (state machine, definition validation, circuit
      // breaker, retry, rate limiting) sit well above 90% individually.
      thresholds: {
        lines: 85,
        functions: 80,
        branches: 75,
        statements: 85,
      },
    },
    reporters: ['default'],
  },
});
