// @ts-check
import eslint from '@eslint/js';
import tseslint from 'typescript-eslint';

export default tseslint.config(
  {
    ignores: [
      '**/dist/**',
      '**/node_modules/**',
      '**/coverage/**',
      '**/*.d.ts',
      'services/**',
      'tests/**',
      'vitest.config.ts',
      'vitest.integration.config.ts',
      'vitest.coverage.config.ts',
      '.venv/**',
      'eslint.config.js',
      'scripts/**',
      'artifacts/**',
      // Standalone CI helpers: plain ESM run by the workflow, outside the
      // TypeScript project (so `projectService` cannot type them) and expected to
      // write to stdout, which `no-console` forbids. They are exercised by the
      // workflow itself and by the edge-case checks in the engineering audit.
      '.github/scripts/**',
    ],
  },
  eslint.configs.recommended,
  ...tseslint.configs.recommendedTypeChecked,
  {
    languageOptions: {
      parserOptions: {
        projectService: true,
        tsconfigRootDir: import.meta.dirname,
      },
    },
    rules: {
      '@typescript-eslint/no-explicit-any': 'error',
      '@typescript-eslint/no-floating-promises': 'error',
      '@typescript-eslint/no-misused-promises': 'error',
      '@typescript-eslint/consistent-type-imports': ['error', { prefer: 'type-imports' }],
      '@typescript-eslint/explicit-function-return-type': 'off',
      '@typescript-eslint/restrict-template-expressions': ['error', { allowNumber: true }],
      // Interface implementations over async signatures (e.g. a Redis-compatible
      // in-memory backend) legitimately return already-resolved promises.
      '@typescript-eslint/require-await': 'off',
      // expect(proxy.execute) reads a method reference for assertion only; the
      // receiver is irrelevant and the rule would force awkward workarounds in
      // tests.
      '@typescript-eslint/unbound-method': 'off',
      '@typescript-eslint/no-unused-vars': ['error', { argsIgnorePattern: '^_', varsIgnorePattern: '^_' }],
      'no-console': ['error', { allow: ['error'] }],
      eqeqeq: ['error', 'always'],
    },
  },
);
