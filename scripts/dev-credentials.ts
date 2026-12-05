/**
 * Development credentials — single source of truth for local scripts.
 *
 * These values are **development placeholders only**. They match the defaults in
 * `docker-compose.yml` and `.env.example` so a fresh clone works without
 * configuration, which is why they are committed. That is a deliberate
 * convenience for a local demo, not a security posture:
 *
 *  - every value is obviously fake (`change-me-dev-only-…`) and long enough to
 *    satisfy the production validation in `packages/core/src/config.ts`, which
 *    refuses to start with these defaults when `NODE_ENV=production`;
 *  - nothing here is used by the deployed containers, which read real secrets
 *    from the environment;
 *  - centralising them means a reviewer can see the entire set in one place
 *    instead of grepping for scattered literals.
 *
 * Before deploying anywhere, replace every value via environment variables. See
 * docs/SECURITY.md.
 */

/** Development JWT signing secret (HS256). */
export const DEV_JWT_SECRET = 'change-me-dev-only-jwt-secret-0000000000000000000000000000';

/** Development service-to-service HMAC secret. */
export const DEV_SERVICE_AUTH_SECRET = 'change-me-dev-only-service-secret-00000000000000000000000';

/** Bootstrap administrator created by `npm run demo:seed`. */
export const DEV_ADMIN_EMAIL = 'admin@orbit.local';
export const DEV_ADMIN_PASSWORD = 'OrbitAdmin!2024';

/** Local infrastructure credentials (match docker-compose.yml defaults). */
export const DEV_POSTGRES_PASSWORD = 'orbit_local_password';
export const DEV_DATABASE_URL = `postgresql://orbit:${DEV_POSTGRES_PASSWORD}@localhost:55432/orbit`;

/**
 * Marks a credential set as development-only.
 *
 * Called by the scripts so a misconfigured environment fails loudly instead of
 * silently using a committed password against a real deployment.
 */
export function assertDevelopmentCredentials(): void {
  if (process.env['ORBIT_ALLOW_DEV_CREDENTIALS'] === 'false') {
    throw new Error(
      'Development credentials are disabled (ORBIT_ALLOW_DEV_CREDENTIALS=false). ' +
        'Provide real secrets via the environment instead of running a demo script.',
    );
  }
  if (process.env['NODE_ENV'] === 'production' && process.env['ORBIT_ALLOW_DEV_CREDENTIALS'] !== 'true') {
    throw new Error(
      'Refusing to run a demo script with development credentials while NODE_ENV=production. ' +
        'Set ORBIT_ALLOW_DEV_CREDENTIALS=true only for a deliberate local demo.',
    );
  }
}
