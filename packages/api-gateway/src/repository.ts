/**
 * Gateway persistence: routes, users, clients, API keys, refresh tokens,
 * idempotency records. All SQL is centralised here.
 */
import { ConflictError, type Database } from '@orbit/core';
import type { CreateRouteInput, RouteRecord, LoadBalancingStrategyName } from './domain.js';

interface RouteRow {
  id: string;
  name: string;
  path_prefix: string;
  target_service: string;
  methods: string[];
  strip_prefix: boolean;
  rewrite_path: string | null;
  api_version: string;
  load_balancer: string;
  timeout_ms: number;
  retry_policy: unknown;
  rate_limit: unknown;
  auth_required: boolean;
  required_permission: string | null;
  is_active: boolean;
  created_by: string | null;
  created_at: Date;
  updated_at: Date;
}

function toRoute(row: RouteRow): RouteRecord {
  return {
    id: row.id,
    name: row.name,
    pathPrefix: row.path_prefix,
    targetService: row.target_service,
    methods: row.methods,
    stripPrefix: row.strip_prefix,
    rewritePath: row.rewrite_path,
    apiVersion: row.api_version,
    loadBalancer: row.load_balancer as LoadBalancingStrategyName,
    timeoutMs: row.timeout_ms,
    retryPolicy: (row.retry_policy as RouteRecord['retryPolicy']) ?? { maxAttempts: 2, initialDelayMs: 50, maxDelayMs: 500, backoffMultiplier: 2, jitter: true },
    rateLimit: (row.rate_limit as RouteRecord['rateLimit']) ?? null,
    authRequired: row.auth_required,
    requiredPermission: row.required_permission,
    isActive: row.is_active,
    createdBy: row.created_by,
    createdAt: row.created_at.toISOString(),
    updatedAt: row.updated_at.toISOString(),
  };
}

export interface UserRow {
  id: string;
  email: string;
  password_hash: string;
  role: string;
  display_name: string | null;
  token_version: number;
  is_active: boolean;
}

export interface ClientRow {
  id: string;
  client_id: string;
  name: string;
  kind: string;
  is_active: boolean;
  contact_email: string | null;
}

export interface ApiKeyRow {
  id: string;
  client_id: string;
  name: string;
  key_prefix: string;
  key_hash: string;
  role: string;
  scopes: string[];
  rate_limit_rps: number | null;
  rate_limit_burst: number | null;
  expires_at: Date | null;
  revoked_at: Date | null;
  client_external_id: string;
  client_active: boolean;
  client_name: string;
}

export class GatewayRepository {
  private readonly db: Database;

  public constructor(db: Database) {
    this.db = db;
  }

  // --- routes -------------------------------------------------------------

  public async listRoutes(params: { limit: number; offset: number; activeOnly: boolean; targetService?: string | undefined }): Promise<{ routes: RouteRecord[]; total: number }> {
    const filters: string[] = [];
    const values: unknown[] = [];
    if (params.activeOnly) filters.push('is_active = TRUE');
    if (params.targetService) {
      values.push(params.targetService);
      filters.push(`target_service = $${values.length}`);
    }
    const where = filters.length > 0 ? `WHERE ${filters.join(' AND ')}` : '';
    const total = await this.db.one<{ total: string }>(`SELECT count(*)::text AS total FROM routes ${where}`, values);

    values.push(params.limit, params.offset);
    const rows = await this.db.many<RouteRow>(
      `SELECT * FROM routes ${where} ORDER BY path_prefix, name LIMIT $${values.length - 1} OFFSET $${values.length}`,
      values,
    );
    return { routes: rows.map(toRoute), total: Number(total?.total ?? 0) };
  }

  public async findRouteById(id: string): Promise<RouteRecord | null> {
    const row = await this.db.one<RouteRow>('SELECT * FROM routes WHERE id = $1', [id]);
    return row ? toRoute(row) : null;
  }

  public async createRoute(input: CreateRouteInput, createdBy: string): Promise<RouteRecord> {
    const row = await this.db.one<RouteRow>(
      `INSERT INTO routes
         (name, path_prefix, target_service, methods, strip_prefix, rewrite_path, api_version,
          load_balancer, timeout_ms, retry_policy, rate_limit, auth_required, required_permission,
          is_active, created_by)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11::jsonb,$12,$13,$14,$15)
       ON CONFLICT (path_prefix, target_service, api_version) DO NOTHING
       RETURNING *`,
      [
        input.name,
        input.pathPrefix,
        input.targetService,
        input.methods,
        input.stripPrefix,
        input.rewritePath ?? null,
        input.apiVersion,
        input.loadBalancer,
        input.timeoutMs,
        JSON.stringify(input.retryPolicy),
        input.rateLimit ? JSON.stringify(input.rateLimit) : null,
        input.authRequired,
        input.requiredPermission ?? null,
        input.isActive,
        createdBy,
      ],
    );
    if (!row) {
      // A route with the same (prefix, service, version) already exists. That is
      // a client error, not a server error: surface it as 409 with the existing
      // route id so the caller can PATCH instead of retrying blindly.
      const existing = await this.db.one<{ id: string }>(
        'SELECT id FROM routes WHERE path_prefix = $1 AND target_service = $2 AND api_version = $3',
        [input.pathPrefix, input.targetService, input.apiVersion],
      );
      throw new ConflictError(
        'A route with this path prefix, target service and API version already exists',
        'ROUTE_ALREADY_EXISTS',
        { routeId: existing?.id },
      );
    }
    return toRoute(row);
  }

  public async updateRoute(id: string, patch: Partial<CreateRouteInput>): Promise<RouteRecord | null> {
    const mappings: Array<[keyof CreateRouteInput, string, boolean]> = [
      ['name', 'name', false],
      ['pathPrefix', 'path_prefix', false],
      ['targetService', 'target_service', false],
      ['methods', 'methods', false],
      ['stripPrefix', 'strip_prefix', false],
      ['rewritePath', 'rewrite_path', false],
      ['apiVersion', 'api_version', false],
      ['loadBalancer', 'load_balancer', false],
      ['timeoutMs', 'timeout_ms', false],
      ['retryPolicy', 'retry_policy', true],
      ['rateLimit', 'rate_limit', true],
      ['authRequired', 'auth_required', false],
      ['requiredPermission', 'required_permission', false],
      ['isActive', 'is_active', false],
    ];

    const sets: string[] = [];
    const values: unknown[] = [];
    for (const [key, column, json] of mappings) {
      const value = patch[key];
      if (value === undefined) continue;
      values.push(json && value !== null ? JSON.stringify(value) : value);
      sets.push(`${column} = $${values.length}${json ? '::jsonb' : ''}`);
    }
    if (sets.length === 0) return this.findRouteById(id);

    values.push(id);
    const row = await this.db.one<RouteRow>(
      `UPDATE routes SET ${sets.join(', ')}, updated_at = now() WHERE id = $${values.length} RETURNING *`,
      values,
    );
    return row ? toRoute(row) : null;
  }

  public async deleteRoute(id: string): Promise<boolean> {
    const result = await this.db.query('DELETE FROM routes WHERE id = $1', [id]);
    return (result.rowCount ?? 0) > 0;
  }

  // --- identity -----------------------------------------------------------

  public async findUserByEmail(email: string): Promise<UserRow | null> {
    return this.db.one<UserRow>('SELECT * FROM users WHERE lower(email) = lower($1)', [email]);
  }

  public async findUserById(id: string): Promise<UserRow | null> {
    return this.db.one<UserRow>('SELECT * FROM users WHERE id = $1', [id]);
  }

  public async touchLogin(userId: string): Promise<void> {
    await this.db.query('UPDATE users SET last_login_at = now(), updated_at = now() WHERE id = $1', [userId]);
  }

  public async insertRefreshToken(input: { userId: string; tokenHash: string; ttlSeconds: number; userAgent?: string | undefined; ip?: string | undefined }): Promise<string> {
    const row = await this.db.one<{ id: string }>(
      `INSERT INTO refresh_tokens (user_id, token_hash, expires_at, user_agent, ip_address)
       VALUES ($1, $2, now() + make_interval(secs => $3), $4, $5) RETURNING id`,
      [input.userId, input.tokenHash, input.ttlSeconds, input.userAgent ?? null, input.ip ?? null],
    );
    if (!row) throw new Error('refresh token insert failed');
    return row.id;
  }

  public async consumeRefreshToken(tokenHash: string): Promise<{ id: string; user_id: string; revoked_at: Date | null; expires_at: Date } | null> {
    return this.db.one<{ id: string; user_id: string; revoked_at: Date | null; expires_at: Date }>(
      'SELECT id, user_id, revoked_at, expires_at FROM refresh_tokens WHERE token_hash = $1',
      [tokenHash],
    );
  }

  public async revokeRefreshToken(id: string, replacedBy?: string): Promise<void> {
    await this.db.query('UPDATE refresh_tokens SET revoked_at = now(), replaced_by = $2 WHERE id = $1 AND revoked_at IS NULL', [id, replacedBy ?? null]);
  }

  public async revokeAllUserTokens(userId: string): Promise<void> {
    await this.db.query('UPDATE refresh_tokens SET revoked_at = now() WHERE user_id = $1 AND revoked_at IS NULL', [userId]);
  }

  public async bumpTokenVersion(userId: string): Promise<void> {
    await this.db.query('UPDATE users SET token_version = token_version + 1, updated_at = now() WHERE id = $1', [userId]);
  }

  public async findApiKeyByPrefix(prefix: string): Promise<ApiKeyRow[]> {
    return this.db.many<ApiKeyRow>(
      `SELECT k.*, c.client_id AS client_external_id, c.is_active AS client_active, c.name AS client_name
       FROM api_keys k JOIN clients c ON c.id = k.client_id
       WHERE k.key_prefix = $1 AND k.revoked_at IS NULL`,
      [prefix],
    );
  }

  public async touchApiKey(id: string): Promise<void> {
    await this.db.query('UPDATE api_keys SET last_used_at = now() WHERE id = $1', [id]);
  }

  public async findClientByExternalId(clientId: string): Promise<ClientRow | null> {
    return this.db.one<ClientRow>('SELECT * FROM clients WHERE client_id = $1', [clientId]);
  }

  public async createClient(input: { clientId: string; name: string; kind: string; contactEmail?: string | undefined }): Promise<ClientRow> {
    const row = await this.db.one<ClientRow>(
      `INSERT INTO clients (client_id, name, kind, contact_email) VALUES ($1,$2,$3,$4) RETURNING *`,
      [input.clientId, input.name, input.kind, input.contactEmail ?? null],
    );
    if (!row) throw new Error('client insert failed');
    return row;
  }

  public async createApiKey(input: {
    clientId: string;
    name: string;
    keyPrefix: string;
    keyHash: string;
    role: string;
    scopes: string[];
    expiresInDays?: number | undefined;
    rateLimitRps?: number | undefined;
    rateLimitBurst?: number | undefined;
  }): Promise<{ id: string }> {
    const row = await this.db.one<{ id: string }>(
      `INSERT INTO api_keys (client_id, name, key_prefix, key_hash, role, scopes, rate_limit_rps, rate_limit_burst, expires_at)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8, CASE WHEN $9::int IS NULL THEN NULL ELSE now() + make_interval(days => $9::int) END)
       RETURNING id`,
      [input.clientId, input.name, input.keyPrefix, input.keyHash, input.role, input.scopes, input.rateLimitRps ?? null, input.rateLimitBurst ?? null, input.expiresInDays ?? null],
    );
    if (!row) throw new Error('api key insert failed');
    return row;
  }

  // --- idempotency --------------------------------------------------------

  public async beginIdempotentRequest(input: { scope: string; key: string; requestHash: string; lockSeconds: number }): Promise<{ acquired: boolean; record: { status: string; response_status: number | null; response_body: unknown; request_hash: string } | null }> {
    return this.db.withTransaction(async (client) => {
      const inserted = await client.query<{ id: string }>(
        `INSERT INTO idempotency_keys (scope, idempotency_key, request_hash, status, locked_until)
         VALUES ($1,$2,$3,'IN_PROGRESS', now() + make_interval(secs => $4))
         ON CONFLICT (scope, idempotency_key) DO NOTHING
         RETURNING id`,
        [input.scope, input.key, input.requestHash, input.lockSeconds],
      );
      if ((inserted.rowCount ?? 0) > 0) return { acquired: true, record: null };

      // A record exists: either a completed response to replay, or a request
      // still in flight (which the caller must not duplicate).
      const existing = await client.query<{ status: string; response_status: number | null; response_body: unknown; request_hash: string; locked_until: Date | null }>(
        'SELECT status, response_status, response_body, request_hash, locked_until FROM idempotency_keys WHERE scope = $1 AND idempotency_key = $2',
        [input.scope, input.key],
      );
      const row = existing.rows[0];
      if (!row) return { acquired: true, record: null };

      if (row.status === 'IN_PROGRESS' && row.locked_until && row.locked_until.getTime() < Date.now()) {
        // The previous attempt died mid-flight; take over the slot.
        await client.query(
          "UPDATE idempotency_keys SET status = 'IN_PROGRESS', locked_until = now() + make_interval(secs => $3), updated_at = now() WHERE scope = $1 AND idempotency_key = $2",
          [input.scope, input.key, input.lockSeconds],
        );
        return { acquired: true, record: null };
      }

      return {
        acquired: false,
        record: { status: row.status, response_status: row.response_status, response_body: row.response_body, request_hash: row.request_hash },
      };
    });
  }

  public async completeIdempotentRequest(input: { scope: string; key: string; status: number; body: unknown; statusFlag?: 'COMPLETED' | 'FAILED' }): Promise<void> {
    await this.db.query(
      `UPDATE idempotency_keys
         SET status = $4, response_status = $3, response_body = $5::jsonb, locked_until = NULL, updated_at = now()
       WHERE scope = $1 AND idempotency_key = $2`,
      [input.scope, input.key, input.status, input.statusFlag ?? (input.status < 500 ? 'COMPLETED' : 'FAILED'), JSON.stringify(input.body)],
    );
  }

  public async systemOverview(): Promise<{ routes: number; activeRoutes: number; users: number; clients: number; apiKeys: number }> {
    const row = await this.db.one<{ routes: string; active_routes: string; users: string; clients: string; api_keys: string }>(
      `SELECT
         (SELECT count(*) FROM routes)::text AS routes,
         (SELECT count(*) FROM routes WHERE is_active)::text AS active_routes,
         (SELECT count(*) FROM users WHERE is_active)::text AS users,
         (SELECT count(*) FROM clients WHERE is_active)::text AS clients,
         (SELECT count(*) FROM api_keys WHERE revoked_at IS NULL)::text AS api_keys`,
    );
    return {
      routes: Number(row?.routes ?? 0),
      activeRoutes: Number(row?.active_routes ?? 0),
      users: Number(row?.users ?? 0),
      clients: Number(row?.clients ?? 0),
      apiKeys: Number(row?.api_keys ?? 0),
    };
  }
}
