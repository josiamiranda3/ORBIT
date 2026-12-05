/**
 * Registry persistence. All SQL for the registry lives here; the service layer
 * never builds queries and the routes never touch the database.
 */
import type { Database } from '@orbit/core';
import type { HealthStatus, InstanceStatus, ServiceInstanceRecord, ServiceRecord } from './domain.js';

interface ServiceRow {
  id: string;
  name: string;
  display_name: string | null;
  description: string | null;
  owner: string | null;
  created_at: Date;
  updated_at: Date;
  instance_count?: string;
  healthy_count?: string;
}

interface InstanceRow {
  id: string;
  service_name: string;
  instance_id: string;
  host: string;
  port: number;
  protocol: string;
  base_path: string;
  version: string;
  weight: number;
  health_status: string;
  health_checked_at: Date | null;
  consecutive_failures: number;
  consecutive_successes: number;
  last_latency_ms: number | null;
  metadata: Record<string, string | number | boolean>;
  registered_at: Date;
  last_heartbeat_at: Date;
  expires_at: Date;
  status: string;
  health_check_path: string;
}

const INSTANCE_COLUMNS = `
  id, service_name, instance_id, host, port, protocol, base_path, version, weight,
  health_status, health_checked_at, consecutive_failures, consecutive_successes,
  last_latency_ms, metadata, registered_at, last_heartbeat_at, expires_at, status,
  health_check_path
`;

function toInstance(row: InstanceRow): ServiceInstanceRecord {
  return {
    id: row.id,
    serviceName: row.service_name,
    instanceId: row.instance_id,
    host: row.host,
    port: row.port,
    protocol: row.protocol === 'https' ? 'https' : 'http',
    basePath: row.base_path,
    version: row.version,
    weight: row.weight,
    healthStatus: row.health_status as HealthStatus,
    healthCheckedAt: row.health_checked_at ? row.health_checked_at.toISOString() : null,
    consecutiveFailures: row.consecutive_failures,
    consecutiveSuccesses: row.consecutive_successes,
    lastLatencyMs: row.last_latency_ms,
    metadata: row.metadata ?? {},
    registeredAt: row.registered_at.toISOString(),
    lastHeartbeatAt: row.last_heartbeat_at.toISOString(),
    expiresAt: row.expires_at.toISOString(),
    status: row.status as InstanceStatus,
    healthCheckPath: row.health_check_path || '/health',
  };
}

function toService(row: ServiceRow, instances?: ServiceInstanceRecord[]): ServiceRecord {
  return {
    id: row.id,
    name: row.name,
    displayName: row.display_name,
    description: row.description,
    owner: row.owner,
    createdAt: row.created_at.toISOString(),
    updatedAt: row.updated_at.toISOString(),
    instanceCount: row.instance_count === undefined ? undefined : Number(row.instance_count),
    healthyCount: row.healthy_count === undefined ? undefined : Number(row.healthy_count),
    instances,
  };
}

export class RegistryRepository {
  private readonly db: Database;

  public constructor(db: Database) {
    this.db = db;
  }

  /** Upserts the service row and refreshes (or inserts) the instance. */
  public async register(input: {
    serviceName: string;
    instanceId: string;
    host: string;
    port: number;
    protocol: 'http' | 'https';
    basePath: string;
    version: string;
    weight: number;
    metadata: Record<string, string | number | boolean>;
    ttlSeconds: number;
    healthCheckPath: string;
    displayName?: string | undefined;
    description?: string | undefined;
    owner?: string | undefined;
  }): Promise<{ instance: ServiceInstanceRecord; created: boolean }> {
    return this.db.withTransaction(async (client) => {
      await client.query(
        `INSERT INTO services (name, display_name, description, owner)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (name) DO UPDATE
           SET display_name = COALESCE(EXCLUDED.display_name, services.display_name),
               description  = COALESCE(EXCLUDED.description, services.description),
               owner        = COALESCE(EXCLUDED.owner, services.owner),
               updated_at   = now()`,
        [input.serviceName, input.displayName ?? null, input.description ?? null, input.owner ?? null],
      );

      const existing = await client.query<{ id: string }>(
        'SELECT id FROM service_instances WHERE service_name = $1 AND instance_id = $2',
        [input.serviceName, input.instanceId],
      );

      const result = await client.query<InstanceRow>(
        `INSERT INTO service_instances
           (service_name, instance_id, host, port, protocol, base_path, version, weight,
            metadata, health_status, status, registered_at, last_heartbeat_at, expires_at,
            health_check_path)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, 'UNKNOWN', 'ACTIVE', now(), now(),
                 now() + make_interval(secs => $10), $11)
         ON CONFLICT (service_name, instance_id) DO UPDATE
           SET host = EXCLUDED.host,
               port = EXCLUDED.port,
               protocol = EXCLUDED.protocol,
               base_path = EXCLUDED.base_path,
               version = EXCLUDED.version,
               weight = EXCLUDED.weight,
               metadata = EXCLUDED.metadata,
               health_check_path = EXCLUDED.health_check_path,
               status = 'ACTIVE',
               deregistered_at = NULL,
               last_heartbeat_at = now(),
               expires_at = EXCLUDED.expires_at,
               -- Re-registration resets the probe counters so a restarted
               -- instance is re-evaluated from scratch.
               consecutive_failures = 0,
               consecutive_successes = 0,
               updated_at = now()
         RETURNING ${INSTANCE_COLUMNS}`,
        [
          input.serviceName,
          input.instanceId,
          input.host,
          input.port,
          input.protocol,
          input.basePath,
          input.version,
          input.weight,
          JSON.stringify(input.metadata),
          input.ttlSeconds,
          input.healthCheckPath,
        ],
      );

      const row = result.rows[0];
      if (!row) throw new Error('registration did not return a row');
      await client.query(
        'INSERT INTO registry_events (event_type, service_name, instance_id, payload) VALUES ($1, $2, $3, $4::jsonb)',
        ['INSTANCE_REGISTERED', input.serviceName, row.id, JSON.stringify({ version: input.version })],
      );
      return { instance: toInstance(row), created: existing.rowCount === 0 };
    });
  }

  public async heartbeat(serviceName: string, instanceKey: string, ttlSeconds: number, healthCheckPath?: string): Promise<ServiceInstanceRecord | null> {
    const row = await this.db.one<InstanceRow>(
      `UPDATE service_instances
         SET last_heartbeat_at = now(),
             expires_at = now() + make_interval(secs => $3),
             status = 'ACTIVE',
             updated_at = now(),
             health_check_path = COALESCE($4::text, health_check_path)
       WHERE (instance_id = $2 OR id::text = $2) AND service_name = $1 AND status <> 'DEREGISTERED'
       RETURNING ${INSTANCE_COLUMNS}`,
      [serviceName, instanceKey, ttlSeconds, healthCheckPath ?? null],
    );
    return row ? toInstance(row) : null;
  }

  public async findByInstance(serviceName: string, instanceKey: string): Promise<ServiceInstanceRecord | null> {
    const row = await this.db.one<InstanceRow>(
      `SELECT ${INSTANCE_COLUMNS} FROM service_instances
       WHERE service_name = $1 AND (instance_id = $2 OR id::text = $2)`,
      [serviceName, instanceKey],
    );
    return row ? toInstance(row) : null;
  }

  public async listServices(params: {
    limit: number;
    offset: number;
    search?: string | undefined;
    healthStatus?: HealthStatus | undefined;
    instanceStatus?: InstanceStatus | undefined;
    includeInstances: boolean;
  }): Promise<{ services: ServiceRecord[]; total: number }> {
    const filters: string[] = [];
    const values: unknown[] = [];

    if (params.search) {
      values.push(`%${params.search}%`);
      filters.push(`(s.name ILIKE $${values.length} OR s.display_name ILIKE $${values.length})`);
    }
    if (params.healthStatus || params.instanceStatus) {
      const instanceFilters: string[] = ['i.service_name = s.name'];
      if (params.healthStatus) {
        values.push(params.healthStatus);
        instanceFilters.push(`i.health_status = $${values.length}`);
      }
      if (params.instanceStatus) {
        values.push(params.instanceStatus);
        instanceFilters.push(`i.status = $${values.length}`);
      }
      filters.push(`EXISTS (SELECT 1 FROM service_instances i WHERE ${instanceFilters.join(' AND ')})`);
    }

    const whereClause = filters.length > 0 ? `WHERE ${filters.join(' AND ')}` : '';
    const countResult = await this.db.one<{ total: string }>(`SELECT count(*)::text AS total FROM services s ${whereClause}`, values);
    const total = Number(countResult?.total ?? 0);

    values.push(params.limit, params.offset);
    const rows = await this.db.many<ServiceRow>(
      `SELECT s.*,
              (SELECT count(*) FROM service_instances i WHERE i.service_name = s.name AND i.status = 'ACTIVE')::text AS instance_count,
              (SELECT count(*) FROM service_instances i
                 WHERE i.service_name = s.name AND i.status = 'ACTIVE'
                   AND i.health_status IN ('HEALTHY','DEGRADED') AND i.expires_at > now())::text AS healthy_count
       FROM services s
       ${whereClause}
       ORDER BY s.name
       LIMIT $${values.length - 1} OFFSET $${values.length}`,
      values,
    );

    const services: ServiceRecord[] = [];
    for (const row of rows) {
      let instances: ServiceInstanceRecord[] | undefined;
      if (params.includeInstances) {
        const instanceRows = await this.db.many<InstanceRow>(
          `SELECT ${INSTANCE_COLUMNS} FROM service_instances WHERE service_name = $1 ORDER BY registered_at`,
          [row.name],
        );
        instances = instanceRows.map(toInstance);
      }
      services.push(toService(row, instances));
    }

    return { services, total };
  }

  public async getService(name: string, includeInstances = true): Promise<ServiceRecord | null> {
    const row = await this.db.one<ServiceRow>(
      `SELECT s.*,
              (SELECT count(*) FROM service_instances i WHERE i.service_name = s.name AND i.status = 'ACTIVE')::text AS instance_count,
              (SELECT count(*) FROM service_instances i
                 WHERE i.service_name = s.name AND i.status = 'ACTIVE'
                   AND i.health_status IN ('HEALTHY','DEGRADED') AND i.expires_at > now())::text AS healthy_count
       FROM services s WHERE s.name = $1`,
      [name],
    );
    if (!row) return null;
    if (!includeInstances) return toService(row);
    const instanceRows = await this.db.many<InstanceRow>(
      `SELECT ${INSTANCE_COLUMNS} FROM service_instances WHERE service_name = $1 ORDER BY registered_at`,
      [name],
    );
    return toService(row, instanceRows.map(toInstance));
  }

  public async deleteInstance(serviceName: string, instanceKey: string): Promise<boolean> {
    return this.db.withTransaction(async (client) => {
      const result = await client.query<{ id: string }>(
        `UPDATE service_instances
           SET status = 'DEREGISTERED', deregistered_at = now(), updated_at = now()
         WHERE service_name = $1 AND (instance_id = $2 OR id::text = $2) AND status <> 'DEREGISTERED'
         RETURNING id`,
        [serviceName, instanceKey],
      );
      const row = result.rows[0];
      if (!row) return false;
      await client.query(
        'INSERT INTO registry_events (event_type, service_name, instance_id, payload) VALUES ($1, $2, $3, $4::jsonb)',
        ['INSTANCE_DEREGISTERED', serviceName, row.id, '{}'],
      );
      const remaining = await client.query<{ count: string }>(
        "SELECT count(*)::text AS count FROM service_instances WHERE service_name = $1 AND status = 'ACTIVE'",
        [serviceName],
      );
      if (Number(remaining.rows[0]?.count ?? 0) === 0) {
        await client.query('DELETE FROM services WHERE name = $1', [serviceName]);
      }
      return true;
    });
  }

  /** Instances eligible for discovery: ACTIVE, unexpired, HEALTHY or DEGRADED. */
  public async discover(serviceName: string, params: { version?: string | undefined; protocol?: string | undefined; limit: number }): Promise<ServiceInstanceRecord[] | null> {
    const exists = await this.db.one<{ name: string }>('SELECT name FROM services WHERE name = $1', [serviceName]);
    if (!exists) return null;

    const values: unknown[] = [serviceName];
    let filter = "service_name = $1 AND status = 'ACTIVE' AND expires_at > now() AND health_status IN ('HEALTHY','DEGRADED')";
    if (params.version) {
      values.push(params.version);
      filter += ` AND version = $${values.length}`;
    }
    if (params.protocol) {
      values.push(params.protocol);
      filter += ` AND protocol = $${values.length}`;
    }
    values.push(params.limit);

    const rows = await this.db.many<InstanceRow>(
      `SELECT ${INSTANCE_COLUMNS} FROM service_instances
       WHERE ${filter}
       ORDER BY weight DESC, registered_at ASC
       LIMIT $${values.length}`,
      values,
    );
    return rows.map(toInstance);
  }

  /** Loads every ACTIVE+unexpired instance regardless of health (probe targets). */
  public async probeTargets(): Promise<ServiceInstanceRecord[]> {
    const rows = await this.db.many<InstanceRow>(
      `SELECT ${INSTANCE_COLUMNS} FROM service_instances
       WHERE status = 'ACTIVE' AND expires_at > now()
       ORDER BY service_name, instance_id`,
    );
    return rows.map(toInstance);
  }

  /** Persists the outcome of one health probe. */
  public async recordHealthCheck(input: {
    instanceId: string;
    serviceName: string;
    status: HealthStatus;
    latencyMs: number | null;
    httpStatus: number | null;
    error: string | null;
    consecutiveFailures: number;
    consecutiveSuccesses: number;
  }): Promise<void> {
    await this.db.withTransaction(async (client) => {
      await client.query(
        `UPDATE service_instances
           SET health_status = $2,
               health_checked_at = now(),
               last_latency_ms = $3,
               consecutive_failures = $4,
               consecutive_successes = $5,
               updated_at = now()
         WHERE id = $1`,
        [input.instanceId, input.status, input.latencyMs, input.consecutiveFailures, input.consecutiveSuccesses],
      );
      await client.query(
        `INSERT INTO service_health_checks
           (instance_id, service_name, status, latency_ms, http_status, error, consecutive_failures)
         VALUES ($1, $2, $3, $4, $5, $6, $7)`,
        [input.instanceId, input.serviceName, input.status, input.latencyMs, input.httpStatus, input.error, input.consecutiveFailures],
      );
    });
  }

  /** Marks instances whose TTL elapsed as EXPIRED. Returns the affected names. */
  public async expireStaleInstances(): Promise<Array<{ serviceName: string; instanceId: string }>> {
    const rows = await this.db.many<{ service_name: string; id: string; instance_id: string }>(
      `UPDATE service_instances
         SET status = 'EXPIRED', health_status = 'UNHEALTHY', updated_at = now()
       WHERE status = 'ACTIVE' AND expires_at <= now()
       RETURNING service_name, id, instance_id`,
    );
    return rows.map((row) => ({ serviceName: row.service_name, instanceId: row.instance_id }));
  }

  public async pruneHealthChecks(olderThanHours = 24): Promise<number> {
    const result = await this.db.query(
      `DELETE FROM service_health_checks WHERE checked_at < now() - make_interval(hours => $1)`,
      [olderThanHours],
    );
    return result.rowCount ?? 0;
  }

  public async healthSummary(): Promise<{ totalServices: number; totalInstances: number; byStatus: Record<string, number> }> {
    const totals = await this.db.one<{ services: string; instances: string }>(
      "SELECT (SELECT count(*) FROM services)::text AS services, (SELECT count(*) FROM service_instances WHERE status = 'ACTIVE')::text AS instances",
    );
    const statusRows = await this.db.many<{ health_status: string; count: string }>(
      "SELECT health_status, count(*)::text AS count FROM service_instances WHERE status = 'ACTIVE' GROUP BY health_status",
    );
    const byStatus: Record<string, number> = {};
    for (const row of statusRows) byStatus[row.health_status] = Number(row.count);
    return {
      totalServices: Number(totals?.services ?? 0),
      totalInstances: Number(totals?.instances ?? 0),
      byStatus,
    };
  }
}
