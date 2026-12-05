/**
 * Liveness/readiness model.
 *
 * `/health` is a *liveness* probe: it answers 200 as long as the process event
 * loop is responsive. It must never depend on downstream systems, otherwise a
 * transient database outage would restart every pod and amplify the incident.
 *
 * `/ready` is a *readiness* probe: it reports whether the instance can serve
 * traffic, aggregating required dependency checks with individual timeouts.
 */
export type DependencyStatus = 'UP' | 'DOWN' | 'DEGRADED' | 'UNKNOWN';

export interface DependencyCheckResult {
  status: DependencyStatus;
  latencyMs: number;
  detail?: string;
}

export interface DependencyCheck {
  name: string;
  critical: boolean;
  timeoutMs?: number;
  check: () => Promise<DependencyCheckResult>;
}

export interface ReadinessReport {
  ready: boolean;
  status: 'READY' | 'DEGRADED' | 'NOT_READY';
  dependencies: Record<string, DependencyCheckResult & { critical: boolean }>;
  checkedAt: string;
}

export class HealthRegistry {
  private readonly checks: DependencyCheck[] = [];
  private readonly component: string;
  private readonly startedAt = Date.now();

  public constructor(component: string) {
    this.component = component;
  }

  public register(check: DependencyCheck): void {
    this.checks.push(check);
  }

  public liveness(): { status: 'UP'; component: string; uptimeSeconds: number; timestamp: string } {
    return {
      status: 'UP',
      component: this.component,
      uptimeSeconds: Math.floor((Date.now() - this.startedAt) / 1000),
      timestamp: new Date().toISOString(),
    };
  }

  public async readiness(): Promise<ReadinessReport> {
    const entries = await Promise.all(
      this.checks.map(async (check) => {
        const result = await this.runCheck(check);
        return [check.name, { ...result, critical: check.critical }] as const;
      }),
    );

    const dependencies: ReadinessReport['dependencies'] = Object.fromEntries(entries);
    const criticalDown = entries.some(([, result]) => result.critical && result.status !== 'UP');
    const anyDegraded = entries.some(([, result]) => result.status === 'DEGRADED' || (!result.critical && result.status === 'DOWN'));

    const status: ReadinessReport['status'] = criticalDown ? 'NOT_READY' : anyDegraded ? 'DEGRADED' : 'READY';

    return {
      ready: !criticalDown,
      status,
      dependencies,
      checkedAt: new Date().toISOString(),
    };
  }

  private async runCheck(check: DependencyCheck): Promise<DependencyCheckResult> {
    const timeoutMs = check.timeoutMs ?? 2_000;
    let timer: NodeJS.Timeout | undefined;
    try {
      const timeout = new Promise<DependencyCheckResult>((resolve) => {
        timer = setTimeout(() => resolve({ status: 'DOWN', latencyMs: timeoutMs, detail: 'health check timed out' }), timeoutMs);
      });
      return await Promise.race([check.check(), timeout]);
    } catch (error) {
      return { status: 'DOWN', latencyMs: 0, detail: error instanceof Error ? error.message : 'unknown error' };
    } finally {
      if (timer) clearTimeout(timer);
    }
  }
}
