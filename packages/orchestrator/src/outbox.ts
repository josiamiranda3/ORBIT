/**
 * Outbox dispatcher: publishes committed events to RabbitMQ.
 *
 * Guarantee: at-least-once. A row is marked PUBLISHED only after the broker
 * confirmed the publish; a crash between publish and update re-publishes the
 * event, and consumers deduplicate on `eventId`.
 */
import type { Logger } from 'pino';
import type { Broker, Metrics } from '@orbit/core';
import { createEvent, type EventType } from '@orbit/core';
import type { OrchestratorRepository } from './repository.js';

export class OutboxDispatcher {
  private readonly repository: OrchestratorRepository;
  private readonly broker: Broker;
  private readonly metrics: Metrics;
  private readonly logger: Logger;
  private readonly batchSize: number;
  private timer: NodeJS.Timeout | undefined;
  private running = false;

  public constructor(deps: { repository: OrchestratorRepository; broker: Broker; metrics: Metrics; logger: Logger; batchSize?: number }) {
    this.repository = deps.repository;
    this.broker = deps.broker;
    this.metrics = deps.metrics;
    this.logger = deps.logger;
    this.batchSize = deps.batchSize ?? 50;
  }

  public async dispatchOnce(): Promise<{ published: number; failed: number }> {
    const rows = await this.repository.claimOutboxBatch(this.batchSize);
    let published = 0;
    let failed = 0;

    for (const row of rows) {
      const event = {
        eventId: row.event_id,
        eventType: row.event_type as EventType,
        eventVersion: row.event_version,
        occurredAt: new Date().toISOString(),
        correlationId: row.correlation_id,
        causationId: row.causation_id,
        producer: row.producer,
        payload: row.payload,
      };

      try {
        await this.broker.publishEvent(event, row.exchange);
        await this.repository.markOutboxPublished(row.id);
        this.metrics.outboxDispatchedTotal.inc({ producer: row.producer, outcome: 'success' });
        published += 1;
      } catch (error) {
        await this.repository.markOutboxFailed(row.id, error instanceof Error ? error.message : 'publish failed', row.max_attempts);
        this.metrics.outboxDispatchedTotal.inc({ producer: row.producer, outcome: 'failure' });
        this.logger.warn(
          { event: 'outbox.dispatch.failed', event_type: row.event_type, attempts: row.attempts, err: error },
          'outbox publish failed; will retry with backoff',
        );
        failed += 1;
      }
    }

    const pending = await this.repository.outboxPendingCount();
    this.metrics.outboxPending.set({ producer: 'orchestrator' }, pending);
    return { published, failed };
  }

  public start(intervalMs = 1_000): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      if (this.running) return;
      this.running = true;
      void this.dispatchOnce()
        .catch((error: unknown) => {
          this.logger.error({ event: 'outbox.loop.error', err: error }, 'outbox dispatch loop error');
        })
        .finally(() => {
          this.running = false;
        });
    }, intervalMs);
    this.timer.unref();
  }

  public stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
  }
}

export { createEvent };
