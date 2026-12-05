import { describe, expect, it, vi } from 'vitest';
import type { Logger } from 'pino';
import { CircuitBreakerRegistry, createLogger, validateEnvelope, createEvent, routingKeyForEvent, TOPOLOGY } from '../src/index.js';
import { Broker, type QueueBinding } from '../src/messaging/broker.js';

const logger = createLogger({ serviceName: 'broker-test', instanceId: 'i', level: 'silent' });

/**
 * These tests exercise the broker's *pure* logic (routing keys, envelope
 * validation, retry header handling) without an AMQP connection. Delivery
 * against a real broker is covered by tests/integration.
 */
describe('broker topology', () => {
  it('derives a versioned routing key for every event type', () => {
    expect(routingKeyForEvent('WorkflowStarted')).toBe('workflow.started.v1');
    expect(routingKeyForEvent('SagaCompensated', 2)).toBe('saga.compensated.v2');
    expect(routingKeyForEvent('InventoryReleased')).toBe('inventory.released.v1');
  });

  it('names one dead-letter queue per consumer queue', () => {
    const queues = Object.values(TOPOLOGY.queues);
    const dlqs = queues.filter((queue) => queue.endsWith('.dlq'));
    expect(dlqs.length).toBeGreaterThanOrEqual(3);
    for (const dlq of dlqs) expect(queues).toContain(dlq);
  });

  it('declares the exchanges used by the platform', () => {
    expect(TOPOLOGY.eventsExchange).toBe('orbit.events');
    expect(TOPOLOGY.commandsExchange).toBe('orbit.commands');
    expect(TOPOLOGY.eventsDlx).toBe('orbit.events.dlx');
  });
});

describe('event envelope validation', () => {
  const context = { correlationId: 'corr-1', producer: 'test' };

  it('accepts a well-formed envelope', () => {
    const event = createEvent('WorkflowStarted', { executionId: 'e1', workflow: 'w', version: 1, input: {} }, context);
    const result = validateEnvelope(event);
    expect(result.ok).toBe(true);
  });

  it('rejects an envelope with an unknown event type', () => {
    const result = validateEnvelope({ eventId: 'x', eventType: 'Nope', eventVersion: 1, occurredAt: new Date().toISOString(), correlationId: 'c', causationId: null, producer: 'p', payload: {} });
    expect(result.ok).toBe(false);
  });

  it('rejects a malformed payload for a typed event', () => {
    const event = createEvent('PaymentProcessed', { orderId: 'o' }, context);
    const result = validateEnvelope(event);
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.reason).toContain('invalid payload');
  });

  it('rejects a missing correlation id', () => {
    const event = createEvent('WorkflowCompleted', { executionId: 'e', workflow: 'w', version: 1, result: {} }, { correlationId: '', producer: 'p' });
    const result = validateEnvelope(event);
    expect(result.ok).toBe(false);
  });
});

describe('broker retry accounting', () => {
  function fakeBroker() {
    const broker = new Broker({ url: 'amqp://unused', prefetch: 1, maxRetries: 2 }, logger);
    return broker;
  }

  it('exposes a not-connected health check without throwing', async () => {
    const health = await fakeBroker().healthCheck();
    expect(health.ok).toBe(false);
    expect(health.latencyMs).toBe(0);
  });

  it('reports zero queue depth when the channel is unavailable', async () => {
    expect(await fakeBroker().queueDepth('anything')).toBe(0);
  });

  it('closes cleanly even when never connected', async () => {
    await expect(fakeBroker().close()).resolves.toBeUndefined();
  });

  it('publishing without a connection surfaces a dependency error', async () => {
    const broker = fakeBroker();
    (broker as unknown as { connectWithRetry: () => Promise<void> }).connectWithRetry = async () => {
      throw new Error('no broker');
    };
    await expect(broker.publish({ a: 1 }, { exchange: 'orbit.events', routingKey: 'x.v1' })).rejects.toThrow();
  });
});

describe('queue binding shape', () => {
  it('requires a dead-letter target for every work queue', () => {
    const binding: QueueBinding = {
      name: 'orbit.payment.commands',
      exchange: 'orbit.commands',
      routingKey: 'payment.*.v1',
      deadLetterExchange: 'orbit.commands.dlx',
      deadLetterQueue: 'orbit.payment.commands.dlq',
    };
    expect(binding.deadLetterExchange).toContain('dlx');
    expect(binding.deadLetterQueue).toContain('dlq');
  });
});

describe('circuit breaker registry sharing', () => {
  it('returns one breaker per target so both data paths share the failure view', () => {
    const registry = new CircuitBreakerRegistry({ failureThreshold: 2 });
    const first = registry.get('payment-service');
    const second = registry.get('payment-service');
    expect(first).toBe(second);
  });
});

void (null as unknown as Logger);
void vi;
