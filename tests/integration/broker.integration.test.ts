/**
 * Broker integration tests: publisher confirms, manual ack, retry accounting and
 * dead-letter routing, driven through the real RabbitMQ connection.
 *
 * These are the paths that cannot be unit tested, because the retry logic lives
 * inside the consume callback and depends on broker-assigned delivery tags.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { Broker, createLogger, createEvent, TOPOLOGY, validateEnvelope } from '@orbit/core';

const AMQP_URL = process.env['RABBITMQ_URL'] ?? 'amqp://orbit:orbit_local_password@localhost:55672/';
const logger = createLogger({ serviceName: 'broker-it', instanceId: randomUUID(), level: 'silent' });

async function available(): Promise<boolean> {
  try {
    const broker = new Broker({ url: AMQP_URL }, undefined);
    await broker.connect();
    await broker.close();
    return true;
  } catch {
    return false;
  }
}

const ready = await available();

async function waitFor(predicate: () => Promise<boolean> | boolean, timeoutMs = 10_000, intervalMs = 100): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return true;
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  return false;
}

describe.skipIf(!ready)('Broker against RabbitMQ', () => {
  let broker: Broker;
  const suffix = randomUUID().slice(0, 8);

  beforeAll(async () => {
    broker = new Broker({ url: AMQP_URL, prefetch: 5, maxRetries: 2 }, logger);
    await broker.connect();
  });

  afterAll(async () => {
    await broker.close();
  });

  it('reports a healthy connection', async () => {
    const health = await broker.healthCheck();
    expect(health.ok).toBe(true);
  });

  it('publishes a versioned event and receives a validated envelope', async () => {
    const queue = `it-envelope-${suffix}`;
    const dlq = `${queue}-dlq`;
    // `publishEvent` derives the routing key from the event type, so the binding
    // must match the real key (`workflow.started.v1`), not a synthetic pattern.
    await broker.assertQueue({
      name: queue,
      exchange: TOPOLOGY.eventsExchange,
      routingKey: 'workflow.started.v1',
      deadLetterExchange: TOPOLOGY.eventsDlx,
      deadLetterQueue: dlq,
      deadLetterRoutingKey: dlq,
    });

    const received: unknown[] = [];
    await broker.consume(queue, async (payload) => {
      received.push(payload);
    });

    const event = createEvent('WorkflowStarted', { executionId: 'e1', workflow: 'w', version: 1, input: {} }, { correlationId: 'corr-it', producer: 'it' });
    await broker.publishEvent(event);

    expect(await waitFor(() => received.length > 0)).toBe(true);
    const validation = validateEnvelope(received[0]);
    expect(validation.ok).toBe(true);
  });

  it('acknowledges only after the handler resolves', async () => {
    const queue = `it-ack-${suffix}`;
    const dlq = `${queue}-dlq`;
    await broker.assertQueue({
      name: queue,
      exchange: TOPOLOGY.eventsExchange,
      routingKey: 'it.ack.*',
      deadLetterExchange: TOPOLOGY.eventsDlx,
      deadLetterQueue: dlq,
      deadLetterRoutingKey: dlq,
    });

    let handled = 0;
    await broker.consume(queue, async () => {
      await new Promise((resolve) => setTimeout(resolve, 150));
      handled += 1;
    });

    await broker.publish({ n: 1 }, { exchange: TOPOLOGY.eventsExchange, routingKey: 'it.ack.one' });

    // Immediately after publish the message is unacked, so depth is 0.
    expect(await broker.queueDepth(queue)).toBe(0);
    expect(await waitFor(() => handled === 1)).toBe(true);
    expect(await waitFor(async () => (await broker.queueDepth(queue)) === 0)).toBe(true);
  });

  it('retries a failing handler and then dead-letters the message', async () => {
    const queue = `it-retry-${suffix}`;
    const dlq = `${queue}-dlq`;
    await broker.assertQueue({
      name: queue,
      exchange: TOPOLOGY.eventsExchange,
      routingKey: 'it.retry.*',
      deadLetterExchange: TOPOLOGY.eventsDlx,
      deadLetterQueue: dlq,
      deadLetterRoutingKey: dlq,
    });

    let attempts = 0;
    await broker.consume(queue, async () => {
      attempts += 1;
      throw new Error('always fails');
    });

    await broker.publish({ poison: true }, { exchange: TOPOLOGY.eventsExchange, routingKey: 'it.retry.poison' });

    expect(await waitFor(() => attempts >= 3, 20_000)).toBe(true);
    expect(await waitFor(async () => (await broker.queueDepth(dlq)) > 0, 20_000)).toBe(true);
  });

  it('recovers processing when a consumer starts late (durable queue)', async () => {
    const queue = `it-late-${suffix}`;
    const dlq = `${queue}-dlq`;
    await broker.assertQueue({
      name: queue,
      exchange: TOPOLOGY.eventsExchange,
      routingKey: 'it.late.*',
      deadLetterExchange: TOPOLOGY.eventsDlx,
      deadLetterQueue: dlq,
      deadLetterRoutingKey: dlq,
    });

    // Publish with no consumer attached.
    await broker.publish({ late: true }, { exchange: TOPOLOGY.eventsExchange, routingKey: 'it.late.one' });
    expect(await waitFor(async () => (await broker.queueDepth(queue)) === 1)).toBe(true);

    const received: unknown[] = [];
    await broker.consume(queue, async (payload) => {
      received.push(payload);
    });
    expect(await waitFor(() => received.length === 1)).toBe(true);
  });

  it('dead-letters an unparseable message without crashing the consumer', async () => {
    const queue = `it-malformed-${suffix}`;
    const dlq = `${queue}-dlq`;
    await broker.assertQueue({
      name: queue,
      exchange: TOPOLOGY.eventsExchange,
      routingKey: 'it.malformed.*',
      deadLetterExchange: TOPOLOGY.eventsDlx,
      deadLetterQueue: dlq,
      deadLetterRoutingKey: dlq,
    });

    let handled = 0;
    await broker.consume(queue, async () => {
      handled += 1;
    });

    // Publish a raw payload that is not JSON.
    const channel = (broker as unknown as { publishChannel: { publish: (...args: unknown[]) => void } }).publishChannel;
    channel.publish(TOPOLOGY.eventsExchange, 'it.malformed.one', Buffer.from('this is not json'), { persistent: true });

    expect(await waitFor(async () => (await broker.queueDepth(dlq)) > 0)).toBe(true);
    expect(handled).toBe(0);
  });
});
