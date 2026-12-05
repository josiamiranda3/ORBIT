/**
 * RabbitMQ publisher/consumer built on amqplib with:
 * - Publisher confirms (a publish is only acknowledged after the broker
 *   persisted routing metadata).
 * - Durable topic exchange + durable queues + persistent messages.
 * - Dead-letter exchange per consumer queue with a bounded retry counter
 *   carried in the `x-retry-count` header (retry is *not* an infinite loop).
 * - Manual consumer acknowledgement, prefetch and idempotent handler contract.
 * - Trace context propagation through message headers (W3C traceparent).
 *
 * Limitation documented in docs/MESSAGE_BROKER.md: AMQP does not carry W3C
 * context natively, so the header is copied manually and the span is created
 * manually on the consumer side; automatic instrumentation only covers HTTP.
 */
import amqp from 'amqplib';
import type { ChannelModel, ConfirmChannel, ConsumeMessage } from 'amqplib';
import type { Logger } from 'pino';
import { trace, context as otelContext, propagation, SpanKind, SpanStatusCode } from '@opentelemetry/api';
import { randomUUID } from 'node:crypto';
import { DependencyUnavailableError } from '../errors.js';
import type { EventEnvelope } from '../events/contracts.js';
import type { Metrics } from '../observability/metrics.js';

export interface BrokerConfig {
  url: string;
  heartbeatSeconds?: number;
  prefetch?: number;
  maxRetries?: number;
}

export interface QueueBinding {
  name: string;
  exchange: string;
  routingKey: string;
  deadLetterExchange: string;
  deadLetterQueue: string;
  deadLetterRoutingKey?: string;
  maxRetries?: number;
  arguments?: Record<string, unknown>;
}

export interface MessageHandlerContext {
  message: ConsumeMessage;
  retryCount: number;
  correlationId: string | undefined;
}

export type MessageHandler = (payload: unknown, context: MessageHandlerContext) => Promise<void>;

export interface PublishOptions {
  exchange: string;
  routingKey: string;
  messageId?: string;
  correlationId?: string;
  causationId?: string;
  contentType?: string;
  headers?: Record<string, unknown>;
  persistent?: boolean;
}

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

export class Broker {
  /** Optional metrics sink; wired by the process that owns the broker. */
  private metrics: Metrics | undefined;
  private model: ChannelModel | undefined;
  private publishChannel: ConfirmChannel | undefined;
  private readonly consumers: Array<{ tag: string; channel: ConfirmChannel; queue: string }> = [];
  private readonly config: BrokerConfig;
  private readonly logger: Logger | undefined;
  private closing = false;
  /**
   * A ConfirmChannel can close independently of its connection (a channel-level
   * error does not necessarily tear down the socket). Publishing on a closed
   * channel throws 'Channel closed', so its liveness is tracked explicitly and
   * a dead channel forces a full reconnect.
   */
  private channelAlive = false;
  /** Serialises reconnection so concurrent publishes share one attempt. */
  private connecting: Promise<void> | undefined;
  private publishSeq = 0;

  public constructor(config: BrokerConfig, logger?: Logger, metrics?: Metrics) {
    this.config = config;
    this.logger = logger;
    this.metrics = metrics;
  }

  public get connected(): boolean {
    return this.model !== undefined && this.publishChannel !== undefined && this.channelAlive;
 }

  public async connect(): Promise<void> {
    if (this.connected) return;
    try {
      // `heartbeat` lives in the connect options object in amqplib 2.x; passing
      // it as a socket option is a type error and, at runtime, a silent no-op.
      const connectOptions: amqp.Options.Connect = {
        heartbeat: this.config.heartbeatSeconds ?? 30,
      };
      const model = await amqp.connect(this.config.url, connectOptions);
      this.model = model;
      model.on('error', (error) => {
        this.logger?.error({ event: 'broker.connection.error', err: error }, 'RabbitMQ connection error');
      });
      model.on('close', () => {
        this.model = undefined;
        this.publishChannel = undefined;
        if (!this.closing) {
          this.logger?.warn({ event: 'broker.connection.closed' }, 'RabbitMQ connection closed; reconnect on next use');
        }
      });
      this.publishChannel = await model.createConfirmChannel();
      this.channelAlive = true;
      this.publishChannel.on('error', (error) => {
        this.logger?.error({ event: 'broker.channel.error', err: error }, 'RabbitMQ publish channel error');
      });
      this.publishChannel.on('close', () => {
        this.channelAlive = false;
        this.publishChannel = undefined;
        if (!this.closing) {
          this.logger?.warn({ event: 'broker.channel.closed' }, 'RabbitMQ publish channel closed; will reconnect on next publish');
        }
      });
      await this.declareTopology();
      this.logger?.info({ event: 'broker.connected' }, 'connected to RabbitMQ');
    } catch (error) {
      this.channelAlive = false;
      this.publishChannel = undefined;
      this.model = undefined;
      throw new DependencyUnavailableError('rabbitmq', error);
    }
  }

  /**
   * Declares the shared exchanges and the dead-letter queues.
   *
   * Work queues are deliberately NOT declared here: each queue is owned by the
   * consumer that reads it (Python services declare theirs with
   * `x-dead-letter-exchange`). Declaring a queue with different arguments than
   * its owner raises PRECONDITION_FAILED, so ownership must stay single.
   */
  public async declareTopology(): Promise<void> {
    const channel = await this.requireChannel();
    const { TOPOLOGY } = await import('../events/contracts.js');

    await channel.assertExchange(TOPOLOGY.eventsExchange, 'topic', { durable: true });
    await channel.assertExchange(TOPOLOGY.eventsDlx, 'topic', { durable: true });
    await channel.assertExchange(TOPOLOGY.commandsExchange, 'topic', { durable: true });
    await channel.assertExchange(TOPOLOGY.commandsDlx, 'topic', { durable: true });
    await channel.assertExchange(TOPOLOGY.auditExchange, 'topic', { durable: true });

    for (const queue of Object.values(TOPOLOGY.queues)) {
      if (!queue.includes('.dlq')) continue;
      await channel.assertQueue(queue, { durable: true });
    }
  }

  /**
   * Declares a work queue bound to its exchange, with dead-lettering to a
   * dedicated DLX so a poison message never blocks the main queue.
   */
  public async assertQueue(binding: QueueBinding): Promise<void> {
    const channel = await this.requireChannel();
    await channel.assertExchange(binding.exchange, 'topic', { durable: true });
    await channel.assertExchange(binding.deadLetterExchange, 'topic', { durable: true });
    await channel.assertQueue(binding.deadLetterQueue, { durable: true });
    await channel.bindQueue(binding.deadLetterQueue, binding.deadLetterExchange, binding.deadLetterRoutingKey ?? '#');
    await channel.assertQueue(binding.name, {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': binding.deadLetterExchange,
        'x-dead-letter-routing-key': binding.deadLetterRoutingKey ?? binding.name,
        ...(binding.arguments ?? {}),
      },
    });
    await channel.bindQueue(binding.name, binding.exchange, binding.routingKey);
  }

  public async publish(body: unknown, options: PublishOptions): Promise<void> {
    const channel = await this.requireChannel();
    const payload = Buffer.from(JSON.stringify(body));

    const headers: Record<string, unknown> = {
      ...(options.headers ?? {}),
      'x-published-at': new Date().toISOString(),
      'x-message-seq': ++this.publishSeq,
    };

    const carrier: Record<string, string> = {};
    propagation.inject(otelContext.active(), carrier);
    if (carrier['traceparent']) headers['traceparent'] = carrier['traceparent'];

    if (options.correlationId) headers['x-correlation-id'] = options.correlationId;
    if (options.causationId) headers['x-causation-id'] = options.causationId;

    const span = trace.getTracer('orbit.messaging').startSpan(`publish ${options.routingKey}`, {
      kind: SpanKind.PRODUCER,
      attributes: {
        'messaging.system': 'rabbitmq',
        'messaging.destination.name': options.exchange,
        'messaging.rabbitmq.routing_key': options.routingKey,
        'messaging.message.id': options.messageId ?? 'unknown',
      },
    });

    try {
      await new Promise<void>((resolve, reject) => {
        channel.publish(
          options.exchange,
          options.routingKey,
          payload,
          {
            persistent: options.persistent ?? true,
            contentType: options.contentType ?? 'application/json',
            messageId: options.messageId ?? randomUUID(),
            correlationId: options.correlationId,
            timestamp: Math.floor(Date.now() / 1000),
            headers,
          },
          (error) => {
            if (error) reject(error instanceof Error ? error : new Error(String(error)));
            else resolve();
          },
        );
      });
      span.setStatus({ code: SpanStatusCode.OK });
      this.metrics?.rabbitmqMessagesPublished.inc({ exchange: options.exchange, routing_key: options.routingKey, outcome: 'success' });
    } catch (error) {
      span.setStatus({ code: SpanStatusCode.ERROR, message: error instanceof Error ? error.message : 'publish failed' });
      this.metrics?.rabbitmqMessagesPublished.inc({ exchange: options.exchange, routing_key: options.routingKey, outcome: 'failure' });
      throw new DependencyUnavailableError('rabbitmq-publish', error);
    } finally {
      span.end();
    }
  }

  /** Publishes a versioned event envelope. */
  public async publishEvent(event: EventEnvelope, exchange?: string): Promise<void> {
    const { TOPOLOGY } = await import('../events/contracts.js');
    await this.publish(event, {
      exchange: exchange ?? TOPOLOGY.eventsExchange,
      routingKey: routingKeyForEvent(event.eventType, event.eventVersion),
      messageId: event.eventId,
      correlationId: event.correlationId,
      causationId: event.causationId ?? undefined,
      headers: { 'event-type': event.eventType, 'event-version': event.eventVersion, producer: event.producer },
    });
  }

  /**
   * Starts a consumer. The handler receives the decoded JSON payload; it must
   * throw to trigger the retry/DLQ path and return normally to acknowledge.
   */
  public async consume(queue: string, handler: MessageHandler, options: { prefetch?: number; deadLetter?: { exchange: string; routingKey: string } } = {}): Promise<void> {
    const channel = await this.requireChannel();
    const prefetch = options.prefetch ?? this.config.prefetch ?? 10;
    await channel.prefetch(prefetch);

    const { consumerTag } = await channel.consume(queue, (message) => {
      if (!message) return;
      void this.deliver(message, handler, channel, queue, options);
    });

    this.consumers.push({ tag: consumerTag, channel, queue });
    this.logger?.info({ event: 'broker.consumer.started', queue, prefetch }, 'consumer started');
  }

  private async deliver(message: ConsumeMessage, handler: MessageHandler, channel: ConfirmChannel, queue: string, options: { deadLetter?: { exchange: string; routingKey: string } }): Promise<void> {
    const rawHeaders: unknown = message.properties.headers;
    const headers: Record<string, unknown> = rawHeaders && typeof rawHeaders === 'object' ? { ...(rawHeaders as Record<string, unknown>) } : {};
    const retryCount = Number(headers['x-retry-count'] ?? 0);
    const rawCorrelation: unknown = message.properties.correlationId;
    const correlationId: string | undefined = (typeof rawCorrelation === 'string' ? rawCorrelation : undefined) ?? asString(headers['x-correlation-id']);
    const rawMessageId: unknown = message.properties.messageId;
    const messageId: string = typeof rawMessageId === 'string' && rawMessageId.length > 0 ? rawMessageId : randomUUID();

    let payload: unknown;
    try {
      payload = JSON.parse(message.content.toString('utf8')) as unknown;
    } catch {
      this.logger?.error({ event: 'broker.message.malformed', queue, delivery_tag: message.fields.deliveryTag }, 'unparseable message sent to DLQ');
      this.metrics?.rabbitmqMessagesConsumed.inc({ queue, outcome: 'malformed' });
      this.metrics?.deadLetterTotal.inc({ queue });
      channel.nack(message, false, false);
      return;
    }

    const parentContext = propagation.extract(otelContext.active(), {
      traceparent: asString(headers['traceparent']),
    });

    const span = trace.getTracer('orbit.messaging').startSpan(`consume ${queue}`, {
      kind: SpanKind.CONSUMER,
      attributes: {
        'messaging.system': 'rabbitmq',
        'messaging.destination.name': queue,
        'messaging.operation': 'process',
        'messaging.message.id': messageId,
        'messaging.message.retry_count': retryCount,
      },
    }, parentContext);

    try {
      await otelContext.with(trace.setSpan(otelContext.active(), span), () => handler(payload, { message, retryCount, correlationId }));
      channel.ack(message);
      span.setStatus({ code: SpanStatusCode.OK });
      this.metrics?.rabbitmqMessagesConsumed.inc({ queue, outcome: 'success' });
    } catch (error) {
      const maxRetries = this.config.maxRetries ?? 3;
      span.setStatus({ code: SpanStatusCode.ERROR, message: error instanceof Error ? error.message : 'handler failed' });
      span.recordException(error instanceof Error ? error : String(error));

      if (retryCount < maxRetries) {
        // Republish with an incremented retry counter through the dead-letter
        // exchange so the message is not dropped, then ack the original.
        const nextHeaders: Record<string, unknown> = { ...headers, 'x-retry-count': retryCount + 1 };
        try {
          channel.publish(
            options.deadLetter?.exchange ?? '',
            options.deadLetter?.routingKey ?? queue,
            message.content,
            { persistent: true, contentType: 'application/json', messageId, correlationId, headers: nextHeaders },
          );
          channel.ack(message);
          this.metrics?.rabbitmqMessagesConsumed.inc({ queue, outcome: 'retried' });
          this.metrics?.redeliveriesTotal.inc({ queue });
          this.logger?.warn({ event: 'broker.message.retried', queue, retry_count: retryCount + 1 }, 'handler failed; message requeued via DLX');
        } catch (publishError) {
          this.logger?.error({ event: 'broker.message.retry_failed', queue, err: publishError }, 'could not requeue; nacking to DLQ');
          channel.nack(message, false, false);
        }
      } else {
        this.logger?.error({ event: 'broker.message.dead_lettered', queue, retry_count: retryCount }, 'handler failed after max retries; dead-lettered');
        this.metrics?.rabbitmqMessagesConsumed.inc({ queue, outcome: 'dead_lettered' });
        this.metrics?.deadLetterTotal.inc({ queue });
        channel.nack(message, false, false);
      }
    } finally {
      span.end();
    }
  }

  /**
   * Deletes a queue and its contents. Used by tests and by operator tooling to
   * remove a queue that was declared for a one-off purpose; production queues
   * are never deleted by the application.
   */
  public async deleteQueue(queue: string): Promise<boolean> {
    if (!this.publishChannel) return false;
    try {
      await this.publishChannel.deleteQueue(queue, { ifUnused: false, ifEmpty: false });
      return true;
    } catch {
      return false;
    }
  }

  /**
   * Fetches pending message counts, used for the DLQ depth metric.
   * Returns 0 rather than connecting: metrics must never create a connection
   * side effect, and an unavailable channel means "no depth reading".
   */
  public async queueDepth(queue: string): Promise<number> {
    if (!this.publishChannel) return 0;
    try {
      const result = await this.publishChannel.checkQueue(queue);
      return result.messageCount;
    } catch {
      return 0;
    }
  }

  public async healthCheck(): Promise<{ ok: boolean; latencyMs: number }> {
    const startedAt = Date.now();
    if (!this.model) return { ok: false, latencyMs: 0 };
    try {
      // A passive check is cheap and does not mutate topology.
      const channel = await this.model.createChannel();
      await channel.close();
      return { ok: true, latencyMs: Date.now() - startedAt };
    } catch {
      return { ok: false, latencyMs: Date.now() - startedAt };
    }
  }

  public async close(): Promise<void> {
    this.closing = true;
    this.channelAlive = false;
    for (const consumer of this.consumers) {
      try {
        await consumer.channel.cancel(consumer.tag);
      } catch {
        /* channel may already be closed */
      }
    }
    this.consumers.length = 0;
    try {
      await this.publishChannel?.close();
    } catch {
      /* ignore */
    }
    try {
      await this.model?.close();
    } catch {
      /* ignore */
    }
    this.publishChannel = undefined;
    this.model = undefined;
  }

  private async requireChannel(): Promise<ConfirmChannel> {
    if (!this.channelAlive || this.publishChannel === undefined) {
      await this.reconnect();
    }
    if (!this.publishChannel || !this.channelAlive) {
      throw new DependencyUnavailableError('rabbitmq', new Error('channel unavailable'));
    }
    return this.publishChannel;
  }

  /**
   * Reconnects once, even under concurrent publishers. Without the shared
   * promise, a burst of failed publishes would each open a connection.
   */
  private async reconnect(): Promise<void> {
    if (this.connecting) {
      await this.connecting;
      return;
    }
    this.connecting = (async () => {
      // Drop any half-dead state before reconnecting.
      this.channelAlive = false;
      this.publishChannel = undefined;
      this.model = undefined;
      await this.connectWithRetry();
    })().finally(() => {
      this.connecting = undefined;
    });
    await this.connecting;
  }

  private async connectWithRetry(): Promise<void> {
    const attempts = 5;
    let lastError: unknown;
    for (let attempt = 1; attempt <= attempts; attempt += 1) {
      try {
        await this.connect();
        return;
      } catch (error) {
        lastError = error;
        if (attempt < attempts) await sleep(Math.min(250 * 2 ** attempt, 4_000));
      }
    }
    throw new DependencyUnavailableError('rabbitmq', lastError);
  }
}

function asString(value: unknown): string | undefined {
  return typeof value === 'string' ? value : undefined;
}

/** Deterministic routing key for an event type, derived from a static map. */
export function routingKeyForEvent(eventType: string, version = 1): string {
  const map: Record<string, string> = {
    ServiceRegistered: 'service.registered',
    ServiceUnavailable: 'service.unavailable',
    ServiceRecovered: 'service.recovered',
    WorkflowStarted: 'workflow.started',
    WorkflowCompleted: 'workflow.completed',
    WorkflowFailed: 'workflow.failed',
    WorkflowCancelled: 'workflow.cancelled',
    SagaStarted: 'saga.started',
    SagaCompleted: 'saga.completed',
    SagaCompensated: 'saga.compensated',
    SagaCompensationFailed: 'saga.compensation.failed',
    PaymentProcessed: 'payment.processed',
    PaymentFailed: 'payment.failed',
    InventoryReserved: 'inventory.reserved',
    InventoryConfirmed: 'inventory.confirmed',
    InventoryReleased: 'inventory.released',
    NotificationCreated: 'notification.created',
  };
  const base = map[eventType] ?? eventType.toLowerCase();
  return `${base}.v${version}`;
}
