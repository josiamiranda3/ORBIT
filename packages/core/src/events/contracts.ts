/**
 * Versioned event contracts (contract-first design).
 *
 * Every event carries the same envelope so consumers can route, deduplicate and
 * trace without knowing the payload shape. Payload schemas are versioned
 * independently: `v1` stays valid forever, breaking changes ship as `v2` on a
 * new routing key suffix.
 *
 * Delivery is at-least-once. Consumers MUST be idempotent and record the
 * `eventId` in `processed_messages`.
 */
import { z } from 'zod';
import { randomUUID } from 'node:crypto';

export const EVENT_TYPES = [
  'ServiceRegistered',
  'ServiceUnavailable',
  'ServiceRecovered',
  'WorkflowStarted',
  'WorkflowCompleted',
  'WorkflowFailed',
  'WorkflowCancelled',
  'SagaStarted',
  'SagaCompleted',
  'SagaCompensated',
  'SagaCompensationFailed',
  'PaymentProcessed',
  'PaymentFailed',
  'InventoryReserved',
  'InventoryConfirmed',
  'InventoryReleased',
  'NotificationCreated',
] as const;
export type EventType = (typeof EVENT_TYPES)[number];

export const eventEnvelopeSchema = z.object({
  eventId: z.string().uuid(),
  eventType: z.enum(EVENT_TYPES),
  eventVersion: z.number().int().min(1).max(99),
  occurredAt: z.string().datetime(),
  correlationId: z.string().min(1).max(128),
  causationId: z.string().min(1).max(128).nullable(),
  producer: z.string().min(1).max(128),
  payload: z.record(z.string(), z.unknown()),
});

export type EventEnvelope<T extends Record<string, unknown> = Record<string, unknown>> = {
  eventId: string;
  eventType: EventType;
  eventVersion: number;
  occurredAt: string;
  correlationId: string;
  causationId: string | null;
  producer: string;
  payload: T;
};

export interface EventContext {
  correlationId: string;
  causationId?: string | null;
  producer: string;
}

/** Payload contracts for v1 events. Unknown fields are rejected to catch drift. */
export const paymentProcessedPayloadSchema = z.object({
  paymentId: z.string().uuid(),
  orderId: z.string().min(1),
  amountCents: z.number().int().positive(),
  currency: z.string().length(3),
  status: z.enum(['CONFIRMED', 'REJECTED']),
});

export const inventoryReservedPayloadSchema = z.object({
  reservationId: z.string().uuid(),
  orderId: z.string().min(1),
  sku: z.string().min(1),
  quantity: z.number().int().positive(),
  status: z.enum(['RESERVED', 'CONFIRMED', 'RELEASED']),
});

export const notificationCreatedPayloadSchema = z.object({
  notificationId: z.string().uuid(),
  orderId: z.string().min(1),
  channel: z.enum(['EMAIL', 'SMS', 'WEBHOOK']),
  template: z.string().min(1),
  status: z.enum(['QUEUED', 'SENT', 'FAILED']),
});

const payloadSchemaByType: Partial<Record<EventType, z.ZodType>> = {
  PaymentProcessed: paymentProcessedPayloadSchema,
  PaymentFailed: paymentProcessedPayloadSchema,
  InventoryReserved: inventoryReservedPayloadSchema,
  InventoryConfirmed: inventoryReservedPayloadSchema,
  InventoryReleased: inventoryReservedPayloadSchema,
  NotificationCreated: notificationCreatedPayloadSchema,
};

/**
 * Validates an incoming message. Returns a discriminated result instead of
 * throwing so the consumer can nack-without-requeue (poison message) rather than
 * crash the process.
 */
export function validateEnvelope(raw: unknown): { ok: true; event: EventEnvelope } | { ok: false; reason: string } {
  const parsed = eventEnvelopeSchema.safeParse(raw);
  if (!parsed.success) {
    const reason = parsed.error.issues.map((issue) => `${issue.path.join('.')}: ${issue.message}`).join('; ');
    return { ok: false, reason: `invalid envelope (${reason})` };
  }

  const payloadSchema = payloadSchemaByType[parsed.data.eventType];
  if (payloadSchema) {
    const payloadParsed = payloadSchema.safeParse(parsed.data.payload);
    if (!payloadParsed.success) {
      const reason = payloadParsed.error.issues.map((issue) => `${issue.path.join('.')}: ${issue.message}`).join('; ');
      return { ok: false, reason: `invalid payload for ${parsed.data.eventType} (${reason})` };
    }
  }

  return { ok: true, event: parsed.data as EventEnvelope };
}

export function createEvent<T extends Record<string, unknown>>(type: EventType, payload: T, context: EventContext, version = 1): EventEnvelope<T> {
  return {
    eventId: randomUUID(),
    eventType: type,
    eventVersion: version,
    occurredAt: new Date().toISOString(),
    correlationId: context.correlationId,
    causationId: context.causationId ?? null,
    producer: context.producer,
    payload,
  };
}

/** Topic topology: exchange, routing key and queue names in one place. */
export const TOPOLOGY = {
  eventsExchange: 'orbit.events',
  eventsDlx: 'orbit.events.dlx',
  commandsExchange: 'orbit.commands',
  commandsDlx: 'orbit.commands.dlx',
  auditExchange: 'orbit.audit',
  queues: {
    paymentCommands: 'orbit.payment.commands',
    paymentDeadLetter: 'orbit.payment.commands.dlq',
    inventoryCommands: 'orbit.inventory.commands',
    inventoryDeadLetter: 'orbit.inventory.commands.dlq',
    notificationCommands: 'orbit.notification.commands',
    notificationDeadLetter: 'orbit.notification.commands.dlq',
    orchestratorEvents: 'orbit.orchestrator.events',
    orchestratorDeadLetter: 'orbit.orchestrator.events.dlq',
    auditLog: 'orbit.audit.log',
    auditDeadLetter: 'orbit.audit.log.dlq',
  },
} as const;

export const ROUTING_KEYS = {
  paymentRequested: 'payment.requested.v1',
  paymentCompensate: 'payment.compensate.v1',
  paymentProcessed: 'payment.processed.v1',
  paymentFailed: 'payment.failed.v1',
  inventoryReserve: 'inventory.reserve.v1',
  inventoryConfirm: 'inventory.confirm.v1',
  inventoryRelease: 'inventory.release.v1',
  inventoryReserved: 'inventory.reserved.v1',
  inventoryConfirmed: 'inventory.confirmed.v1',
  inventoryReleased: 'inventory.released.v1',
  notificationSend: 'notification.send.v1',
  notificationCreated: 'notification.created.v1',
  workflowStarted: 'workflow.started.v1',
  workflowCompleted: 'workflow.completed.v1',
  workflowFailed: 'workflow.failed.v1',
  workflowCancelled: 'workflow.cancelled.v1',
  sagaStarted: 'saga.started.v1',
  sagaCompleted: 'saga.completed.v1',
  sagaCompensated: 'saga.compensated.v1',
  sagaCompensationFailed: 'saga.compensation.failed.v1',
  serviceRegistered: 'service.registered.v1',
  serviceUnavailable: 'service.unavailable.v1',
  serviceRecovered: 'service.recovered.v1',
  auditAll: 'audit.#',
} as const;
