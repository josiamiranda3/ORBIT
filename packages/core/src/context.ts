import { randomUUID } from 'node:crypto';
import { AsyncLocalStorage } from 'node:async_hooks';

export interface Actor {
  id: string;
  type: 'USER' | 'SERVICE' | 'SYSTEM';
  role: string;
}

export interface RequestContext {
  requestId: string;
  correlationId: string;
  traceId: string | undefined;
  spanId: string | undefined;
  startedAt: number;
  serviceName: string;
  instanceId: string;
  actor: Actor | undefined;
  route: string | undefined;
  targetService: string | undefined;
}

const storage = new AsyncLocalStorage<RequestContext>();

export const REQUEST_ID_HEADER = 'x-request-id';
export const CORRELATION_ID_HEADER = 'x-correlation-id';
export const TRACE_ID_HEADER = 'traceparent';

/** Generates a UUID v4 request identifier when the caller did not supply one. */
export function generateRequestId(): string {
  return randomUUID();
}

/**
 * Extracts the W3C trace id from a `traceparent` header without a full parser
 * dependency. Returns undefined when the header is absent or malformed.
 */
export function parseTraceparent(header: string | undefined): string | undefined {
  if (!header) return undefined;
  const parts = header.trim().split('-');
  if (parts.length < 4) return undefined;
  const traceId = parts[1];
  if (!traceId || !/^[0-9a-f]{32}$/.test(traceId)) return undefined;
  if (traceId === '0'.repeat(32)) return undefined;
  return traceId;
}

export function buildContext(input: {
  requestId: string;
  correlationId: string;
  traceId?: string | undefined;
  spanId?: string | undefined;
  serviceName: string;
  instanceId: string;
}): RequestContext {
  return {
    requestId: input.requestId,
    correlationId: input.correlationId,
    traceId: input.traceId,
    spanId: input.spanId,
    startedAt: Date.now(),
    serviceName: input.serviceName,
    instanceId: input.instanceId,
    actor: undefined,
    route: undefined,
    targetService: undefined,
  };
}

export function runWithContext<T>(context: RequestContext, fn: () => T): T {
  return storage.run(context, fn);
}

export function getContext(): RequestContext | undefined {
  return storage.getStore();
}

/** Returns the current context or throws when called outside a request scope. */
export function requireContext(): RequestContext {
  const context = storage.getStore();
  if (!context) throw new Error('No request context available in the current async scope');
  return context;
}

export function setActor(actor: Actor): void {
  const context = storage.getStore();
  if (context) context.actor = actor;
}

export function setTargetService(target: string): void {
  const context = storage.getStore();
  if (context) context.targetService = target;
}

/** Convenience accessor used across services for logging and audit records. */
export function contextSnapshot(): {
  requestId: string | undefined;
  correlationId: string | undefined;
  traceId: string | undefined;
} {
  const context = storage.getStore();
  return {
    requestId: context?.requestId,
    correlationId: context?.correlationId,
    traceId: context?.traceId,
  };
}
