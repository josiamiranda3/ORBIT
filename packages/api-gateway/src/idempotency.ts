/**
 * Idempotency middleware for mutating gateway requests.
 *
 * A client that sends `Idempotency-Key` gets at-most-once *effects*: the first
 * request claims the key in PostgreSQL, executes, and stores the response; a
 * replay with the same key and same body receives the stored response; a replay
 * with a different body is rejected with 422 (key reuse).
 */
import type { NextFunction, Request, Response } from 'express';
import { createHash } from 'node:crypto';
import { ConflictError, ValidationError, sendSuccess } from '@orbit/core';
import type { GatewayRepository } from './repository.js';
import { idempotencyHeaderSchema } from './domain.js';

const IDEMPOTENCY_HEADER = 'idempotency-key';
const MUTATING = new Set(['POST', 'PUT', 'PATCH', 'DELETE']);

export interface IdempotencyDeps {
  repository: GatewayRepository;
  lockSeconds: number;
}

function requestHash(req: Request): string {
  const body = req.body === undefined ? '' : JSON.stringify(req.body);
  return createHash('sha256').update(`${req.method}\n${req.originalUrl}\n${body}`).digest('hex');
}

export function idempotencyMiddleware(deps: IdempotencyDeps) {
  return async (req: Request, res: Response, next: NextFunction): Promise<void> => {
    const key = req.header(IDEMPOTENCY_HEADER);
    if (!key) {
      next();
      return;
    }
    if (!MUTATING.has(req.method.toUpperCase())) {
      next();
      return;
    }

    const parsed = idempotencyHeaderSchema.safeParse(key);
    if (!parsed.success) {
      next(new ValidationError('Invalid Idempotency-Key header', { pattern: '^[A-Za-z0-9._:-]{8,128}$' }));
      return;
    }

    const principal = req.principal;
    const scope = `${principal?.id ?? req.ip ?? 'anonymous'}:${req.method}:${req.baseUrl}${req.path}`;
    const hash = requestHash(req);

    try {
      const { acquired, record } = await deps.repository.beginIdempotentRequest({
        scope,
        key: parsed.data,
        requestHash: hash,
        lockSeconds: deps.lockSeconds,
      });

      if (!acquired && record) {
        if (record.request_hash !== hash) {
          next(new ConflictError('Idempotency-Key was already used with a different request body', 'IDEMPOTENCY_KEY_REUSED'));
          return;
        }
        if (record.status === 'IN_PROGRESS') {
          res.setHeader('retry-after', '1');
          next(new ConflictError('A request with this Idempotency-Key is still in progress', 'IDEMPOTENCY_IN_PROGRESS'));
          return;
        }
        // Replay the stored response verbatim.
        res.setHeader('idempotent-replay', 'true');
        res.status(record.response_status ?? 200).json(record.response_body);
        return;
      }

      // Capture the response so it can be replayed.
      const originalJson = res.json.bind(res);
      res.json = (body: unknown) => {
        if (res.statusCode < 500) {
          void deps.repository
            .completeIdempotentRequest({ scope, key: parsed.data, status: res.statusCode, body })
            .catch(() => undefined);
        }
        return originalJson(body);
      };

      next();
    } catch (error) {
      next(error);
    }
  };
}

export { sendSuccess };
