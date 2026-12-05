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
        //
        // The stored body may be an object (control plane, sent with res.json) or
        // a serialised string (data plane, forwarded from the upstream). Sending a
        // string through res.json would double-encode it, so the replay preserves
        // the original wire format.
        res.setHeader('idempotent-replay', 'true');
        res.status(record.response_status ?? 200);
        const stored = record.response_body;
        if (typeof stored === 'string') {
          if (!res.getHeader('content-type')) res.setHeader('content-type', 'application/json');
          res.send(stored);
        } else {
          res.json(stored);
        }
        return;
      }

      // Capture the response so it can be replayed.
      //
      // Both `res.json` and `res.send` must be intercepted: control-plane
      // endpoints answer with `res.json`, but the *data plane* forwards a proxied
      // response with `res.send(Buffer)`. Patching only `res.json` left every
      // proxied request stuck in IN_PROGRESS, so an identical retry was rejected
      // with 409 instead of replaying the stored response.
      const recordCompletion = (body: unknown): void => {
        if (res.statusCode >= 500) return;
        // A Buffer has already been serialised by the upstream; store it as a
        // string so the replay reproduces the upstream body faithfully.
        const stored =
          Buffer.isBuffer(body)
            ? body.toString('utf8')
            : typeof body === 'string'
              ? body
              : body;
        void deps.repository
          .completeIdempotentRequest({ scope, key: parsed.data, status: res.statusCode, body: stored })
          .catch(() => undefined);
      };

      const originalJson = res.json.bind(res);
      res.json = (body: unknown) => {
        recordCompletion(body);
        return originalJson(body);
      };

      const originalSend = res.send.bind(res);
      res.send = (body?: unknown) => {
        recordCompletion(body);
        return originalSend(body as never);
      };

      next();
    } catch (error) {
      next(error);
    }
  };
}

export { sendSuccess };
