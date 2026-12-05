/**
 * Service-to-service authentication.
 *
 * External headers are never trusted to identify a caller. A service proves its
 * identity by signing a canonical request string with a shared secret:
 *
 *   canonical = `${method}\n${path}\n${timestamp}\n${nonce}\n${sha256(body)}`
 *   signature = base64url(HMAC-SHA256(secret, canonical))
 *   header    = `X-Service-Auth: ${serviceId}:${timestamp}:${nonce}:${signature}`
 *
 * Replay protection: timestamp must be within `maxSkewSeconds` and the nonce is
 * remembered for the skew window. Nonces are per-process; that is sufficient
 * for a single-instance service and documented as a limitation for horizontal
 * scale-out (Redis-backed nonce store would be required).
 */
import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { AuthenticationError } from '../errors.js';

export const SERVICE_AUTH_HEADER = 'x-service-auth';

export interface ServiceAuthConfig {
  secret: string;
  maxSkewSeconds?: number;
  replayCacheSize?: number;
}

export interface SignedRequestInput {
  method: string;
  path: string;
  body?: string | Buffer | undefined;
}

export interface ServiceIdentity {
  serviceId: string;
  issuedAtMs: number;
}

function canonicalString(method: string, path: string, timestamp: string, nonce: string, bodyHash: string): string {
  return `${method.toUpperCase()}\n${path}\n${timestamp}\n${nonce}\n${bodyHash}`;
}

function bodyDigest(body: string | Buffer | undefined): string {
  if (body === undefined || body === null || body.length === 0) return createHash('sha256').update('').digest('hex');
  return createHash('sha256').update(body).digest('hex');
}

function sign(secret: string, canonical: string): string {
  return createHmac('sha256', secret).update(canonical).digest('base64url');
}

export class ServiceAuthenticator {
  private readonly secret: string;
  private readonly maxSkewMs: number;
  private readonly nonces = new Map<string, number>();
  private readonly replayCacheSize: number;

  public constructor(config: ServiceAuthConfig) {
    if (config.secret.length < 16) throw new Error('SERVICE_AUTH_SECRET must be at least 16 characters');
    this.secret = config.secret;
    this.maxSkewMs = (config.maxSkewSeconds ?? 60) * 1000;
    this.replayCacheSize = config.replayCacheSize ?? 10_000;
  }

  /** Produces the header value for an outbound internal request. */
  public signRequest(serviceId: string, input: SignedRequestInput): string {
    const timestamp = String(Date.now());
    const nonce = randomBytes(12).toString('base64url');
    const canonical = canonicalString(input.method, input.path, timestamp, nonce, bodyDigest(input.body));
    const signature = sign(this.secret, canonical);
    return `${serviceId}:${timestamp}:${nonce}:${signature}`;
  }

  /** Verifies an inbound internal request. Throws AuthenticationError on failure. */
  public verifyRequest(headerValue: string | undefined, input: SignedRequestInput, nowMs = Date.now()): ServiceIdentity {
    if (!headerValue) throw new AuthenticationError('Missing service authentication header', 'SERVICE_AUTH_MISSING');
    const parts = headerValue.split(':');
    if (parts.length !== 4) throw new AuthenticationError('Malformed service authentication header', 'SERVICE_AUTH_INVALID');
    const [serviceId, timestamp, nonce, signature] = parts as [string, string, string, string];
    if (!serviceId || !timestamp || !nonce || !signature) {
      throw new AuthenticationError('Malformed service authentication header', 'SERVICE_AUTH_INVALID');
    }

    const issuedAtMs = Number(timestamp);
    if (!Number.isFinite(issuedAtMs)) throw new AuthenticationError('Invalid service auth timestamp', 'SERVICE_AUTH_INVALID');
    if (Math.abs(nowMs - issuedAtMs) > this.maxSkewMs) {
      throw new AuthenticationError('Service authentication timestamp outside allowed skew', 'SERVICE_AUTH_EXPIRED');
    }

    const canonical = canonicalString(input.method, input.path, timestamp, nonce, bodyDigest(input.body));
    const expected = sign(this.secret, canonical);
    if (!constantTimeEquals(expected, signature)) {
      throw new AuthenticationError('Invalid service authentication signature', 'SERVICE_AUTH_INVALID');
    }

    this.rememberNonce(serviceId, nonce, nowMs);
    return { serviceId, issuedAtMs };
  }

  public clearReplayCache(): void {
    this.nonces.clear();
  }

  private rememberNonce(serviceId: string, nonce: string, nowMs: number): void {
    const key = `${serviceId}:${nonce}`;
    if (this.nonces.has(key)) throw new AuthenticationError('Replayed service request detected', 'SERVICE_AUTH_REPLAY');
    this.nonces.set(key, nowMs + this.maxSkewMs);

    if (this.nonces.size > this.replayCacheSize) {
      for (const [candidate, expiresAt] of this.nonces) {
        if (expiresAt <= nowMs) this.nonces.delete(candidate);
      }
      if (this.nonces.size > this.replayCacheSize) {
        const oldest = this.nonces.keys().next();
        if (!oldest.done) this.nonces.delete(oldest.value);
      }
    }
  }
}

function constantTimeEquals(a: string, b: string): boolean {
  const bufferA = Buffer.from(a);
  const bufferB = Buffer.from(b);
  if (bufferA.length !== bufferB.length) return false;
  return timingSafeEqual(bufferA, bufferB);
}
