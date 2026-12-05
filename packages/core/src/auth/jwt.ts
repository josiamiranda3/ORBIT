/**
 * JWT access and refresh tokens.
 *
 * Access tokens are short-lived (default 15 min) and carry the role plus
 * optional explicit scopes. Refresh tokens are opaque random strings; only their
 * SHA-256 hash is persisted, and rotation is mandatory on use (the gateway
 * implements the rotation + reuse-detection logic against PostgreSQL).
 */
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import jwt from 'jsonwebtoken';
import { z } from 'zod';
import { AuthenticationError } from '../errors.js';
import { isRole, type Role } from './rbac.js';

export interface JwtConfig {
  secret: string;
  issuer: string;
  audience: string;
  accessTtlSeconds: number;
  refreshTtlSeconds: number;
  clockToleranceSeconds?: number;
}

export interface AccessTokenClaims {
  sub: string;
  role: Role;
  typ: 'user' | 'service';
  scopes: string[];
  jti: string;
  iat: number;
  exp: number;
  iss: string;
  aud: string;
  /** Token version; bumping the user's version invalidates every issued token. */
  ver: number;
  clientId?: string;
}

const claimsSchema = z.object({
  sub: z.string().min(1),
  role: z.string(),
  typ: z.enum(['user', 'service']),
  scopes: z.array(z.string()).default([]),
  jti: z.string().min(1),
  iat: z.number(),
  exp: z.number(),
  iss: z.string(),
  aud: z.union([z.string(), z.array(z.string())]),
  ver: z.number().default(0),
  clientId: z.string().optional(),
});

export function issueAccessToken(config: JwtConfig, input: { subject: string; role: Role; type: 'user' | 'service'; scopes?: string[]; tokenVersion?: number; clientId?: string }): { token: string; expiresIn: number; jti: string } {
  const jti = randomUUID();
  const token = jwt.sign(
    {
      role: input.role,
      typ: input.type,
      scopes: input.scopes ?? [],
      jti,
      ver: input.tokenVersion ?? 0,
      ...(input.clientId ? { clientId: input.clientId } : {}),
    },
    config.secret,
    {
      algorithm: 'HS256',
      subject: input.subject,
      issuer: config.issuer,
      audience: config.audience,
      expiresIn: config.accessTtlSeconds,
    },
  );
  return { token, expiresIn: config.accessTtlSeconds, jti };
}

export function verifyAccessToken(config: JwtConfig, token: string): AccessTokenClaims {
  let decoded: unknown;
  try {
    decoded = jwt.verify(token, config.secret, {
      algorithms: ['HS256'],
      issuer: config.issuer,
      audience: config.audience,
      clockTolerance: config.clockToleranceSeconds ?? 5,
      complete: false,
    });
  } catch (error) {
    const name = (error as Error).name;
    if (name === 'TokenExpiredError') throw new AuthenticationError('Access token expired', 'TOKEN_EXPIRED');
    if (name === 'JsonWebTokenError') throw new AuthenticationError('Invalid access token', 'TOKEN_INVALID');
    throw new AuthenticationError('Token verification failed', 'TOKEN_INVALID');
  }

  const parsed = claimsSchema.safeParse(decoded);
  if (!parsed.success) throw new AuthenticationError('Malformed token claims', 'TOKEN_INVALID');
  if (!isRole(parsed.data.role)) throw new AuthenticationError('Unknown role in token', 'TOKEN_INVALID');

  return {
    ...parsed.data,
    role: parsed.data.role,
    aud: typeof parsed.data.aud === 'string' ? parsed.data.aud : parsed.data.aud.join(','),
  };
}

export function hashRefreshToken(token: string): string {
  return createHash('sha256').update(token).digest('hex');
}

export function generateRefreshToken(): { token: string; hash: string } {
  const token = randomBytes(48).toString('base64url');
  return { token, hash: hashRefreshToken(token) };
}
