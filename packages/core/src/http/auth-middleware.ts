/**
 * Shared authentication/authorization middleware for the Node services.
 *
 * Identical semantics to the gateway's authenticator: a verified JWT or a
 * verified internal service HMAC establishes the principal. Nothing else does.
 */
import type { NextFunction, Request, Response } from 'express';
import { AuthenticationError, AuthorizationError } from '../errors.js';
import { SERVICE_AUTH_HEADER, type ServiceAuthenticator } from '../auth/service-auth.js';
import { hasPermission, isRole, type Permission, type Role } from '../auth/rbac.js';
import { verifyAccessToken, type JwtConfig } from '../auth/jwt.js';
import { setActor } from '../context.js';

export interface NodePrincipal {
  id: string;
  type: 'user' | 'service';
  role: Role;
  scopes: string[];
  /** Set when the principal was resolved from an API key. */
  apiKeyId?: string;
  clientId?: string;
  tokenVersion?: number;
}

declare module 'express-serve-static-core' {
  interface Request {
    principal?: NodePrincipal;
    /** Exact bytes received, captured by the JSON body parser for HMAC checks. */
    rawBody?: Buffer;
  }
}

/**
 * Canonical body used for service-auth verification.
 *
 * The signature covers the *bytes on the wire*. Re-serialising `req.body`
 * would change key order and whitespace and break the HMAC, so the raw buffer
 * captured by the body parser is used whenever it is available.
 */
export function canonicalBody(req: Request): string | undefined {
  if (req.rawBody && req.rawBody.length > 0) return req.rawBody.toString('utf8');
  if (req.body === undefined || req.body === null) return undefined;
  if (typeof req.body === 'object' && Object.keys(req.body as Record<string, unknown>).length === 0) return undefined;
  return JSON.stringify(req.body);
}

/** Express body-parser `verify` hook that records the raw body bytes. */
export function captureRawBody(req: Request, _res: unknown, buffer: Buffer): void {
  if (buffer && buffer.length > 0) req.rawBody = Buffer.from(buffer);
}

export interface AuthDeps {
  jwt: JwtConfig;
  serviceAuthenticator: ServiceAuthenticator;
}

function bearer(req: Request): string | undefined {
  const header = req.header('authorization');
  if (!header) return undefined;
  const [scheme, token] = header.split(' ');
  if (!scheme || scheme.toLowerCase() !== 'bearer' || !token) return undefined;
  return token.trim();
}

export function authenticateRequest(deps: AuthDeps) {
  return (req: Request, _res: Response, next: NextFunction): void => {
    try {
      const serviceHeader = req.header(SERVICE_AUTH_HEADER);
      if (serviceHeader) {
        const identity = deps.serviceAuthenticator.verifyRequest(serviceHeader, {
          method: req.method,
          path: req.originalUrl.split('?')[0] ?? req.path,
          body: canonicalBody(req),
        });
        req.principal = { id: identity.serviceId, type: 'service', role: 'SERVICE', scopes: [] };
        setActor({ id: identity.serviceId, type: 'SERVICE', role: 'SERVICE' });
        next();
        return;
      }

      const token = bearer(req);
      if (!token) {
        next();
        return;
      }
      const claims = verifyAccessToken(deps.jwt, token);
      const role: Role = isRole(claims.role) ? claims.role : 'VIEWER';
      req.principal = { id: claims.sub, type: claims.typ, role, scopes: claims.scopes };
      setActor({ id: claims.sub, type: claims.typ === 'service' ? 'SERVICE' : 'USER', role });
      next();
    } catch (error) {
      next(error);
    }
  };
}

export function requireAuthenticated() {
  return (req: Request, _res: Response, next: NextFunction): void => {
    if (!req.principal) {
      next(new AuthenticationError('Authentication is required', 'AUTH_REQUIRED'));
      return;
    }
    next();
  };
}

export function requirePermission(permission: Permission) {
  return (req: Request, _res: Response, next: NextFunction): void => {
    const principal = req.principal;
    if (!principal) {
      next(new AuthenticationError('Authentication is required', 'AUTH_REQUIRED'));
      return;
    }
    if (!hasPermission(principal.role, permission, principal.scopes)) {
      next(new AuthorizationError(`Missing permission: ${permission}`, { requiredPermission: permission, role: principal.role }));
      return;
    }
    next();
  };
}
