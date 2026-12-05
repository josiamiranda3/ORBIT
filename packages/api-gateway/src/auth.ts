/**
 * Authentication middleware for the gateway.
 *
 * Order of credentials (first match wins):
 *   1. `X-Service-Auth` HMAC header — internal service identity.
 *   2. `Authorization: Bearer <jwt>` — user access token.
 *   3. `X-API-Key` — external client API key.
 *
 * The gateway never trusts an identity header; it resolves the principal from a
 * verified credential and stores it on the request. Downstream services receive
 * a short-lived, gateway-signed token (not the caller's raw credentials), so a
 * service can never be induced to accept a caller-supplied identity.
 */
import type { NextFunction, Request, Response } from 'express';

import {
  AuthenticationError,
  AuthorizationError,
  SERVICE_AUTH_HEADER,
  canonicalBody,
  type ServiceAuthenticator,
  type JwtConfig,
  type Permission,
  type Role,
  generateApiKey,
  hashApiKey,
  hasPermission,
  issueAccessToken,
  parseApiKey,
  rolePermissions,
  verifyAccessToken,
  verifyApiKey,
} from '@orbit/core';
import type { GatewayRepository } from './repository.js';
import type { Principal } from './domain.js';

export type { Principal };

export interface AuthConfig {
  jwt: JwtConfig;
  serviceAuthSecret: string;
  allowAnonymousReads: boolean;
}


function bearerToken(req: Request): string | undefined {
  const header = req.header('authorization');
  if (!header) return undefined;
  const [scheme, token] = header.split(' ');
  if (!scheme || scheme.toLowerCase() !== 'bearer' || !token) return undefined;
  return token.trim();
}

/**
 * Optional authentication: resolves the principal when credentials are present
 * and rejects invalid credentials. Routes that require auth call `requireAuth`.
 */
export function authenticate(deps: { repository: GatewayRepository; config: AuthConfig; serviceAuthenticator: ServiceAuthenticator }) {
  return async (req: Request, _res: Response, next: NextFunction): Promise<void> => {
    try {
      const principal = await resolvePrincipal(req, deps.repository, deps.config, deps.serviceAuthenticator);
      if (principal) req.principal = principal;
      next();
    } catch (error) {
      next(error);
    }
  };
}

async function resolvePrincipal(
  req: Request,
  repository: GatewayRepository,
  config: AuthConfig,
  serviceAuthenticator: ServiceAuthenticator,
): Promise<Principal | undefined> {
  const serviceHeader = req.header(SERVICE_AUTH_HEADER);
  if (serviceHeader) {
    const identity = serviceAuthenticator.verifyRequest(serviceHeader, {
      method: req.method,
      path: req.originalUrl.split('?')[0] ?? req.path,
      body: canonicalBody(req),
    });
    return { id: identity.serviceId, type: 'service', role: 'SERVICE', scopes: [] };
  }

  const apiKeyHeader = req.header('x-api-key');
  if (apiKeyHeader) {
    const parsed = parseApiKey(apiKeyHeader);
    if (!parsed) throw new AuthenticationError('Malformed API key', 'API_KEY_INVALID');
    const candidates = await repository.findApiKeyByPrefix(parsed.prefix);
    const match = candidates.find((candidate) => verifyApiKey(apiKeyHeader, candidate.key_hash));
    if (!match) throw new AuthenticationError('Invalid API key', 'API_KEY_INVALID');
    if (match.revoked_at) throw new AuthenticationError('API key has been revoked', 'API_KEY_REVOKED');
    if (!match.client_active) throw new AuthenticationError('Client is inactive', 'CLIENT_INACTIVE');
    if (match.expires_at && match.expires_at.getTime() < Date.now()) {
      throw new AuthenticationError('API key expired', 'API_KEY_EXPIRED');
    }

    void repository.touchApiKey(match.id).catch(() => undefined);
    return {
      id: match.client_external_id,
      type: 'service',
      role: match.role as Role,
      scopes: match.scopes,
      clientId: match.client_external_id,
      apiKeyId: match.id,
    };
  }

  const token = bearerToken(req);
  if (token) {
    const claims = verifyAccessToken(config.jwt, token);
    if (claims.typ === 'user') {
      const user = await repository.findUserById(claims.sub);
      if (!user || !user.is_active) throw new AuthenticationError('User is inactive or unknown', 'USER_INACTIVE');
      if (user.token_version !== claims.ver) throw new AuthenticationError('Token has been revoked', 'TOKEN_REVOKED');
    }
    return {
      id: claims.sub,
      type: claims.typ,
      role: claims.role,
      scopes: claims.scopes,
      clientId: claims.clientId,
      tokenVersion: claims.ver,
    };
  }

  return undefined;
}

export function requireAuth() {
  return (req: Request, _res: Response, next: NextFunction): void => {
    if (!req.principal) {
      next(new AuthenticationError('Authentication is required for this endpoint', 'AUTH_REQUIRED'));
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

/**
 * Signs the internal token forwarded to upstream services.
 * It is short-lived (60 s) and audience-scoped, so a captured token is useless
 * outside the internal call it was minted for.
 */
export function mintDownstreamToken(config: AuthConfig, principal: Principal, targetService: string): string {
  const issued = issueAccessToken(
    { ...config.jwt, accessTtlSeconds: 60, audience: `orbit-service:${targetService}` },
    {
      subject: principal.id,
      role: principal.role,
      type: 'service',
      scopes: [...rolePermissions(principal.role)],
      tokenVersion: principal.tokenVersion ?? 0,
      clientId: principal.clientId,
    },
  );
  return issued.token;
}

export interface IssuedApiKey {
  apiKey: string;
  prefix: string;
  hash: string;
}

export function createApiKeyMaterial(): IssuedApiKey {
  const generated = generateApiKey();
  return { apiKey: generated.plaintext, prefix: generated.prefix, hash: hashApiKey(parseApiKey(generated.plaintext)?.secret ?? '') };
}
