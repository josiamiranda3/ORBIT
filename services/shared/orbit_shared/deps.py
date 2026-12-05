"""Request-scoped dependencies: identity, correlation and role checks."""

from __future__ import annotations

from dataclasses import dataclass

from fastapi import Depends, Request

from orbit_shared.errors import AuthenticationError, AuthorizationError
from orbit_shared.security import SERVICE_AUTH_HEADER, TokenClaims, TokenValidator

ROLE_ORDER = {"VIEWER": 1, "SERVICE": 2, "OPERATOR": 3, "ADMIN": 4}


@dataclass(frozen=True)
class ServiceContext:
    """Immutable identity of the caller for the current request."""

    request_id: str
    correlation_id: str
    actor_id: str | None
    actor_role: str | None
    token_type: str
    scopes: tuple[str, ...]
    client_id: str | None
    service_id: str | None
    is_internal: bool

    @property
    def is_authenticated(self) -> bool:
        return self.actor_id is not None

    def has_role(self, *roles: str) -> bool:
        if self.actor_role is None:
            return False
        if self.actor_role == "ADMIN":
            return True
        return any(ROLE_ORDER.get(self.actor_role, 0) >= ROLE_ORDER.get(role, 99) for role in roles)

    def has_scope(self, *scopes: str) -> bool:
        return "*" in self.scopes or any(scope in self.scopes for scope in scopes)


def _bearer_token(request: Request) -> str | None:
    header = request.headers.get("authorization")
    if not header:
        return None
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        return None
    return token.strip()


def build_context(request: Request, validator: TokenValidator | None) -> ServiceContext:
    """Resolves the caller identity from the validated bearer token.

    Internal calls carry `X-Service-Auth` instead; that path is verified by the
    service-auth dependency, and `service_id` is filled from the verified header
    (never from an unverified client-supplied field).
    """
    request_id = getattr(request.state, "request_id", "-")
    correlation_id = getattr(request.state, "correlation_id", request_id)
    service_id: str | None = getattr(request.state, "service_id", None)

    token = _bearer_token(request)
    if token is None:
        return ServiceContext(
            request_id=request_id,
            correlation_id=correlation_id,
            actor_id=service_id,
            actor_role="SERVICE" if service_id else None,
            token_type="service" if service_id else "anonymous",
            scopes=(),
            client_id=None,
            service_id=service_id,
            is_internal=service_id is not None,
        )

    if validator is None:
        raise AuthenticationError("Token validation is not configured for this service")

    claims: TokenClaims = validator.validate(token)
    return ServiceContext(
        request_id=request_id,
        correlation_id=correlation_id,
        actor_id=claims.subject,
        actor_role=claims.role,
        token_type=claims.token_type,
        scopes=claims.scopes,
        client_id=claims.client_id,
        service_id=service_id,
        is_internal=claims.token_type == "service",
    )


def context_dependency(validator: TokenValidator | None):
    async def _dependency(request: Request) -> ServiceContext:
        context = build_context(request, validator)
        request.state.context = context
        return context

    return _dependency


def get_context(request: Request) -> ServiceContext:
    """Returns the context installed by the context dependency.

    Public services (the demonstrative microservices) authenticate internal
    callers with the HMAC service-auth header and accept anonymous external
    calls for their demo endpoints; the gateway is the enforcement point for
    external authorization. `build_context` therefore runs lazily here when the
    resolved context was not installed by a dependency override.
    """
    context = getattr(request.state, "context", None)
    if context is not None:
        return context

    validator = getattr(request.app.state, "service_validator", None)
    resolved = build_context(request, validator)
    request.state.context = resolved
    return resolved


def require_roles(*roles: str):
    async def _dependency(context: ServiceContext = Depends(get_context)) -> ServiceContext:
        if not context.has_role(*roles):
            raise AuthorizationError(
                f"This operation requires one of the roles: {', '.join(roles)}",
                details={"requiredRoles": list(roles), "actualRole": context.actor_role},
            )
        return context

    return _dependency


def require_scopes(*scopes: str):
    async def _dependency(context: ServiceContext = Depends(get_context)) -> ServiceContext:
        if not context.has_scope(*scopes):
            raise AuthorizationError("Missing required scope", details={"requiredScopes": list(scopes)})
        return context

    return _dependency


__all__ = [
    "SERVICE_AUTH_HEADER",
    "ServiceContext",
    "build_context",
    "context_dependency",
    "get_context",
    "require_roles",
    "require_scopes",
]
