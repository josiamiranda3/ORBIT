"""
ORBIT — shared Python runtime for the demonstrative microservices.

Every service in `services/` has an independent process, an independent
database and its own FastAPI application. What they *do* share is this small
package: configuration loading, structured logging, error envelopes, JWT/HMAC
service authentication, RabbitMQ plumbing (outbox + idempotent consumer) and
OpenTelemetry/Prometheus wiring.

Sharing infrastructure code is not sharing domain code: no service imports
another service's models, and no service can reach another service's tables.
"""

from orbit_shared.app import create_service_app
from orbit_shared.config import BaseServiceSettings
from orbit_shared.db import Database, DatabaseHealth
from orbit_shared.deps import ServiceContext, get_context, require_roles
from orbit_shared.errors import (
    AppError,
    AuthenticationError,
    AuthorizationError,
    ConflictError,
    DependencyUnavailableError,
    NotFoundError,
    ValidationError,
)
from orbit_shared.events import EventEnvelope, EventPublisher, OutboxDispatcher, publish_event
from orbit_shared.logging import configure_logging, get_logger, request_context
from orbit_shared.messaging import Broker, Consumer, IdempotencyStore
from orbit_shared.security import ServiceAuthenticator, TokenValidator

__all__ = [
    "AppError",
    "AuthenticationError",
    "AuthorizationError",
    "BaseServiceSettings",
    "Broker",
    "ConflictError",
    "Consumer",
    "Database",
    "DatabaseHealth",
    "DependencyUnavailableError",
    "EventEnvelope",
    "EventPublisher",
    "IdempotencyStore",
    "NotFoundError",
    "OutboxDispatcher",
    "ServiceAuthenticator",
    "ServiceContext",
    "TokenValidator",
    "ValidationError",
    "configure_logging",
    "create_service_app",
    "get_context",
    "get_logger",
    "publish_event",
    "request_context",
    "require_roles",
]
