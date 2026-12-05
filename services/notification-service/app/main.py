"""Notification Service — independent FastAPI process with its own database."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "shared"))

from datetime import UTC

from fastapi import FastAPI
from pydantic_settings import SettingsConfigDict

from app.api import router
from orbit_shared.app import create_service_app
from orbit_shared.config import BaseServiceSettings
from orbit_shared.db import Database
from orbit_shared.events import EventPublisher, OutboxDispatcher
from orbit_shared.logging import get_logger
from orbit_shared.messaging import Broker, Consumer, QueueSpec
from orbit_shared.registry_client import RegistryClient
from orbit_shared.security import ServiceAuthenticator, TokenValidator

MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"


class NotificationSettings(BaseServiceSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", case_sensitive=False)

    service_name: str = "notification-service"
    port: int = 8093
    database_url: str = "postgresql+asyncpg://orbit:orbit_local_password@localhost:55432/orbit_notification"


settings = NotificationSettings()

app = create_service_app(
    settings=settings,
    title="ORBIT Notification Service",
    description="Event-driven notification ledger with deduplication and retry accounting.",
    version="1.0.0",
)

logger = get_logger(__name__)
app.include_router(router)


def _event_consumer_spec() -> QueueSpec:
    """Consumes domain events: this service is driven by the event stream."""
    return QueueSpec(
        name="orbit.notification.commands",
        exchange="orbit.events",
        routing_key="#",
        dead_letter_exchange="orbit.events.dlx",
        dead_letter_queue="orbit.notification.commands.dlq",
        max_retries=5,
    )


async def _startup(app: FastAPI, state: dict[str, Any]) -> None:
    db = Database(
        settings.database_url,
        pool_size=settings.database_pool_size,
        max_overflow=settings.database_max_overflow,
        statement_timeout_ms=settings.database_statement_timeout_ms,
        echo=settings.database_echo,
    )
    await _apply_migrations(db)
    broker = Broker(settings.rabbitmq_url, service_name=settings.service_name, prefetch=settings.rabbitmq_prefetch)
    await broker.connect()

    state["db"] = db
    state["broker"] = broker
    state["logger"] = logger
    state["publisher"] = EventPublisher(broker, producer=settings.service_name)
    state["validator"] = TokenValidator(
        settings.jwt_secret, settings.jwt_issuer, settings.jwt_audience, settings.jwt_algorithm
    )
    app.state.service_validator = state["validator"]
    state["service_authenticator"] = ServiceAuthenticator(
        settings.service_auth_secret, max_skew_seconds=settings.service_auth_max_skew_seconds
    )
    app.state.service_authenticator = state["service_authenticator"]

    if settings.registry_enabled:
        port = int(__import__("os").environ.get("PORT", str(settings.port)))
        registry = RegistryClient(
            registry_url=settings.registry_url,
            service_name=settings.service_name,
            instance_id=settings.instance_id,
            public_url=f"http://{settings.host if settings.host != '0.0.0.0' else 'localhost'}:{port}",
            version=settings.service_version,
            authenticator=state["service_authenticator"],
            heartbeat_seconds=settings.registry_heartbeat_seconds,
            ttl_seconds=settings.registry_ttl_seconds,
        )
        registry.start()
        state["registry_client"] = registry

    dispatcher = OutboxDispatcher(
        db, broker, producer=settings.service_name, poll_interval=settings.outbox_poll_interval_seconds
    )
    dispatcher.start()
    state["outbox"] = dispatcher

    consumer = Consumer(broker, _event_consumer_spec(), _handle_event, database=db)
    await consumer.start()
    state["consumer"] = consumer

    async def readiness() -> dict[str, Any]:
        db_health = await db.health()
        broker_health = await broker.health()
        return {
            "ready": db_health.ok,
            "status": "READY"
            if db_health.ok and broker_health["ok"]
            else ("DEGRADED" if db_health.ok else "NOT_READY"),
            "dependencies": {
                "postgresql": {"status": "UP" if db_health.ok else "DOWN", "latencyMs": db_health.latency_ms},
                "rabbitmq": {"status": "UP" if broker_health.ok else "DOWN", "latencyMs": 0},
            },
        }

    state["readiness"] = readiness


async def _shutdown(app: FastAPI, state: dict[str, Any]) -> None:
    registry: Any = state.get("registry_client")
    if registry is not None:
        await registry.stop()
    outbox: OutboxDispatcher | None = state.get("outbox")
    if outbox is not None:
        await outbox.stop()
    broker: Broker | None = state.get("broker")
    if broker is not None:
        await broker.close()
    db: Database | None = state.get("db")
    if db is not None:
        await db.close()


async def _handle_event(payload: dict[str, Any], retry_count: int) -> None:
    """Reacts to domain events by recording (and "sending") a notification.

    This is where at-least-once meets deduplication: the same event may arrive
    twice, but the (order_id, template, channel) uniqueness in the ledger means
    only one notification is ever produced.
    """
    event_type = payload.get("eventType")
    body = payload.get("payload") or {}
    correlation_id = payload.get("correlationId") or "-"
    db = _resolve_db()
    if db is None:
        logger.warning("notification consumer has no database binding")
        return

    order_id = body.get("orderId")
    if not order_id:
        logger.info("event without orderId ignored", extra={"extra_fields": {"event_type": event_type}})
        return

    templates = {
        "WorkflowCompleted": ("order-confirmation", "Your order has been confirmed."),
        "WorkflowFailed": ("order-cancelled", "Your order could not be completed."),
        "SagaCompensated": ("order-compensated", "Your order was cancelled and any charges were reversed."),
        "PaymentProcessed": ("payment-received", "We received your payment."),
        "InventoryReserved": ("stock-reserved", "Your items are reserved."),
    }
    mapping = templates.get(str(event_type))
    if mapping is None:
        return
    template, message = mapping

    existing = await db.fetch_one(
        """
        SELECT id FROM notifications
        WHERE order_id = :order_id AND template = :template AND channel = 'EMAIL'
        """,
        {"order_id": order_id, "template": template},
    )
    if existing:
        logger.info(
            "notification already recorded for event",
            extra={"extra_fields": {"order_id": order_id, "template": template, "event_type": event_type}},
        )
        return

    import uuid
    from datetime import datetime

    await db.execute(
        """
        INSERT INTO notifications
            (id, order_id, channel, recipient, template, status, attempts, correlation_id,
             payload, created_at, updated_at, sent_at, event_id)
        VALUES
            (:id, :order_id, 'EMAIL', :recipient, :template, 'SENT', 1, :correlation_id,
             CAST(:payload AS jsonb), :now, :now, :now, :event_id)
        """,
        {
            "id": str(uuid.uuid4()),
            "order_id": order_id,
            "recipient": body.get("customerEmail") or "customer@example.com",
            "template": template,
            "correlation_id": correlation_id,
            "payload": __import__("json").dumps({"message": message, "eventType": event_type}),
            "now": datetime.now(UTC),
            "event_id": payload.get("eventId"),
        },
    )
    logger.info(
        "notification created from event",
        extra={
            "extra_fields": {"order_id": order_id, "template": template, "event_type": event_type, "retry": retry_count}
        },
    )


def _resolve_db() -> Database | None:
    state: dict[str, Any] = app.state.orbit
    database = state.get("db")
    return database if isinstance(database, Database) else None


async def _apply_migrations(db: Database) -> None:
    """Applies every migration file owned by this service (idempotent)."""
    from pathlib import Path as _Path

    shared = _Path(__file__).resolve().parents[3] / "shared" / "migrations"
    applied = await db.apply_migrations(MIGRATIONS)
    if shared.exists():
        applied += await db.apply_migrations(shared)
    if applied:
        logger.info("migrations applied", extra={"extra_fields": {"files": applied}})


state = app.state.orbit
state["startup"] = _startup
state["shutdown"] = _shutdown


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host=settings.host, port=settings.port, log_config=None)
