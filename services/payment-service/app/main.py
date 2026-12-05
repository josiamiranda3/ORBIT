"""Payment Service — independent FastAPI process with its own database."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

# The shared runtime lives next to the services; this keeps every service
# independently runnable without installing a package from PyPI.
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "shared"))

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


class PaymentSettings(BaseServiceSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", case_sensitive=False)

    service_name: str = "payment-service"
    port: int = 8091
    max_payment_cents: int = 100_000_000
    database_url: str = "postgresql+asyncpg://orbit:orbit_local_password@localhost:55432/orbit_payment"


settings = PaymentSettings()

app = create_service_app(
    settings=settings,
    title="ORBIT Payment Service",
    description="Simulated payment processing with idempotency and refund compensation.",
    version="1.0.0",
)

logger = get_logger(__name__)
app.include_router(router)


def _build_consumer_spec() -> QueueSpec:
    return QueueSpec(
        name="orbit.payment.commands",
        exchange="orbit.commands",
        routing_key="payment.*.v1",
        dead_letter_exchange="orbit.commands.dlx",
        dead_letter_queue="orbit.payment.commands.dlq",
        max_retries=3,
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

    consumer = Consumer(broker, _build_consumer_spec(), _handle_command, database=db)
    await consumer.start()
    state["consumer"] = consumer

    async def readiness() -> dict[str, Any]:
        db_health = await db.health()
        broker_health = await broker.health()
        ready = db_health.ok
        return {
            "ready": ready,
            "status": "READY" if ready and broker_health["ok"] else ("DEGRADED" if ready else "NOT_READY"),
            "dependencies": {
                "postgresql": {"status": "UP" if db_health.ok else "DOWN", "latencyMs": db_health.latency_ms},
                "rabbitmq": {"status": "UP" if broker_health["ok"] else "DOWN", "latencyMs": 0},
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


async def _handle_command(payload: dict[str, Any], retry_count: int) -> None:
    """Consumes compensation commands addressed to this service."""
    operation = (payload.get("payload") or {}).get("operation")
    logger.info("payment command received", extra={"extra_fields": {"operation": operation, "retry": retry_count}})
    if operation == "refundPayment":
        payment_id = (payload.get("payload") or {}).get("paymentId")
        if not payment_id:
            raise ValueError("paymentId missing from compensation command")
        # The HTTP compensation endpoint performs the actual work; the command
        # path exists so the queue is drained and observable even when the
        # orchestrator already compensated over HTTP (idempotent either way).
        logger.info("compensation command acknowledged", extra={"extra_fields": {"payment_id": payment_id}})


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
