"""Event contracts and the transactional outbox (Python side).

Mirrors `packages/core/src/events/contracts.ts`. The envelope is identical across
languages so the gateway, the orchestrator and the microservices can all consume
each other's events without adapters.

Critical events are never published inline inside a business transaction: the
row is written to `outbox_events` in the same transaction as the state change,
and a dispatcher publishes it afterwards with at-least-once semantics. Consumers
deduplicate on `eventId`.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal, cast

from orbit_shared.logging import get_logger
from orbit_shared.metrics import OUTBOX_DISPATCHED, OUTBOX_PENDING

logger = get_logger(__name__)

EVENT_TYPES = (
    "ServiceRegistered",
    "ServiceUnavailable",
    "ServiceRecovered",
    "WorkflowStarted",
    "WorkflowCompleted",
    "WorkflowFailed",
    "WorkflowCancelled",
    "SagaStarted",
    "SagaCompleted",
    "SagaCompensated",
    "SagaCompensationFailed",
    "PaymentProcessed",
    "PaymentFailed",
    "InventoryReserved",
    "InventoryConfirmed",
    "InventoryReleased",
    "NotificationCreated",
)
EventType = Literal[
    "ServiceRegistered",
    "ServiceUnavailable",
    "ServiceRecovered",
    "WorkflowStarted",
    "WorkflowCompleted",
    "WorkflowFailed",
    "WorkflowCancelled",
    "SagaStarted",
    "SagaCompleted",
    "SagaCompensated",
    "SagaCompensationFailed",
    "PaymentProcessed",
    "PaymentFailed",
    "InventoryReserved",
    "InventoryConfirmed",
    "InventoryReleased",
    "NotificationCreated",
]

ROUTING_KEYS: Mapping[str, str] = {
    "ServiceRegistered": "service.registered",
    "ServiceUnavailable": "service.unavailable",
    "ServiceRecovered": "service.recovered",
    "WorkflowStarted": "workflow.started",
    "WorkflowCompleted": "workflow.completed",
    "WorkflowFailed": "workflow.failed",
    "WorkflowCancelled": "workflow.cancelled",
    "SagaStarted": "saga.started",
    "SagaCompleted": "saga.completed",
    "SagaCompensated": "saga.compensated",
    "SagaCompensationFailed": "saga.compensation.failed",
    "PaymentProcessed": "payment.processed",
    "PaymentFailed": "payment.failed",
    "InventoryReserved": "inventory.reserved",
    "InventoryConfirmed": "inventory.confirmed",
    "InventoryReleased": "inventory.released",
    "NotificationCreated": "notification.created",
}


def routing_key_for(event_type: str, version: int = 1) -> str:
    base = ROUTING_KEYS.get(event_type, event_type.lower())
    return f"{base}.v{version}"


#: Required payload fields per event type (contract-first validation).
PAYLOAD_CONTRACT: dict[str, tuple[str, ...]] = {
    "PaymentProcessed": ("paymentId", "orderId", "amountCents", "currency", "status"),
    "PaymentFailed": ("paymentId", "orderId", "amountCents", "currency", "status"),
    "InventoryReserved": ("reservationId", "orderId", "sku", "quantity", "status"),
    "InventoryConfirmed": ("reservationId", "orderId", "sku", "quantity", "status"),
    "InventoryReleased": ("reservationId", "orderId", "sku", "quantity", "status"),
    "NotificationCreated": ("notificationId", "orderId", "channel", "template", "status"),
}

#: Fields whose presence is mandatory in every envelope payload.
PAYLOAD_STATUS_VALUES: dict[str, tuple[str, ...]] = {
    "PaymentProcessed": ("CONFIRMED",),
    "PaymentFailed": ("REJECTED",),
    "InventoryReserved": ("RESERVED",),
    "InventoryConfirmed": ("CONFIRMED",),
    "InventoryReleased": ("RELEASED",),
    "NotificationCreated": ("QUEUED", "SENT", "FAILED"),
}


def validate_envelope_payload(event: EventEnvelope) -> list[str]:
    """Validates an event payload against the published contract.

    Returns a list of human-readable problems (empty when the payload is valid).
    A consumer that receives a non-empty list must nack the message without
    requeue: a payload that violates the contract will never become valid by
    retrying it.
    """
    errors: list[str] = []
    required = PAYLOAD_CONTRACT.get(event.event_type)
    if required is None:
        return errors

    for field_name in required:
        if field_name not in event.payload:
            errors.append(f"{event.event_type}: missing required field '{field_name}'")
        elif event.payload[field_name] is None:
            errors.append(f"{event.event_type}: field '{field_name}' is null")

    allowed_statuses = PAYLOAD_STATUS_VALUES.get(event.event_type)
    if allowed_statuses is not None and "status" in event.payload and event.payload["status"] not in allowed_statuses:
        errors.append(f"{event.event_type}: status '{event.payload['status']}' is not one of {allowed_statuses}")

    return errors


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class EventEnvelope:
    """Versioned event envelope. `event_version` bumps only on breaking changes."""

    event_id: str
    event_type: EventType
    event_version: int
    occurred_at: str
    correlation_id: str
    causation_id: str | None
    producer: str
    payload: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def create(
        cls,
        event_type: EventType,
        payload: dict[str, Any],
        *,
        correlation_id: str,
        producer: str,
        causation_id: str | None = None,
        event_version: int = 1,
    ) -> EventEnvelope:
        return cls(
            event_id=str(uuid.uuid4()),
            event_type=event_type,
            event_version=event_version,
            occurred_at=utc_now().isoformat(),
            correlation_id=correlation_id,
            causation_id=causation_id,
            producer=producer,
            payload=payload,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "eventId": self.event_id,
            "eventType": self.event_type,
            "eventVersion": self.event_version,
            "occurredAt": self.occurred_at,
            "correlationId": self.correlation_id,
            "causationId": self.causation_id,
            "producer": self.producer,
            "payload": self.payload,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> EventEnvelope:
        return cls(
            event_id=str(raw["eventId"]),
            event_type=cast(EventType, raw["eventType"]),
            event_version=int(raw.get("eventVersion", 1)),
            occurred_at=str(raw.get("occurredAt", utc_now().isoformat())),
            correlation_id=str(raw.get("correlationId", "-")),
            causation_id=str(raw["causationId"]) if raw.get("causationId") is not None else None,
            producer=str(raw.get("producer", "unknown")),
            payload=dict(raw.get("payload") or {}),
        )

    def validate(self) -> None:
        """Validates the envelope; raises ValueError on a malformed event."""
        if self.event_type not in EVENT_TYPES:
            raise ValueError(f"unknown event type: {self.event_type}")
        if self.event_version < 1:
            raise ValueError("eventVersion must be >= 1")
        if not self.event_id:
            raise ValueError("eventId is required")
        if not self.correlation_id:
            raise ValueError("correlationId is required")
        if not isinstance(self.payload, dict):
            raise ValueError("payload must be an object")


class EventPublisher:
    """Publishes envelopes through the broker with confirms enabled."""

    def __init__(self, broker: Any, *, producer: str, exchange: str = "orbit.events") -> None:
        self._broker = broker
        self._producer = producer
        self._exchange = exchange

    async def publish(self, event: EventEnvelope) -> None:
        event.validate()
        await self._broker.publish(
            event.to_dict(),
            exchange=self._exchange,
            routing_key=routing_key_for(event.event_type, event.event_version),
            message_id=event.event_id,
            correlation_id=event.correlation_id,
            causation_id=event.causation_id,
            headers={
                "event-type": event.event_type,
                "event-version": event.event_version,
                "producer": event.producer,
            },
        )
        logger.info(
            "event published",
            extra={
                "extra_fields": {
                    "event_id": event.event_id,
                    "event_type": event.event_type,
                    "routing_key": routing_key_for(event.event_type, event.event_version),
                }
            },
        )

    async def enqueue_in_outbox(
        self,
        session: Any,
        event: EventEnvelope,
        *,
        routing_key: str | None = None,
        exchange: str | None = None,
    ) -> None:
        """Writes the event to the outbox inside the caller's transaction.

        The caller passes its open `AsyncSession`; the INSERT therefore commits
        atomically with the business state change (transactional outbox).
        """
        from sqlalchemy import text

        event.validate()
        await session.execute(
            text(
                """
                INSERT INTO outbox_events (
                    event_id, event_type, event_version, exchange, routing_key,
                    producer, correlation_id, causation_id, payload, headers
                ) VALUES (
                    :event_id, :event_type, :event_version, :exchange, :routing_key,
                    :producer, :correlation_id, :causation_id, CAST(:payload AS jsonb), CAST(:headers AS jsonb)
                )
                """
            ),
            {
                "event_id": event.event_id,
                "event_type": event.event_type,
                "event_version": event.event_version,
                "exchange": exchange or self._exchange,
                "routing_key": routing_key or routing_key_for(event.event_type, event.event_version),
                "producer": event.producer,
                "correlation_id": event.correlation_id,
                "causation_id": event.causation_id,
                "payload": json.dumps(event.payload, default=str),
                "headers": json.dumps(
                    {
                        "event-type": event.event_type,
                        "event-version": event.event_version,
                        "producer": event.producer,
                    }
                ),
            },
        )


async def publish_event(
    broker: Any,
    event_type: EventType,
    payload: dict[str, Any],
    *,
    correlation_id: str,
    producer: str,
    causation_id: str | None = None,
) -> EventEnvelope:
    """Convenience helper for non-critical, fire-and-forget events."""
    event = EventEnvelope.create(
        event_type,
        payload,
        correlation_id=correlation_id,
        producer=producer,
        causation_id=causation_id,
    )
    await EventPublisher(broker, producer=producer).publish(event)
    return event


class OutboxDispatcher:
    """Polls `outbox_events` and publishes pending rows with backoff.

    Guarantees at-least-once delivery: a row is marked PUBLISHED only after the
    broker confirmed the publish. If the process dies between publish and
    update, the event is published again — hence consumer deduplication.
    """

    def __init__(
        self,
        database: Any,
        broker: Any,
        *,
        producer: str,
        batch_size: int = 50,
        poll_interval: float = 1.0,
        max_attempts: int = 10,
    ) -> None:
        self._database = database
        self._broker = broker
        self._producer = producer
        self._batch_size = batch_size
        self._poll_interval = poll_interval
        self._max_attempts = max_attempts
        self._task: Any | None = None
        self._stopping = False

    async def dispatch_once(self) -> int:
        from sqlalchemy import text

        published = 0
        async with self._database.session() as session:
            # The claim takes a lease (DISPATCHING + locked_until). Without the
            # state change, two dispatchers would both see the row as PENDING
            # after their claim transactions committed and publish a duplicate.
            rows = (
                (
                    await session.execute(
                        text(
                            """
                        WITH claimed AS (
                            SELECT id FROM outbox_events
                            WHERE (status = 'PENDING' AND next_attempt_at <= now())
                               OR (status = 'DISPATCHING' AND locked_until IS NOT NULL AND locked_until < now())
                            ORDER BY created_at
                            LIMIT :batch
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE outbox_events o
                        SET status = 'DISPATCHING',
                            attempts = o.attempts + 1,
                            locked_until = now() + interval '30 seconds',
                            locked_by = :producer,
                            updated_at = now()
                        FROM claimed
                        WHERE o.id = claimed.id
                        RETURNING o.id, o.event_id, o.event_type, o.event_version, o.exchange,
                                  o.routing_key, o.producer, o.correlation_id, o.causation_id,
                                  o.payload, o.headers, o.attempts
                        """
                        ),
                        {"batch": self._batch_size, "producer": self._producer},
                    )
                )
                .mappings()
                .all()
            )

            for row in rows:
                event = EventEnvelope(
                    event_id=str(row["event_id"]),
                    event_type=row["event_type"],
                    event_version=int(row["event_version"]),
                    occurred_at=utc_now().isoformat(),
                    correlation_id=row["correlation_id"],
                    causation_id=row["causation_id"],
                    producer=row["producer"],
                    payload=row["payload"],
                )
                try:
                    await self._broker.publish(
                        event.to_dict(),
                        exchange=row["exchange"],
                        routing_key=row["routing_key"],
                        message_id=event.event_id,
                        correlation_id=event.correlation_id,
                        causation_id=event.causation_id,
                        headers=row["headers"] or {},
                    )
                    await session.execute(
                        text(
                            "UPDATE outbox_events SET status = 'PUBLISHED', published_at = now(), locked_until = NULL, updated_at = now(), last_error = NULL WHERE id = :id"
                        ),
                        {"id": row["id"]},
                    )
                    published += 1
                    OUTBOX_DISPATCHED.labels(producer=row["producer"], outcome="success").inc()
                except Exception as exc:
                    status = "FAILED" if int(row["attempts"]) >= self._max_attempts else "PENDING"
                    await session.execute(
                        text(
                            """
                            UPDATE outbox_events
                            SET status = :status,
                                last_error = :error,
                                locked_until = NULL,
                                locked_by = NULL,
                                next_attempt_at = now() + make_interval(secs => :backoff),
                                updated_at = now()
                            WHERE id = :id
                            """
                        ),
                        {
                            "id": row["id"],
                            "status": status,
                            "error": str(exc)[:500],
                            "backoff": min(2 ** int(row["attempts"]), 60),
                        },
                    )
                    logger.error(
                        "outbox publish failed",
                        extra={"extra_fields": {"outbox_id": str(row["id"]), "error": str(exc)[:200]}},
                    )
        return published

    async def pending_count(self) -> int:
        row = await self._database.fetch_one(
            "SELECT count(*) AS pending FROM outbox_events WHERE status IN ('PENDING','DISPATCHING')"
        )
        pending = int(row["pending"]) if row else 0
        # Publish the backlog so the dashboard can alert on a stuck dispatcher.
        OUTBOX_PENDING.labels(producer=self._producer).set(pending)
        return pending

    def start(self) -> None:
        import asyncio

        if self._task is not None:
            return
        self._stopping = False

        async def _loop() -> None:
            while not self._stopping:
                try:
                    await self.dispatch_once()
                    # Refresh the backlog gauge every cycle so a stalled
                    # dispatcher is visible on the dashboard.
                    await self.pending_count()
                except Exception as exc:
                    logger.error("outbox loop error", extra={"extra_fields": {"error": str(exc)[:200]}})
                await asyncio.sleep(self._poll_interval)

        self._task = asyncio.create_task(_loop(), name="outbox-dispatcher")

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except BaseException:
                pass
            self._task = None
