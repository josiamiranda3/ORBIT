"""Notification Service — event consumer and notification ledger."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Request, status
from pydantic import BaseModel, Field
from sqlalchemy.exc import IntegrityError

from orbit_shared.deps import get_context
from orbit_shared.errors import ConflictError, NotFoundError, ValidationError
from orbit_shared.events import EventEnvelope

router = APIRouter()


class SendNotificationRequest(BaseModel):
    order_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._:-]+$")
    channel: str = Field(default="EMAIL", pattern=r"^(EMAIL|SMS|WEBHOOK)$")
    recipient: str = Field(min_length=3, max_length=254)
    template: str = Field(default="order-confirmation", max_length=64, pattern=r"^[a-z0-9-]+$")
    payload: dict[str, Any] = Field(default_factory=dict)
    correlation_id: str | None = Field(default=None, max_length=128)
    simulate_failure: bool = False


@router.post("/notifications", status_code=status.HTTP_201_CREATED)
async def create_notification(payload: SendNotificationRequest, request: Request) -> dict[str, Any]:
    """Records and simulates sending a notification.

    Deduplication is enforced on (order_id, template, channel): the same
    confirmation for the same order is never sent twice, even when the
    originating event is redelivered (at-least-once delivery).
    """
    context = get_context(request)
    state = request.app.state.orbit
    db = state["db"]
    logger = state["logger"]

    idempotency_key = request.headers.get("idempotency-key")

    existing = await db.fetch_one(
        """
        SELECT * FROM notifications
        WHERE order_id = :order_id AND template = :template AND channel = :channel
        ORDER BY created_at LIMIT 1
        """,
        {"order_id": payload.order_id, "template": payload.template, "channel": payload.channel},
    )
    if existing:
        return {
            "data": _serialize(existing),
            "meta": {"idempotentReplay": True, "requestId": context.request_id},
        }

    if idempotency_key:
        existing = await db.fetch_one(
            "SELECT * FROM notifications WHERE idempotency_key = :key", {"key": idempotency_key}
        )
        if existing:
            return {"data": _serialize(existing), "meta": {"idempotentReplay": True}}

    notification_id = uuid.uuid4()
    now = datetime.now(UTC)
    status_value = "FAILED" if payload.simulate_failure else "SENT"
    error_message = "SIMULATED_DELIVERY_FAILURE" if payload.simulate_failure else None

    try:
        await db.execute(
            """
            INSERT INTO notifications
                (id, order_id, channel, recipient, template, status, attempts, idempotency_key,
                 correlation_id, payload, error_message, created_at, updated_at, sent_at)
            VALUES
                (CAST(:id AS uuid), CAST(:order_id AS text), CAST(:channel AS text),
                 CAST(:recipient AS text), CAST(:template AS text), CAST(:status AS text), 1,
                 CAST(:idempotency_key AS text), CAST(:correlation_id AS text),
                 CAST(:payload AS jsonb), CAST(:error AS text),
                 CAST(:now AS timestamptz), CAST(:now AS timestamptz),
                 CASE WHEN CAST(:status AS text) = 'SENT' THEN CAST(:now AS timestamptz) ELSE NULL END)
            """,
            {
                "id": str(notification_id),
                "order_id": payload.order_id,
                "channel": payload.channel,
                "recipient": payload.recipient,
                "template": payload.template,
                "status": status_value,
                "idempotency_key": idempotency_key,
                "correlation_id": payload.correlation_id or context.correlation_id,
                "payload": _json(payload.payload),
                "error": error_message,
                "now": now,
            },
        )
    except IntegrityError as exc:
        existing = await db.fetch_one(
            "SELECT * FROM notifications WHERE order_id = :order_id AND template = :template AND channel = :channel",
            {"order_id": payload.order_id, "template": payload.template, "channel": payload.channel},
        )
        if existing:
            return {"data": _serialize(existing), "meta": {"idempotentReplay": True}}
        raise ConflictError("Notification could not be created") from exc

    event = EventEnvelope.create(
        "NotificationCreated",
        {
            "notificationId": str(notification_id),
            "orderId": payload.order_id,
            "channel": payload.channel,
            "template": payload.template,
            "status": status_value,
        },
        correlation_id=payload.correlation_id or context.correlation_id,
        producer="notification-service",
    )
    async with db.session() as session:
        await state["publisher"].enqueue_in_outbox(session, event)

    logger.info(
        "notification processed",
        extra={
            "extra_fields": {
                "notification_id": str(notification_id),
                "order_id": payload.order_id,
                "channel": payload.channel,
                "status": status_value,
            }
        },
    )

    record = await db.fetch_one("SELECT * FROM notifications WHERE id = :id", {"id": str(notification_id)})
    return {
        "data": _serialize(record),
        "meta": {"requestId": context.request_id, "correlationId": context.correlation_id},
    }


@router.get("/notifications")
async def list_notifications(
    request: Request, order_id: str | None = None, limit: int = 20, offset: int = 0
) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    limit = max(1, min(100, limit))
    if order_id:
        rows = await db.fetch_all(
            "SELECT * FROM notifications WHERE order_id = :order_id ORDER BY created_at DESC LIMIT :limit OFFSET :offset",
            {"order_id": order_id, "limit": limit, "offset": max(0, offset)},
        )
    else:
        rows = await db.fetch_all(
            "SELECT * FROM notifications ORDER BY created_at DESC LIMIT :limit OFFSET :offset",
            {"limit": limit, "offset": max(0, offset)},
        )
    return {"data": [_serialize(row) for row in rows]}


@router.get("/notifications/{notification_id}")
async def get_notification(notification_id: str, request: Request) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    record = await db.fetch_one("SELECT * FROM notifications WHERE id = :id", {"id": notification_id})
    if not record:
        raise NotFoundError("Notification", "NOTIFICATION_NOT_FOUND")
    return {"data": _serialize(record)}


@router.post("/notifications/{notification_id}/retry")
async def retry_notification(notification_id: str, request: Request) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    logger = request.app.state.orbit["logger"]
    record = await db.fetch_one("SELECT * FROM notifications WHERE id = :id", {"id": notification_id})
    if not record:
        raise NotFoundError("Notification", "NOTIFICATION_NOT_FOUND")
    if record["status"] == "SENT":
        return {"data": _serialize(record), "meta": {"idempotentReplay": True}}
    if int(record["attempts"]) >= 5:
        raise ConflictError(
            "Notification retry limit reached", "RETRY_LIMIT_REACHED", details={"attempts": int(record["attempts"])}
        )

    await db.execute(
        "UPDATE notifications SET status = 'SENT', attempts = attempts + 1, sent_at = now(), error_message = NULL, updated_at = now() WHERE id = :id",
        {"id": notification_id},
    )
    logger.info("notification retried", extra={"extra_fields": {"notification_id": notification_id}})
    updated = await db.fetch_one("SELECT * FROM notifications WHERE id = :id", {"id": notification_id})
    return {"data": _serialize(updated)}


@router.post("/internal/v1/notification/compensate")
async def compensate(request: Request) -> dict[str, Any]:
    """Notifications are non-reversible business side effects.

    Compensation here marks the notification as retracted in the ledger; the
    simulated message has already been "delivered". This asymmetry is real in
    production and is documented in docs/SAGA_PATTERN.md.
    """
    body = await request.json()
    raw_payload = body.get("payload")
    payload: dict[str, Any] = raw_payload if isinstance(raw_payload, dict) else {}
    nested = payload.get("data")
    entity: dict[str, Any] = nested if isinstance(nested, dict) else payload
    notification_id = entity.get("notificationId") or entity.get("notification_id")
    if not notification_id:
        raise ValidationError("notificationId is required")
    db = request.app.state.orbit["db"]
    patch = await db.fetch_one(
        "UPDATE notifications SET status = 'RETRACTED', updated_at = now() WHERE id = :id RETURNING *",
        {"id": str(notification_id)},
    )
    if not patch:
        raise NotFoundError("Notification", "NOTIFICATION_NOT_FOUND")
    return {"data": _serialize(patch), "meta": {"compensation": "retracted"}}


@router.get("/internal/v1/notification/stats")
async def stats(request: Request) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    rows = await db.fetch_all("SELECT status, count(*) AS count FROM notifications GROUP BY status")
    return {"data": {row["status"]: int(row["count"]) for row in rows}}


def _serialize(record: Any) -> dict[str, Any]:
    if not record:
        return {}
    return {
        "notificationId": str(record["id"]),
        "orderId": record["order_id"],
        "channel": record["channel"],
        "recipient": record["recipient"],
        "template": record["template"],
        "status": record["status"],
        "attempts": int(record["attempts"]),
        "errorMessage": record["error_message"],
        "correlationId": record["correlation_id"],
        "createdAt": record["created_at"].isoformat() if record["created_at"] else None,
        "sentAt": record["sent_at"].isoformat() if record["sent_at"] else None,
    }


def _json(value: Any) -> str:
    import json

    return json.dumps(value, default=str)
