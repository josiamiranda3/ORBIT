"""Payment Service — owns payments, refunds and its own database."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from fastapi import APIRouter, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from orbit_shared.deps import get_context
from orbit_shared.errors import ConflictError, NotFoundError, ValidationError
from orbit_shared.events import EventEnvelope

router = APIRouter()


# ---------------------------------------------------------------------------
# Contracts
# ---------------------------------------------------------------------------
class PaymentItem(BaseModel):
    sku: str = Field(min_length=1, max_length=64)
    quantity: int = Field(ge=1, le=10_000)
    unit_price_cents: int = Field(ge=1, le=100_000_000)


class CreatePaymentRequest(BaseModel):
    order_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._:-]+$")
    amount_cents: int = Field(ge=1, le=1_000_000_000)
    currency: str = Field(min_length=3, max_length=3, pattern=r"^[A-Z]{3}$")
    method: str = Field(default="CARD", pattern=r"^(CARD|PIX|BOLETO|WALLET)$")
    customer_email: str | None = Field(default=None, max_length=254)
    items: list[PaymentItem] = Field(default_factory=list)
    # Deliberate failure injection used by Scenario B (payment failure saga).
    simulate_failure: bool = False
    correlation_id: str | None = Field(default=None, max_length=128)


class RefundRequest(BaseModel):
    reason: str = Field(default="saga-compensation", max_length=128)
    correlation_id: str | None = Field(default=None, max_length=128)


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@router.post("/payments", status_code=status.HTTP_201_CREATED)
async def create_payment(payload: CreatePaymentRequest, request: Request) -> dict[str, Any]:
    """Creates a payment. Idempotent on (order_id, idempotency key)."""
    context = get_context(request)
    state = request.app.state.orbit
    db = state["db"]
    settings = state["settings"]
    logger = state["logger"]

    idempotency_key = request.headers.get("idempotency-key")
    if idempotency_key and len(idempotency_key) > 128:
        raise ValidationError("Idempotency-Key is too long")

    # Idempotency: the same (order_id, key) returns the original payment.
    if idempotency_key:
        existing = await db.fetch_one(
            "SELECT * FROM payments WHERE order_id = :order_id AND idempotency_key = :key",
            {"order_id": payload.order_id, "key": idempotency_key},
        )
        if existing:
            return {
                "data": _serialize_payment(existing),
                "meta": {"idempotentReplay": True, "requestId": context.request_id},
            }

    # Business validation: a payment cannot exceed the declared items total when
    # items are supplied (defence against tampered orchestration payloads).
    if payload.items:
        declared = sum(item.quantity * item.unit_price_cents for item in payload.items)
        if declared != payload.amount_cents:
            raise ValidationError(
                "amount_cents does not match the sum of items",
                details={"declared": declared, "amount_cents": payload.amount_cents},
            )

    if payload.simulate_failure:
        decision = "REJECTED"
        failure_code = "SIMULATED_INSUFFICIENT_FUNDS"
    elif payload.amount_cents > settings.max_payment_cents:
        decision = "REJECTED"
        failure_code = "AMOUNT_EXCEEDS_LIMIT"
    else:
        decision = "CONFIRMED"
        failure_code = None

    payment_id = uuid.uuid4()
    now = datetime.now(UTC)

    try:
        await db.execute(
            """
            INSERT INTO payments (
                id, order_id, amount_cents, currency, method, status, customer_email,
                idempotency_key, failure_code, correlation_id, created_at, updated_at
            ) VALUES (
                :id, :order_id, :amount_cents, :currency, :method, :status, :email,
                :idempotency_key, :failure_code, :correlation_id, :now, :now
            )
            """,
            {
                "id": str(payment_id),
                "order_id": payload.order_id,
                "amount_cents": payload.amount_cents,
                "currency": payload.currency,
                "method": payload.method,
                "status": decision,
                "email": payload.customer_email,
                "idempotency_key": idempotency_key,
                "failure_code": failure_code,
                "correlation_id": payload.correlation_id or context.correlation_id,
                "now": now,
            },
        )
    except IntegrityError as exc:
        # Unique constraint on (order_id, idempotency_key): another replica won.
        existing = await db.fetch_one(
            "SELECT * FROM payments WHERE order_id = :order_id AND idempotency_key = :key",
            {"order_id": payload.order_id, "key": idempotency_key},
        )
        if existing:
            return {"data": _serialize_payment(existing), "meta": {"idempotentReplay": True}}
        raise ConflictError("Payment could not be created") from exc

    for item in payload.items:
        await db.execute(
            """
            INSERT INTO payment_items (id, payment_id, sku, quantity, unit_price_cents)
            VALUES (:id, :payment_id, :sku, :quantity, :unit_price)
            """,
            {
                "id": str(uuid.uuid4()),
                "payment_id": str(payment_id),
                "sku": item.sku,
                "quantity": item.quantity,
                "unit_price": item.unit_price_cents,
            },
        )

    event = EventEnvelope.create(
        "PaymentProcessed" if decision == "CONFIRMED" else "PaymentFailed",
        {
            "paymentId": str(payment_id),
            "orderId": payload.order_id,
            "amountCents": payload.amount_cents,
            "currency": payload.currency,
            "status": decision,
        },
        correlation_id=payload.correlation_id or context.correlation_id,
        producer="payment-service",
    )
    # The payment row and the event row commit together (transactional outbox).
    async with db.session() as session:
        await state["publisher"].enqueue_in_outbox(session, event)

    logger.info(
        "payment created",
        extra={
            "extra_fields": {
                "payment_id": str(payment_id),
                "order_id": payload.order_id,
                "status": decision,
                "amount_cents": payload.amount_cents,
            }
        },
    )

    record = await db.fetch_one("SELECT * FROM payments WHERE id = :id", {"id": str(payment_id)})
    return {
        "data": _serialize_payment(record),
        "meta": {"requestId": context.request_id, "correlationId": context.correlation_id},
    }


@router.get("/payments/{payment_id}")
async def get_payment(payment_id: str, request: Request) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    record = await db.fetch_one("SELECT * FROM payments WHERE id = :id", {"id": payment_id})
    if not record:
        raise NotFoundError("Payment", "PAYMENT_NOT_FOUND")
    return {"data": _serialize_payment(record)}


@router.get("/payments")
async def list_payments(request: Request, limit: int = 20, offset: int = 0) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    limit = max(1, min(100, limit))
    rows = await db.fetch_all(
        "SELECT * FROM payments ORDER BY created_at DESC LIMIT :limit OFFSET :offset",
        {"limit": limit, "offset": max(0, offset)},
    )
    total = await db.fetch_one("SELECT count(*) AS total FROM payments")
    return {
        "data": [_serialize_payment(row) for row in rows],
        "meta": {"pagination": {"limit": limit, "offset": offset, "total": int(total["total"]) if total else 0}},
    }


@router.post("/payments/{payment_id}/refund")
async def refund_payment(payment_id: str, payload: RefundRequest, request: Request) -> dict[str, Any]:
    """Compensating action for a confirmed payment.

    Idempotent: refunding an already-refunded payment returns the existing
    refund instead of creating a second one. This is what makes the saga
    compensation retry-safe.
    """
    context = get_context(request)
    db = request.app.state.orbit["db"]
    logger = request.app.state.orbit["logger"]

    payment = await db.fetch_one("SELECT * FROM payments WHERE id = :id", {"id": payment_id})
    if not payment:
        raise NotFoundError("Payment", "PAYMENT_NOT_FOUND")

    existing = await db.fetch_one(
        "SELECT * FROM refunds WHERE payment_id = :payment_id ORDER BY created_at LIMIT 1",
        {"payment_id": payment_id},
    )
    if existing:
        return {
            "data": _serialize_refund(existing),
            "meta": {"idempotentReplay": True, "requestId": context.request_id},
        }

    if payment["status"] != "CONFIRMED":
        # Compensating a rejected payment is a no-op, not an error: the money
        # was never captured, so there is nothing to reverse.
        return {
            "data": {"paymentId": payment_id, "status": "NOT_REQUIRED", "reason": "payment was never confirmed"},
            "meta": {"requestId": context.request_id},
        }

    refund_id = uuid.uuid4()
    now = datetime.now(UTC)
    try:
        async with db.session() as session:
            await session.execute(
                text(
                    """
                    INSERT INTO refunds (id, payment_id, amount_cents, reason, status, correlation_id, created_at)
                    VALUES (:id, :payment_id, :amount, :reason, 'SUCCEEDED', :correlation_id, :now)
                    """
                ),
                {
                    "id": str(refund_id),
                    "payment_id": payment_id,
                    "amount": payment["amount_cents"],
                    "reason": payload.reason,
                    "correlation_id": payload.correlation_id or context.correlation_id,
                    "now": now,
                },
            )
            await session.execute(
                text("UPDATE payments SET status = 'REFUNDED', updated_at = :now WHERE id = :id"),
                {"id": payment_id, "now": now},
            )
    except IntegrityError:
        existing = await db.fetch_one(
            "SELECT * FROM refunds WHERE payment_id = :payment_id", {"payment_id": payment_id}
        )
        if existing:
            return {"data": _serialize_refund(existing), "meta": {"idempotentReplay": True}}

    logger.info(
        "payment refunded",
        extra={"extra_fields": {"payment_id": payment_id, "refund_id": str(refund_id)}},
    )
    return {
        "data": {
            "refundId": str(refund_id),
            "paymentId": payment_id,
            "amountCents": int(payment["amount_cents"]),
            "status": "SUCCEEDED",
            "reason": payload.reason,
        },
        "meta": {"requestId": context.request_id},
    }


@router.post("/internal/v1/payment/compensate")
async def compensate(request: Request) -> dict[str, Any]:
    """Generic compensation endpoint used by the saga coordinator."""
    body = await request.json()
    raw_payload = body.get("payload")
    payload: dict[str, Any] = raw_payload if isinstance(raw_payload, dict) else {}
    nested = payload.get("data")
    entity: dict[str, Any] = nested if isinstance(nested, dict) else payload
    payment_id = entity.get("paymentId") or entity.get("payment_id")
    if not payment_id:
        raise ValidationError("paymentId is required for payment compensation")
    return await refund_payment(
        str(payment_id),
        RefundRequest(reason=body.get("operation", "saga-compensation"), correlation_id=body.get("correlationId")),
        request,
    )


@router.get("/internal/v1/payment/stats")
async def stats(request: Request) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    rows = await db.fetch_all("SELECT status, count(*) AS count FROM payments GROUP BY status")
    return {"data": {row["status"]: int(row["count"]) for row in rows}}


def _serialize_payment(record: Any) -> dict[str, Any]:
    if not record:
        return {}
    return {
        "paymentId": str(record["id"]),
        "orderId": record["order_id"],
        "amountCents": int(record["amount_cents"]),
        "currency": record["currency"],
        "method": record["method"],
        "status": record["status"],
        "failureCode": record["failure_code"],
        "customerEmail": record["customer_email"],
        "correlationId": record["correlation_id"],
        "createdAt": _iso(record["created_at"]),
        "updatedAt": _iso(record["updated_at"]),
    }


def _serialize_refund(record: Any) -> dict[str, Any]:
    return {
        "refundId": str(record["id"]),
        "paymentId": str(record["payment_id"]),
        "amountCents": int(record["amount_cents"]),
        "status": record["status"],
        "reason": record["reason"],
        "createdAt": _iso(record["created_at"]),
    }


__all__ = ["Decimal", "router"]
