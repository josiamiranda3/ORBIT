"""Inventory Service — owns stock reservations and its own database."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text

from orbit_shared.deps import get_context
from orbit_shared.errors import ConflictError, NotFoundError, ValidationError
from orbit_shared.events import EventEnvelope

router = APIRouter()


class ReserveItem(BaseModel):
    sku: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._-]+$")
    quantity: int = Field(ge=1, le=10_000)


class ReserveRequest(BaseModel):
    order_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._:-]+$")
    items: list[ReserveItem] = Field(min_length=1, max_length=50)
    correlation_id: str | None = Field(default=None, max_length=128)
    ttl_seconds: int = Field(default=900, ge=30, le=86_400)


class ConfirmRequest(BaseModel):
    reservation_id: str | None = None
    correlation_id: str | None = Field(default=None, max_length=128)


class ReleaseRequest(BaseModel):
    reason: str = Field(default="saga-compensation", max_length=128)
    correlation_id: str | None = Field(default=None, max_length=128)


class StockUpsert(BaseModel):
    sku: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._-]+$")
    name: str = Field(min_length=1, max_length=128)
    available_quantity: int = Field(ge=0, le=1_000_000)
    unit_price_cents: int = Field(ge=1, le=100_000_000)


# ---------------------------------------------------------------------------
# Reservations
# ---------------------------------------------------------------------------
@router.post("/reservations", status_code=status.HTTP_201_CREATED)
async def reserve(payload: ReserveRequest, request: Request) -> dict[str, Any]:
    """Reserves stock for an order.

    Concurrency control:
      * `SELECT ... FOR UPDATE` locks the stock rows in a deterministic (SKU)
        order, which prevents both lost updates and deadlocks between two
        concurrent reservations that touch the same SKUs in different orders.
      * The unique index on (order_id, status='ACTIVE') guarantees a single
        active reservation per order even if two requests race past the check.
    """
    context = get_context(request)
    db = request.app.state.orbit["db"]
    logger = request.app.state.orbit["logger"]

    idempotency_key = request.headers.get("idempotency-key")
    if idempotency_key:
        existing = await db.fetch_one(
            "SELECT * FROM reservations WHERE idempotency_key = :key",
            {"key": idempotency_key},
        )
        if existing:
            items = await _reservation_items(db, existing["id"])
            return {
                "data": _serialize_reservation(existing, items),
                "meta": {"idempotentReplay": True, "requestId": context.request_id},
            }

    now = datetime.now(UTC)
    reservation_id = uuid.uuid4()

    async with db.session() as session:
        # Deterministic lock order avoids deadlocks under concurrency.
        skus = sorted({item.sku for item in payload.items})
        result = await session.execute(
            text(
                """
                SELECT sku, available_quantity, reserved_quantity, name, unit_price_cents
                FROM stock
                WHERE sku = ANY(:skus)
                ORDER BY sku
                FOR UPDATE
                """
            ),
            {"skus": skus},
        )
        stock_rows = {row["sku"]: row for row in result.mappings().all()}

        requested: dict[str, int] = {}
        for item in payload.items:
            requested[item.sku] = requested.get(item.sku, 0) + item.quantity

        missing = [sku for sku in requested if sku not in stock_rows]
        if missing:
            raise NotFoundError(f"Unknown SKU(s): {', '.join(missing)}", "SKU_NOT_FOUND")

        insufficient = [
            {"sku": sku, "requested": quantity, "available": int(stock_rows[sku]["available_quantity"])}
            for sku, quantity in requested.items()
            if int(stock_rows[sku]["available_quantity"]) < quantity
        ]
        if insufficient:
            raise ConflictError(
                "Insufficient stock for one or more items",
                "INSUFFICIENT_STOCK",
                details={"items": insufficient},
            )

        await session.execute(
            text(
                """
                INSERT INTO reservations
                    (id, order_id, status, idempotency_key, correlation_id, expires_at, created_at, updated_at)
                VALUES (:id, :order_id, 'ACTIVE', :idempotency_key, :correlation_id, :expires_at, :now, :now)
                """
            ),
            {
                "id": str(reservation_id),
                "order_id": payload.order_id,
                "idempotency_key": idempotency_key,
                "correlation_id": payload.correlation_id or context.correlation_id,
                "expires_at": now.timestamp() + payload.ttl_seconds,
                "now": now,
            },
        )

        for sku, quantity in sorted(requested.items()):
            row = stock_rows[sku]
            await session.execute(
                text(
                    """
                    UPDATE stock
                    SET available_quantity = available_quantity - :quantity,
                        reserved_quantity = reserved_quantity + :quantity,
                        updated_at = now()
                    WHERE sku = :sku
                    """
                ),
                {"quantity": quantity, "sku": sku},
            )
            await session.execute(
                text(
                    """
                    INSERT INTO reservation_items
                        (id, reservation_id, sku, quantity, unit_price_cents)
                    VALUES (:id, :reservation_id, :sku, :quantity, :unit_price)
                    """
                ),
                {
                    "id": str(uuid.uuid4()),
                    "reservation_id": str(reservation_id),
                    "sku": sku,
                    "quantity": quantity,
                    "unit_price": int(row["unit_price_cents"]),
                },
            )

        event = EventEnvelope.create(
            "InventoryReserved",
            {
                "reservationId": str(reservation_id),
                "orderId": payload.order_id,
                "sku": ",".join(sorted(requested)),
                "quantity": sum(requested.values()),
                "status": "RESERVED",
            },
            correlation_id=payload.correlation_id or context.correlation_id,
            producer="inventory-service",
        )
        await request.app.state.orbit["publisher"].enqueue_in_outbox(session, event)

    logger.info(
        "stock reserved",
        extra={
            "extra_fields": {
                "reservation_id": str(reservation_id),
                "order_id": payload.order_id,
                "skus": list(requested.keys()),
            }
        },
    )

    record = await db.fetch_one("SELECT * FROM reservations WHERE id = :id", {"id": str(reservation_id)})
    items = await _reservation_items(db, str(reservation_id))
    return {
        "data": _serialize_reservation(record, items),
        "meta": {"requestId": context.request_id, "correlationId": context.correlation_id},
    }


@router.post("/reservations/{reservation_id}/confirm")
async def confirm(reservation_id: str, payload: ConfirmRequest, request: Request) -> dict[str, Any]:
    """Promotes an ACTIVE reservation to CONFIRMED (stock leaves the warehouse)."""
    context = get_context(request)
    db = request.app.state.orbit["db"]

    async with db.session() as session:
        result = await session.execute(
            text("SELECT * FROM reservations WHERE id = :id FOR UPDATE"),
            {"id": reservation_id},
        )
        reservation = result.mappings().first()
        if not reservation:
            raise NotFoundError("Reservation", "RESERVATION_NOT_FOUND")

        if reservation["status"] == "CONFIRMED":
            items = await _reservation_items(db, reservation_id)
            return {"data": _serialize_reservation(reservation, items), "meta": {"idempotentReplay": True}}

        if reservation["status"] != "ACTIVE":
            raise ConflictError(
                f"Reservation in state {reservation['status']} cannot be confirmed",
                "RESERVATION_NOT_CONFIRMABLE",
                details={"status": reservation["status"]},
            )

        await session.execute(
            text(
                "UPDATE reservations SET status = 'CONFIRMED', confirmed_at = now(), updated_at = now() WHERE id = :id"
            ),
            {"id": reservation_id},
        )
        items = (
            (
                await session.execute(
                    text("SELECT sku, quantity FROM reservation_items WHERE reservation_id = :id"),
                    {"id": reservation_id},
                )
            )
            .mappings()
            .all()
        )
        for item in items:
            # Move from "reserved" to "consumed": available was already debited.
            await session.execute(
                text(
                    "UPDATE stock SET reserved_quantity = reserved_quantity - :quantity, updated_at = now() WHERE sku = :sku"
                ),
                {"quantity": item["quantity"], "sku": item["sku"]},
            )

        event = EventEnvelope.create(
            "InventoryConfirmed",
            {
                "reservationId": reservation_id,
                "orderId": reservation["order_id"],
                "sku": ",".join(sorted({item["sku"] for item in items})),
                "quantity": sum(int(item["quantity"]) for item in items),
                "status": "CONFIRMED",
            },
            correlation_id=payload.correlation_id or context.correlation_id,
            producer="inventory-service",
        )
        await request.app.state.orbit["publisher"].enqueue_in_outbox(session, event)

    record = await db.fetch_one("SELECT * FROM reservations WHERE id = :id", {"id": reservation_id})
    items = await _reservation_items(db, reservation_id)
    return {"data": _serialize_reservation(record, items), "meta": {"requestId": context.request_id}}


@router.post("/reservations/{reservation_id}/release")
async def release(reservation_id: str, payload: ReleaseRequest, request: Request) -> dict[str, Any]:
    """Compensating action: returns reserved stock to availability.

    Idempotent: releasing an already-released reservation returns success
    without touching stock again, which is what makes saga compensation safe to
    retry after a timeout.
    """
    context = get_context(request)
    db = request.app.state.orbit["db"]
    logger = request.app.state.orbit["logger"]

    async with db.session() as session:
        result = await session.execute(
            text("SELECT * FROM reservations WHERE id = :id FOR UPDATE"),
            {"id": reservation_id},
        )
        reservation = result.mappings().first()
        if not reservation:
            raise NotFoundError("Reservation", "RESERVATION_NOT_FOUND")

        if reservation["status"] == "RELEASED":
            items = await _reservation_items(db, reservation_id)
            return {
                "data": _serialize_reservation(reservation, items),
                "meta": {"idempotentReplay": True, "requestId": context.request_id},
            }

        if reservation["status"] == "CONFIRMED":
            # Compensating a confirmed reservation restores the stock as well;
            # the business meaning ("undo the sale") is the same operation.
            logger.warning(
                "releasing a confirmed reservation",
                extra={"extra_fields": {"reservation_id": reservation_id}},
            )

        items = (
            (
                await session.execute(
                    text("SELECT sku, quantity FROM reservation_items WHERE reservation_id = :id"),
                    {"id": reservation_id},
                )
            )
            .mappings()
            .all()
        )

        for item in items:
            await session.execute(
                text(
                    """
                    UPDATE stock
                    SET available_quantity = available_quantity + :quantity,
                        reserved_quantity = CASE
                            WHEN :was_active THEN GREATEST(reserved_quantity - :quantity, 0)
                            ELSE reserved_quantity
                        END,
                        updated_at = now()
                    WHERE sku = :sku
                    """
                ),
                {
                    "quantity": item["quantity"],
                    "sku": item["sku"],
                    "was_active": reservation["status"] == "ACTIVE",
                },
            )

        await session.execute(
            text("UPDATE reservations SET status = 'RELEASED', released_at = now(), updated_at = now() WHERE id = :id"),
            {"id": reservation_id},
        )

        event = EventEnvelope.create(
            "InventoryReleased",
            {
                "reservationId": reservation_id,
                "orderId": reservation["order_id"],
                "sku": ",".join(sorted({item["sku"] for item in items})) or "unknown",
                "quantity": sum(int(item["quantity"]) for item in items) or 1,
                "status": "RELEASED",
            },
            correlation_id=payload.correlation_id or context.correlation_id,
            producer="inventory-service",
        )
        await request.app.state.orbit["publisher"].enqueue_in_outbox(session, event)

    logger.info(
        "stock released",
        extra={"extra_fields": {"reservation_id": reservation_id, "reason": payload.reason}},
    )
    record = await db.fetch_one("SELECT * FROM reservations WHERE id = :id", {"id": reservation_id})
    items = await _reservation_items(db, reservation_id)
    return {"data": _serialize_reservation(record, items), "meta": {"requestId": context.request_id}}


@router.get("/reservations/{reservation_id}")
async def get_reservation(reservation_id: str, request: Request) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    record = await db.fetch_one("SELECT * FROM reservations WHERE id = :id", {"id": reservation_id})
    if not record:
        raise NotFoundError("Reservation", "RESERVATION_NOT_FOUND")
    return {"data": _serialize_reservation(record, await _reservation_items(db, reservation_id))}


@router.get("/reservations")
async def list_reservations(
    request: Request, order_id: str | None = None, limit: int = 20, offset: int = 0
) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    limit = max(1, min(100, limit))
    if order_id:
        rows = await db.fetch_all(
            "SELECT * FROM reservations WHERE order_id = :order_id ORDER BY created_at DESC LIMIT :limit OFFSET :offset",
            {"order_id": order_id, "limit": limit, "offset": max(0, offset)},
        )
    else:
        rows = await db.fetch_all(
            "SELECT * FROM reservations ORDER BY created_at DESC LIMIT :limit OFFSET :offset",
            {"limit": limit, "offset": max(0, offset)},
        )
    return {"data": [_serialize_reservation(row, []) for row in rows]}


# ---------------------------------------------------------------------------
# Stock administration
# ---------------------------------------------------------------------------
@router.get("/stock")
async def list_stock(request: Request) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    rows = await db.fetch_all("SELECT * FROM stock ORDER BY sku")
    return {"data": [_serialize_stock(row) for row in rows]}


@router.get("/stock/{sku}")
async def get_stock(sku: str, request: Request) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    row = await db.fetch_one("SELECT * FROM stock WHERE sku = :sku", {"sku": sku})
    if not row:
        raise NotFoundError("SKU", "SKU_NOT_FOUND")
    return {"data": _serialize_stock(row)}


@router.put("/stock/{sku}")
async def upsert_stock(sku: str, payload: StockUpsert, request: Request) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    if sku != payload.sku:
        raise ValidationError("SKU in path and body must match")
    await db.execute(
        """
        INSERT INTO stock (sku, name, available_quantity, reserved_quantity, unit_price_cents, updated_at)
        VALUES (:sku, :name, :available, 0, :price, now())
        ON CONFLICT (sku) DO UPDATE
          SET name = EXCLUDED.name,
              available_quantity = EXCLUDED.available_quantity,
              unit_price_cents = EXCLUDED.unit_price_cents,
              updated_at = now()
        """,
        {"sku": sku, "name": payload.name, "available": payload.available_quantity, "price": payload.unit_price_cents},
    )
    row = await db.fetch_one("SELECT * FROM stock WHERE sku = :sku", {"sku": sku})
    return {"data": _serialize_stock(row)}


@router.post("/internal/v1/inventory/compensate")
async def compensate(request: Request) -> dict[str, Any]:
    """Generic compensation endpoint used by the saga coordinator."""
    body = await request.json()
    raw_payload = body.get("payload")
    payload: dict[str, Any] = raw_payload if isinstance(raw_payload, dict) else {}
    # The orchestrator forwards the full forward-response envelope, so the
    # reservation id may be nested under data.
    nested = payload.get("data")
    entity: dict[str, Any] = nested if isinstance(nested, dict) else payload
    reservation_id = entity.get("reservationId") or entity.get("reservation_id")
    if not reservation_id:
        raise ValidationError("reservationId is required for inventory compensation")
    return await release(
        str(reservation_id),
        ReleaseRequest(reason=body.get("operation", "saga-compensation"), correlation_id=body.get("correlationId")),
        request,
    )


@router.get("/internal/v1/inventory/stats")
async def stats(request: Request) -> dict[str, Any]:
    db = request.app.state.orbit["db"]
    rows = await db.fetch_all("SELECT status, count(*) AS count FROM reservations GROUP BY status")
    stock = await db.fetch_one(
        "SELECT COALESCE(sum(available_quantity), 0) AS available, COALESCE(sum(reserved_quantity), 0) AS reserved FROM stock"
    )
    return {
        "data": {
            "reservations": {row["status"]: int(row["count"]) for row in rows},
            "stock": {"available": int(stock["available"]), "reserved": int(stock["reserved"])} if stock else {},
        }
    }


async def _reservation_items(db: Any, reservation_id: str) -> list[dict[str, Any]]:
    rows = await db.fetch_all(
        "SELECT sku, quantity, unit_price_cents FROM reservation_items WHERE reservation_id = :id ORDER BY sku",
        {"id": reservation_id},
    )
    return [
        {"sku": row["sku"], "quantity": int(row["quantity"]), "unitPriceCents": int(row["unit_price_cents"])}
        for row in rows
    ]


def _serialize_reservation(record: Any, items: list[dict[str, Any]]) -> dict[str, Any]:
    if not record:
        return {}
    return {
        "reservationId": str(record["id"]),
        "orderId": record["order_id"],
        "status": record["status"],
        "items": items,
        "correlationId": record["correlation_id"],
        "createdAt": record["created_at"].isoformat() if record["created_at"] else None,
        "confirmedAt": record["confirmed_at"].isoformat() if record["confirmed_at"] else None,
        "releasedAt": record["released_at"].isoformat() if record["released_at"] else None,
    }


def _serialize_stock(record: Any) -> dict[str, Any]:
    if not record:
        return {}
    return {
        "sku": record["sku"],
        "name": record["name"],
        "availableQuantity": int(record["available_quantity"]),
        "reservedQuantity": int(record["reserved_quantity"]),
        "unitPriceCents": int(record["unit_price_cents"]),
        "updatedAt": record["updated_at"].isoformat() if record["updated_at"] else None,
    }
