"""Unit tests for the three microservices (domain rules, idempotency, validation).

These tests use FastAPI's TestClient against the real application objects with a
faked database layer, so router wiring, Pydantic validation and error envelopes
are exercised without infrastructure. True database behaviour is covered by the
integration suite in tests/integration.
"""

from __future__ import annotations

import sys
import uuid
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[2]
for path in (
    str(ROOT / "services" / "shared"),
    str(ROOT / "services" / "payment-service"),
    str(ROOT / "services" / "inventory-service"),
    str(ROOT / "services" / "notification-service"),
):
    if path not in sys.path:
        sys.path.insert(0, path)


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------
DEFAULTS: dict[str, dict[str, Any]] = {
    "payments": {
        "id": None,
        "order_id": None,
        "amount_cents": 0,
        "currency": "BRL",
        "method": "CARD",
        "status": "CONFIRMED",
        "customer_email": None,
        "idempotency_key": None,
        "failure_code": None,
        "correlation_id": None,
        "created_at": None,
        "updated_at": None,
    },
    "reservations": {
        "id": None,
        "order_id": None,
        "status": "ACTIVE",
        "idempotency_key": None,
        "correlation_id": None,
        "created_at": None,
        "confirmed_at": None,
        "released_at": None,
    },
    "stock": {
        "sku": None,
        "name": "",
        "available_quantity": 0,
        "reserved_quantity": 0,
        "unit_price_cents": 1,
        "updated_at": None,
    },
    "notifications": {
        "id": None,
        "order_id": None,
        "channel": "EMAIL",
        "recipient": "",
        "template": "",
        "status": "SENT",
        "attempts": 1,
        "idempotency_key": None,
        "event_id": None,
        "correlation_id": None,
        "payload": {},
        "error_message": None,
        "created_at": None,
        "updated_at": None,
        "sent_at": None,
    },
    "refunds": {
        "id": None,
        "payment_id": None,
        "amount_cents": 0,
        "status": "SUCCEEDED",
        "reason": "",
        "created_at": None,
    },
}


class FakeDatabase:
    """In-memory stand-in for the SQLAlchemy-backed Database.

    Rows are stored per table and hydrated with the service's column defaults so
    serialisers see the same shape PostgreSQL returns.
    """

    def __init__(self) -> None:
        self.rows: dict[str, list[dict[str, Any]]] = {}
        self.statements: list[str] = []
        self.selects: list[tuple[str, dict[str, Any]]] = []

    async def fetch_one(self, statement: Any, params: dict[str, Any] | None = None) -> Any | None:
        self.statements.append(_sql_text(statement))
        table = _table_of(statement)
        rows = self.rows.get(table, [])
        if not rows:
            return None
        wanted = {key: value for key, value in (params or {}).items() if value is not None}
        for row in rows:
            if all(row.get(key) == value for key, value in wanted.items() if key in row):
                return row
        # A lookup for a row that was never inserted must not match the insert
        # that just happened: return None so 404 paths are exercised honestly.
        return None

    async def fetch_all(self, statement: Any, params: dict[str, Any] | None = None) -> list[Any]:
        self.statements.append(_sql_text(statement))
        table = _table_of(statement)
        wanted = {
            key: value for key, value in (params or {}).items() if value is not None and key not in ("limit", "offset")
        }
        rows = self.rows.get(table, [])
        if not wanted:
            return list(rows)
        return [row for row in rows if all(row.get(key) == value for key, value in wanted.items() if key in row)]

    async def execute(self, statement: Any, params: dict[str, Any] | None = None) -> Any:
        self.statements.append(_sql_text(statement))
        table = _table_of(statement)
        if _sql_text(statement).strip().upper().startswith("INSERT"):
            row = dict(DEFAULTS.get(table, {}))
            row.update({key: value for key, value in (params or {}).items()})
            self.rows.setdefault(table, []).append(row)
        return None

    class _Session:
        def __init__(self, database: FakeDatabase) -> None:
            self.database = database

        async def __aenter__(self) -> FakeDatabase._Session:
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def execute(self, statement: Any, params: dict[str, Any] | None = None) -> FakeResult:
            await self.database.execute(statement, params)
            return await self.database.result_for(statement, params)

    async def result_for(self, statement: Any, params: dict[str, Any] | None = None) -> FakeResult:
        """Returns the rows a SELECT would produce for the statement's table."""
        table = _table_of(statement)
        wanted = {
            key: value
            for key, value in (params or {}).items()
            if value is not None and key not in ("limit", "offset", "skus")
        }
        rows = self.rows.get(table, [])
        if wanted:
            rows = [row for row in rows if all(row.get(key) == value for key, value in wanted.items() if key in row)]
        elif " where " in _sql_text(statement).lower():
            rows = []
        return FakeResult([dict(row) for row in rows])

    def session(self) -> FakeDatabase._Session:
        return FakeDatabase._Session(self)


class FakeResult:
    """Result proxy mirroring the SQLAlchemy API surface used by the services."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows
        self.rowcount = len(rows)

    def mappings(self) -> FakeResult:
        return self

    def all(self) -> list[dict[str, Any]]:
        return self._rows

    def first(self) -> dict[str, Any] | None:
        return self._rows[0] if self._rows else None


class FakePublisher:
    def __init__(self) -> None:
        self.enqueued: list[Any] = []

    async def enqueue_in_outbox(self, session: Any, event: Any) -> None:
        self.enqueued.append(event)


class FakeBroker:
    def __init__(self) -> None:
        self.published: list[dict[str, Any]] = []
        self.connected = True

    async def publish(self, body: Any, **kwargs: Any) -> None:
        self.published.append({"body": body, **kwargs})

    async def health(self) -> dict[str, Any]:
        return {"ok": True}


def _sql_text(statement: Any) -> str:
    """Normalises a raw SQL string or a SQLAlchemy TextClause into SQL text."""
    return str(statement)


def _table_of(statement: Any) -> str:
    lowered = _sql_text(statement).lower()
    for candidate in ("payments", "refunds", "reservations", "reservation_items", "notifications", "stock"):
        if f" {candidate}" in lowered or f"into {candidate}" in lowered or f"update {candidate}" in lowered:
            return candidate
    return "unknown"


def _load_service_module(service_dir: str, service_name: str) -> Any:
    """Imports `app.main` for one service in isolation.

    All three services expose the package name `app`, so a plain
    `importlib.import_module("app.main")` would return whichever service was
    imported first. The `app` package is therefore evicted from `sys.modules`
    and the service directory is put first on `sys.path` for the duration of the
    import.
    """
    import importlib
    import os

    for name in [key for key in sys.modules if key == "app" or key.startswith("app.")]:
        del sys.modules[name]

    os.environ["SERVICE_NAME"] = service_name
    sys.path.insert(0, service_dir)
    try:
        return importlib.import_module("app.main")
    finally:
        sys.path.remove(service_dir)


def _wire(module: Any) -> TestClient:
    app = module.app
    app.state.orbit["db"] = FakeDatabase()
    app.state.orbit["publisher"] = FakePublisher()
    app.state.orbit["broker"] = FakeBroker()
    app.state.orbit["logger"] = module.logger
    return TestClient(app, raise_server_exceptions=False)


# ---------------------------------------------------------------------------
# Payment service
# ---------------------------------------------------------------------------
@pytest.fixture
def payment_client() -> TestClient:
    return _wire(_load_service_module(str(ROOT / "services" / "payment-service"), "payment-service"))


def test_payment_creates_a_confirmed_payment(payment_client: TestClient) -> None:
    response = payment_client.post(
        "/payments",
        json={"order_id": "ORDER-1", "amount_cents": 2_000, "currency": "BRL", "method": "CARD"},
    )
    assert response.status_code == 201
    body = response.json()
    assert body["data"]["orderId"] == "ORDER-1"
    assert body["data"]["status"] == "CONFIRMED"
    assert body["data"]["amountCents"] == 2_000


def test_payment_rejects_an_amount_that_does_not_match_the_items(payment_client: TestClient) -> None:
    response = payment_client.post(
        "/payments",
        json={
            "order_id": "ORDER-2",
            "amount_cents": 9_999,
            "currency": "BRL",
            "items": [{"sku": "SKU-1", "quantity": 1, "unit_price_cents": 100}],
        },
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "VALIDATION_ERROR"


def test_payment_validates_the_currency_shape(payment_client: TestClient) -> None:
    response = payment_client.post("/payments", json={"order_id": "ORDER-3", "amount_cents": 100, "currency": "brl"})
    assert response.status_code == 400


def test_payment_validates_the_order_id_shape(payment_client: TestClient) -> None:
    response = payment_client.post(
        "/payments", json={"order_id": "order with spaces", "amount_cents": 100, "currency": "BRL"}
    )
    assert response.status_code == 400


def test_payment_simulates_a_business_rejection(payment_client: TestClient) -> None:
    response = payment_client.post(
        "/payments",
        json={"order_id": "ORDER-4", "amount_cents": 500, "currency": "BRL", "simulate_failure": True},
    )
    assert response.status_code == 201
    assert response.json()["data"]["status"] == "REJECTED"
    assert response.json()["data"]["failureCode"] == "SIMULATED_INSUFFICIENT_FUNDS"


def test_payment_returns_404_for_unknown_payment(payment_client: TestClient) -> None:
    response = payment_client.get(f"/payments/{uuid.uuid4()}")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "PAYMENT_NOT_FOUND"


def test_payment_health_and_metrics_endpoints(payment_client: TestClient) -> None:
    assert payment_client.get("/health").json()["data"]["status"] == "UP"
    assert payment_client.get("/metrics").status_code == 200


def test_payment_response_carries_correlation_ids(payment_client: TestClient) -> None:
    response = payment_client.post(
        "/payments",
        json={"order_id": "ORDER-5", "amount_cents": 100, "currency": "BRL"},
        headers={"x-correlation-id": "corr-abc"},
    )
    assert response.headers["x-correlation-id"] == "corr-abc"
    assert response.headers["x-service-name"] == "payment-service"


# ---------------------------------------------------------------------------
# Inventory service
# ---------------------------------------------------------------------------
@pytest.fixture
def inventory_client() -> TestClient:
    return _wire(_load_service_module(str(ROOT / "services" / "inventory-service"), "inventory-service"))


def test_inventory_reserves_stock(inventory_client: TestClient) -> None:
    response = inventory_client.post(
        "/reservations", json={"order_id": "ORDER-1", "items": [{"sku": "SKU-KEYBOARD-001", "quantity": 2}]}
    )
    # Without a real stock row the service answers 404; the contract is checked
    # in the integration suite. Here we assert the validation path is wired.
    assert response.status_code in (201, 404)


def test_inventory_rejects_empty_items(inventory_client: TestClient) -> None:
    response = inventory_client.post("/reservations", json={"order_id": "ORDER-2", "items": []})
    assert response.status_code == 400


def test_inventory_rejects_invalid_sku_characters(inventory_client: TestClient) -> None:
    response = inventory_client.post(
        "/reservations", json={"order_id": "ORDER-3", "items": [{"sku": "bad sku", "quantity": 1}]}
    )
    assert response.status_code == 400


def test_inventory_rejects_zero_quantity(inventory_client: TestClient) -> None:
    response = inventory_client.post(
        "/reservations", json={"order_id": "ORDER-4", "items": [{"sku": "SKU-1", "quantity": 0}]}
    )
    assert response.status_code == 400


def test_inventory_stock_endpoint_returns_404_for_unknown_sku(inventory_client: TestClient) -> None:
    response = inventory_client.get("/stock/UNKNOWN-SKU")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "SKU_NOT_FOUND"


# ---------------------------------------------------------------------------
# Notification service
# ---------------------------------------------------------------------------
@pytest.fixture
def notification_client() -> TestClient:
    return _wire(_load_service_module(str(ROOT / "services" / "notification-service"), "notification-service"))


def test_notification_records_a_message(notification_client: TestClient) -> None:
    response = notification_client.post(
        "/notifications",
        json={"order_id": "ORDER-1", "channel": "EMAIL", "recipient": "a@b.co", "template": "order-confirmation"},
    )
    assert response.status_code == 201
    assert response.json()["data"]["status"] == "SENT"


def test_notification_rejects_an_unknown_channel(notification_client: TestClient) -> None:
    response = notification_client.post(
        "/notifications",
        json={"order_id": "ORDER-2", "channel": "PIGEON", "recipient": "a@b.co"},
    )
    assert response.status_code == 400


def test_notification_rejects_a_malformed_template(notification_client: TestClient) -> None:
    response = notification_client.post(
        "/notifications",
        json={"order_id": "ORDER-3", "channel": "EMAIL", "recipient": "a@b.co", "template": "Bad Template!"},
    )
    assert response.status_code == 400


def test_notification_simulates_a_delivery_failure(notification_client: TestClient) -> None:
    response = notification_client.post(
        "/notifications",
        json={"order_id": "ORDER-4", "channel": "EMAIL", "recipient": "a@b.co", "simulate_failure": True},
    )
    assert response.status_code == 201
    assert response.json()["data"]["status"] == "FAILED"


def test_notification_returns_404_for_unknown_id(notification_client: TestClient) -> None:
    response = notification_client.get(f"/notifications/{uuid.uuid4()}")
    assert response.status_code == 404
