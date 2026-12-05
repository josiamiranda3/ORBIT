"""Unit tests for the shared ORBIT runtime (config, security, events, errors)."""

from __future__ import annotations

import json
import time

import pytest

from orbit_shared.app import _now_iso
from orbit_shared.config import BaseServiceSettings
from orbit_shared.errors import (
    AuthenticationError,
    AuthorizationError,
    ConflictError,
    DependencyUnavailableError,
    NotFoundError,
    ValidationError,
)
from orbit_shared.events import (
    EVENT_TYPES,
    EventEnvelope,
    routing_key_for,
    validate_envelope_payload,
)
from orbit_shared.logging import (
    REDACT_KEYS,
    _redact,
    configure_logging,
    get_logger,
    request_context,
    set_request_context,
)
from orbit_shared.security import ServiceAuthenticator, TokenValidator


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------
def test_error_hierarchy_carries_codes_and_statuses() -> None:
    assert ValidationError("bad").status_code == 400
    assert ValidationError("bad").code == "VALIDATION_ERROR"
    assert AuthenticationError().status_code == 401
    assert AuthorizationError().status_code == 403
    assert NotFoundError("Thing").status_code == 404
    assert ConflictError("clash").status_code == 409
    assert DependencyUnavailableError("redis").status_code == 503
    assert DependencyUnavailableError("redis").retryable is True


def test_error_serialisation_is_stable() -> None:
    error = ValidationError("invalid", details={"field": "sku"})
    payload = error.to_dict()
    assert payload["code"] == "VALIDATION_ERROR"
    assert payload["message"] == "invalid"
    assert payload["details"] == {"field": "sku"}
    assert "details" not in ValidationError("plain").to_dict()


def test_authentication_error_advertises_bearer_scheme() -> None:
    assert AuthenticationError().headers["WWW-Authenticate"] == "Bearer"


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
def test_settings_load_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SERVICE_NAME", "payment-service")
    monkeypatch.setenv("JWT_SECRET", "x" * 40)
    monkeypatch.setenv("SERVICE_AUTH_SECRET", "y" * 40)
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@localhost:5432/db")

    settings = BaseServiceSettings()  # type: ignore[call-arg]
    assert settings.service_name == "payment-service"
    assert settings.is_production is False
    assert settings.database_pool_size == 10


def test_settings_reject_missing_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SERVICE_NAME", "svc")
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@localhost/db")
    monkeypatch.delenv("JWT_SECRET", raising=False)
    # `_env_file=None` disables the repository `.env` so the test measures the
    # validation rule rather than whatever the developer has on disk.
    with pytest.raises(Exception):
        BaseServiceSettings(_env_file=None)  # type: ignore[call-arg]


def test_log_level_is_normalised(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SERVICE_NAME", "svc")
    monkeypatch.setenv("JWT_SECRET", "x" * 40)
    monkeypatch.setenv("SERVICE_AUTH_SECRET", "y" * 40)
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@localhost/db")
    monkeypatch.setenv("LOG_LEVEL", "debug")
    assert BaseServiceSettings().log_level == "DEBUG"  # type: ignore[call-arg]


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
def test_redaction_removes_secrets() -> None:
    payload = {
        "password": "hunter2",
        "nested": {"token": "abc", "safe": "value"},
        "list": [{"api_key": "k"}],
        "message": "authorization: Bearer abc123",
    }
    redacted = _redact(payload)
    assert redacted["password"] == "[REDACTED]"
    assert redacted["nested"]["token"] == "[REDACTED]"
    assert redacted["nested"]["safe"] == "value"
    assert redacted["list"][0]["api_key"] == "[REDACTED]"
    assert "abc123" not in redacted["message"]


def test_redaction_covers_every_documented_key() -> None:
    for key in REDACT_KEYS:
        assert _redact({key: "secret"})[key] == "[REDACTED]"


def test_request_context_is_isolated() -> None:
    set_request_context(request_id="r-1", correlation_id="c-1", trace_id="t-1", operation="GET /x")
    context = request_context()
    assert context == {"request_id": "r-1", "correlation_id": "c-1", "trace_id": "t-1", "operation": "GET /x"}


def test_structured_logger_emits_json(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("test-service", "instance-1", "INFO")
    logger = get_logger(__name__)
    logger.info("hello", extra={"extra_fields": {"order_id": "ORDER-1"}})
    captured = capsys.readouterr().out.strip().splitlines()[-1]
    record = json.loads(captured)
    assert record["service"] == "test-service"
    assert record["instance_id"] == "instance-1"
    assert record["message"] == "hello"
    assert record["order_id"] == "ORDER-1"
    assert record["level"] == "info"


# ---------------------------------------------------------------------------
# Production secret guard
# ---------------------------------------------------------------------------
def test_production_refuses_a_committed_development_secret() -> None:
    """A deployed service must not sign tokens with a value published in the repo."""
    import pytest

    from orbit_shared.config import BaseServiceSettings

    with pytest.raises(ValueError, match="jwt_secret"):
        BaseServiceSettings(
            service_name="x",
            environment="production",
            database_url="postgresql+asyncpg://u@h/d",
            jwt_secret="change-me-dev-only-jwt-secret-0000000000000000",
            service_auth_secret="a" * 40,
        )


def test_production_accepts_a_real_secret() -> None:
    from orbit_shared.config import BaseServiceSettings

    settings = BaseServiceSettings(
        service_name="x",
        environment="production",
        database_url="postgresql+asyncpg://u@h/d",
        jwt_secret="a-real-production-secret-value-0000000000",
        service_auth_secret="b" * 40,
    )
    assert settings.is_production is True


def test_development_allows_the_committed_secret() -> None:
    from orbit_shared.config import BaseServiceSettings

    settings = BaseServiceSettings(
        service_name="x",
        database_url="postgresql+asyncpg://u@h/d",
        jwt_secret="change-me-dev-only-jwt-secret-0000000000000000",
        service_auth_secret="b" * 40,
    )
    assert settings.is_production is False


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------
def test_metrics_use_the_platform_metric_names() -> None:
    """The Python services must export the same metric names as the Node side so
    one Grafana dashboard can query the whole platform."""
    from prometheus_client import generate_latest

    from orbit_shared import metrics

    # prometheus_client strips the `_total` suffix from Counter._name, so the
    # assertion is made against the rendered exposition instead.
    rendered = generate_latest().decode("utf-8")
    for expected in (
        "rabbitmq_messages_consumed_total",
        "rabbitmq_messages_published_total",
        "rabbitmq_redeliveries_total",
        "rabbitmq_dead_lettered_total",
        "outbox_pending_events",
        "outbox_dispatched_total",
        "service_request_errors_total",
    ):
        assert expected in rendered, f"{expected} is not exported"

    # The label names are what the dashboard queries group by.
    assert metrics.RABBITMQ_MESSAGES_CONSUMED._labelnames == ("queue", "outcome")
    assert metrics.OUTBOX_PENDING._labelnames == ("producer",)


def test_metric_labels_are_bounded() -> None:
    """No unbounded identifier may become a label: cardinality blow-ups are how
    a metrics endpoint takes down Prometheus."""
    from orbit_shared import metrics

    forbidden = {
        "request_id",
        "correlation_id",
        "trace_id",
        "event_id",
        "message_id",
        "execution_id",
        "saga_id",
        "instance",
    }
    for metric in (
        metrics.RABBITMQ_MESSAGES_CONSUMED,
        metrics.RABBITMQ_MESSAGES_PUBLISHED,
        metrics.RABBITMQ_REDELIVERIES,
        metrics.RABBITMQ_DEAD_LETTERED,
        metrics.OUTBOX_PENDING,
        metrics.OUTBOX_DISPATCHED,
        metrics.SERVICE_REQUEST_ERRORS,
        metrics.SERVICE_HEALTH_STATUS,
    ):
        labels = set(metric._labelnames)
        assert not (labels & forbidden), f"{metric._name} uses an unbounded label: {labels & forbidden}"


def test_metric_construction_is_idempotent() -> None:
    """Re-importing the module must not raise a duplicate-collector error."""
    import importlib

    from orbit_shared import metrics

    reloaded = importlib.reload(metrics)
    assert reloaded.RABBITMQ_MESSAGES_CONSUMED is metrics.RABBITMQ_MESSAGES_CONSUMED


def test_now_iso_is_utc() -> None:
    assert _now_iso().endswith("+00:00")


# ---------------------------------------------------------------------------
# Security
# ---------------------------------------------------------------------------
@pytest.fixture
def authenticator() -> ServiceAuthenticator:
    return ServiceAuthenticator("k" * 40, max_skew_seconds=60)


def test_service_auth_round_trip(authenticator: ServiceAuthenticator) -> None:
    header = authenticator.sign_request("inventory-service", method="POST", path="/reservations", body='{"a":1}')
    assert (
        authenticator.verify_request(header, method="POST", path="/reservations", body='{"a":1}') == "inventory-service"
    )


def test_service_auth_rejects_tampered_body(authenticator: ServiceAuthenticator) -> None:
    header = authenticator.sign_request("svc", method="POST", path="/x", body="original")
    with pytest.raises(AuthenticationError):
        authenticator.verify_request(header, method="POST", path="/x", body="tampered")


def test_service_auth_rejects_tampered_path(authenticator: ServiceAuthenticator) -> None:
    header = authenticator.sign_request("svc", method="GET", path="/allowed")
    with pytest.raises(AuthenticationError):
        authenticator.verify_request(header, method="GET", path="/admin")


def test_service_auth_rejects_clock_skew(authenticator: ServiceAuthenticator) -> None:
    header = authenticator.sign_request("svc", method="GET", path="/x")
    future = int(time.time() * 1000) + 5 * 60 * 1000
    with pytest.raises(AuthenticationError) as excinfo:
        authenticator.verify_request(header, method="GET", path="/x", now_ms=future)
    assert excinfo.value.code == "SERVICE_AUTH_EXPIRED"


def test_service_auth_rejects_replay(authenticator: ServiceAuthenticator) -> None:
    header = authenticator.sign_request("replay-svc", method="GET", path="/x")
    authenticator.verify_request(header, method="GET", path="/x")
    with pytest.raises(AuthenticationError) as excinfo:
        authenticator.verify_request(header, method="GET", path="/x")
    assert excinfo.value.code == "SERVICE_AUTH_REPLAY"


def test_service_auth_rejects_malformed_header(authenticator: ServiceAuthenticator) -> None:
    with pytest.raises(AuthenticationError):
        authenticator.verify_request("bad-header", method="GET", path="/x")
    with pytest.raises(AuthenticationError):
        authenticator.verify_request(None, method="GET", path="/x")


def test_service_auth_rejects_wrong_secret() -> None:
    signer = ServiceAuthenticator("a" * 40)
    verifier = ServiceAuthenticator("b" * 40)
    header = signer.sign_request("svc", method="GET", path="/x")
    with pytest.raises(AuthenticationError):
        verifier.verify_request(header, method="GET", path="/x")


def test_token_validator_accepts_valid_token() -> None:
    import jwt

    token = jwt.encode(
        {
            "sub": "user-1",
            "role": "OPERATOR",
            "typ": "user",
            "scopes": ["workflows:execute"],
            "ver": 2,
            "iat": int(time.time()),
            "exp": int(time.time()) + 300,
            "iss": "orbit",
            "aud": "orbit-api",
        },
        "z" * 40,
        algorithm="HS256",
    )
    validator = TokenValidator("z" * 40, "orbit", "orbit-api")
    claims = validator.validate(token)
    assert claims.subject == "user-1"
    assert claims.role == "OPERATOR"
    assert claims.token_version == 2


def test_token_validator_rejects_expired_token() -> None:
    import jwt

    token = jwt.encode(
        {
            "sub": "user-1",
            "role": "VIEWER",
            "typ": "user",
            "iat": int(time.time()) - 1_000,
            "exp": int(time.time()) - 500,
            "iss": "orbit",
            "aud": "orbit-api",
        },
        "z" * 40,
        algorithm="HS256",
    )
    validator = TokenValidator("z" * 40, "orbit", "orbit-api")
    with pytest.raises(AuthenticationError) as excinfo:
        validator.validate(token)
    assert excinfo.value.code == "TOKEN_EXPIRED"


def test_token_validator_rejects_wrong_audience() -> None:
    import jwt

    token = jwt.encode(
        {
            "sub": "user-1",
            "role": "VIEWER",
            "typ": "user",
            "iat": int(time.time()),
            "exp": int(time.time()) + 300,
            "iss": "orbit",
            "aud": "other-api",
        },
        "z" * 40,
        algorithm="HS256",
    )
    with pytest.raises(AuthenticationError):
        TokenValidator("z" * 40, "orbit", "orbit-api").validate(token)


# ---------------------------------------------------------------------------
# Events
# ---------------------------------------------------------------------------
def test_event_envelope_round_trip() -> None:
    event = EventEnvelope.create(
        "PaymentProcessed",
        {"paymentId": "p", "orderId": "o", "amountCents": 1, "currency": "BRL", "status": "CONFIRMED"},
        correlation_id="corr-1",
        producer="payment-service",
    )
    event.validate()
    restored = EventEnvelope.from_dict(event.to_dict())
    assert restored == event


def test_event_envelope_rejects_unknown_type() -> None:
    event = EventEnvelope(
        event_id="e",
        event_type="NotAnEvent",  # type: ignore[arg-type]
        event_version=1,
        occurred_at="2024-01-01T00:00:00Z",
        correlation_id="c",
        causation_id=None,
        producer="p",
        payload={},
    )
    with pytest.raises(ValueError):
        event.validate()


def test_event_envelope_requires_correlation_id() -> None:
    event = EventEnvelope(
        event_id="e",
        event_type="WorkflowStarted",
        event_version=1,
        occurred_at="2024-01-01T00:00:00Z",
        correlation_id="",
        causation_id=None,
        producer="p",
        payload={},
    )
    with pytest.raises(ValueError):
        event.validate()


def test_routing_keys_are_versioned() -> None:
    assert routing_key_for("PaymentProcessed") == "payment.processed.v1"
    assert routing_key_for("PaymentProcessed", 2) == "payment.processed.v2"
    assert routing_key_for("WorkflowCompleted") == "workflow.completed.v1"


def test_all_documented_event_types_are_routable() -> None:
    for event_type in EVENT_TYPES:
        assert routing_key_for(event_type).endswith(".v1")


def test_payload_validation_accepts_a_valid_payment_event() -> None:
    event = EventEnvelope.create(
        "PaymentProcessed",
        {
            "paymentId": "11111111-1111-1111-1111-111111111111",
            "orderId": "o",
            "amountCents": 10,
            "currency": "BRL",
            "status": "CONFIRMED",
        },
        correlation_id="c",
        producer="p",
    )
    assert validate_envelope_payload(event) == []


def test_payload_validation_reports_missing_fields() -> None:
    event = EventEnvelope.create("PaymentProcessed", {"orderId": "o"}, correlation_id="c", producer="p")
    errors = validate_envelope_payload(event)
    assert any("paymentId" in error for error in errors)
