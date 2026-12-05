"""Structured JSON logging with request-scoped context.

Implementado com a biblioteca padrão (`logging` + um formatter JSON) em vez de
`structlog`/`loguru`: fewer dependencies to audit, and the required fields are
exactly the ones mandated by docs/OBSERVABILITY.md.

Context propagation uses `contextvars`, which is async-safe and follows the
request through `await` boundaries without threading state through every call.
"""

from __future__ import annotations

import contextvars
import json
import logging
import re
import sys
import time
from collections.abc import MutableMapping
from typing import Any

REDACT_KEYS = frozenset(
    {
        "password",
        "new_password",
        "current_password",
        "token",
        "access_token",
        "refresh_token",
        "api_key",
        "apikey",
        "secret",
        "authorization",
        "x-api-key",
        "x-service-auth",
        "jwt_secret",
        "service_auth_secret",
    }
)

_SENSITIVE_PATTERNS = (
    # `Authorization: Bearer <token>` and any `key=value` / `key: value` form.
    # The whole value (including a `Bearer`/`Basic` scheme) is replaced, because
    # leaving the scheme behind still leaks the credential shape and length.
    re.compile(
        r"(?i)\b(authorization|api[-_]?key|token|secret|password)\b\s*[:=]\s*(?:bearer|basic|digest)?\s*[^\s,;\"']+"
    ),
)

# Contextual identifiers propagated to every log record.
_request_id: contextvars.ContextVar[str | None] = contextvars.ContextVar("request_id", default=None)
_correlation_id: contextvars.ContextVar[str | None] = contextvars.ContextVar("correlation_id", default=None)
_trace_id: contextvars.ContextVar[str | None] = contextvars.ContextVar("trace_id", default=None)
_operation: contextvars.ContextVar[str | None] = contextvars.ContextVar("operation", default=None)


def set_request_context(
    *,
    request_id: str | None = None,
    correlation_id: str | None = None,
    trace_id: str | None = None,
    operation: str | None = None,
) -> None:
    if request_id is not None:
        _request_id.set(request_id)
    if correlation_id is not None:
        _correlation_id.set(correlation_id)
    if trace_id is not None:
        _trace_id.set(trace_id)
    if operation is not None:
        _operation.set(operation)


def request_context() -> dict[str, str | None]:
    return {
        "request_id": _request_id.get(),
        "correlation_id": _correlation_id.get(),
        "trace_id": _trace_id.get(),
        "operation": _operation.get(),
    }


def _redact(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: ("[REDACTED]" if key.lower() in REDACT_KEYS else _redact(item)) for key, item in value.items()}
    if isinstance(value, list):
        return [_redact(item) for item in value]
    if isinstance(value, str):
        redacted = value
        for pattern in _SENSITIVE_PATTERNS:
            redacted = pattern.sub(r"\1=[REDACTED]", redacted)
        return redacted
    return value


class JsonFormatter(logging.Formatter):
    """Renders every record as one JSON object with the mandated fields."""

    def __init__(self, service_name: str, instance_id: str) -> None:
        super().__init__()
        self.service_name = service_name
        self.instance_id = instance_id

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z",
            "level": record.levelname.lower(),
            "service": self.service_name,
            "instance_id": self.instance_id,
            "logger": record.name,
            "message": record.getMessage(),
        }

        payload.update({key: value for key, value in request_context().items() if value is not None})

        extra = getattr(record, "extra_fields", None)
        if isinstance(extra, dict):
            payload.update(_redact(extra))

        if record.exc_info:
            payload["error"] = {
                "type": record.exc_info[0].__name__ if record.exc_info[0] else "Exception",
                "message": str(record.exc_info[1]),
            }
            payload["error"]["stack"] = self.formatException(record.exc_info)

        for reserved in ("args", "msg", "exc_info", "exc_text", "stack_info"):
            payload.pop(reserved, None)

        return json.dumps(payload, default=str, ensure_ascii=False)


def configure_logging(service_name: str, instance_id: str, level: str = "INFO") -> None:
    root = logging.getLogger()
    for handler in list(root.handlers):
        root.removeHandler(handler)

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service_name, instance_id))
    root.addHandler(handler)
    root.setLevel(level.upper())

    # Third-party loggers stay at WARNING so structured records keep their shape.
    for noisy in ("uvicorn.access", "uvicorn.error", "aio_pika", "aiormq", "sqlalchemy.engine"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)


class ContextLogger(logging.LoggerAdapter):
    """LoggerAdapter carrying structured `extra_fields` per call."""

    def process(self, msg: Any, kwargs: MutableMapping[str, Any]) -> tuple[Any, MutableMapping[str, Any]]:
        extra = kwargs.setdefault("extra", {})
        merged = {**(self.extra or {}), **(extra.get("extra_fields") or {})}
        extra["extra_fields"] = merged
        return msg, kwargs


def get_logger(name: str, **fields: Any) -> ContextLogger:
    return ContextLogger(logging.getLogger(name), {"extra_fields": fields})
