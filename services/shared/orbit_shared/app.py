"""FastAPI application factory shared by the three microservices.

Centralises what must be identical across services (error envelope, request
correlation, security headers, health probes, metrics, graceful shutdown) while
each service supplies its own routers and lifespan hooks.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.cors import CORSMiddleware

from orbit_shared.config import BaseServiceSettings
from orbit_shared.deps import build_context
from orbit_shared.errors import AppError
from orbit_shared.logging import configure_logging, get_logger, set_request_context
from orbit_shared.observability import instrument_fastapi, setup_tracing

REQUEST_COUNT = Counter(
    "orbit_python_http_requests_total",
    "HTTP requests handled by this service",
    ["service", "method", "route", "status"],
)
REQUEST_DURATION = Histogram(
    "orbit_python_http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["service", "method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)

StartupHandler = Callable[[FastAPI, dict[str, Any]], Awaitable[None]]
ShutdownHandler = Callable[[FastAPI, dict[str, Any]], Awaitable[None]]
ReadinessHandler = Callable[[], Awaitable[dict[str, Any]]]


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _client_ip(request: Request) -> str | None:
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else None


class CorrelationMiddleware(BaseHTTPMiddleware):
    """Assigns request/correlation identifiers and echoes them back."""

    def __init__(self, app: Any, service_name: str) -> None:
        super().__init__(app)
        self.service_name = service_name

    async def dispatch(self, request: Request, call_next: Callable[[Request], Any]) -> Response:
        request_id = request.headers.get("x-request-id") or str(uuid.uuid4())
        correlation_id = request.headers.get("x-correlation-id") or request_id
        trace_id = None
        traceparent = request.headers.get("traceparent")
        if traceparent:
            parts = traceparent.split("-")
            if len(parts) >= 4 and len(parts[1]) == 32:
                trace_id = parts[1]

        request.state.request_id = request_id
        request.state.correlation_id = correlation_id
        request.state.client_ip = _client_ip(request)
        set_request_context(
            request_id=request_id,
            correlation_id=correlation_id,
            trace_id=trace_id,
            operation=f"{request.method} {request.url.path}",
        )

        response = await call_next(request)
        response.headers["x-request-id"] = request_id
        response.headers["x-correlation-id"] = correlation_id
        response.headers["x-service-name"] = self.service_name
        return response


def create_service_app(
    *,
    settings: BaseServiceSettings,
    title: str,
    description: str,
    version: str = "1.0.0",
    include_metrics: bool = True,
) -> FastAPI:
    """Builds a FastAPI application with the ORBIT standard envelope.

    Services register their dependencies on `app.state.orbit` during startup.
    """
    configure_logging(settings.service_name, settings.instance_id, settings.log_level)
    logger = get_logger(__name__)

    state: dict[str, Any] = {"settings": settings}
    started_at = time.time()

    if settings.otel_enabled:  # pragma: no cover - requires a collector
        setup_tracing(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        logger.info(
            "service starting",
            extra={"extra_fields": {"port": settings.port, "environment": settings.environment}},
        )
        startup: StartupHandler | None = state.get("startup")
        if startup is not None:
            await startup(app, state)
        logger.info("service ready", extra={"extra_fields": {"port": settings.port}})
        try:
            yield
        finally:
            shutdown: ShutdownHandler | None = state.get("shutdown")
            if shutdown is not None:
                logger.info("service shutting down")
                await shutdown(app, state)

    app = FastAPI(
        title=title,
        description=description,
        version=version,
        lifespan=lifespan,
        docs_url="/docs",
        openapi_url="/openapi.json",
        redoc_url="/redoc",
    )
    app.state.orbit = state

    if settings.otel_enabled:  # pragma: no cover - requires a collector
        instrument_fastapi(app, settings.service_name)

    app.add_middleware(CorrelationMiddleware, service_name=settings.service_name)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"] if not settings.is_production else [],
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=["authorization", "content-type", "x-request-id", "x-correlation-id"],
        allow_credentials=False,
    )

    @app.middleware("http")
    async def _service_auth_middleware(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        """Verifies `X-Service-Auth` whenever a caller presents it.

        A request that *claims* an internal identity must prove it; an invalid or
        replayed signature is rejected with 401 (never silently downgraded to an
        anonymous request). Requests without the header are external traffic and
        are authorized at the gateway.
        """
        header = request.headers.get("x-service-auth")
        if not header:
            return await call_next(request)

        authenticator = getattr(app.state, "service_authenticator", None)
        if authenticator is None:
            return await call_next(request)

        body = await request.body()
        try:
            service_id = authenticator.verify_request(
                header,
                method=request.method,
                path=request.url.path,
                body=body,
            )
        except AppError as exc:
            return JSONResponse(
                status_code=exc.status_code,
                content={
                    "error": exc.to_dict(),
                    "meta": {
                        "requestId": getattr(request.state, "request_id", None),
                        "correlationId": getattr(request.state, "correlation_id", None),
                        "timestamp": _now_iso(),
                    },
                },
            )

        request.state.service_id = service_id
        return await call_next(request)

    @app.middleware("http")
    async def _observability_middleware(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        if request.url.path in ("/health", "/ready", "/metrics"):
            return await call_next(request)
        started = time.perf_counter()
        response = await call_next(request)
        duration = time.perf_counter() - started
        route = request.scope.get("route")
        route_path = getattr(route, "path", request.url.path)
        REQUEST_COUNT.labels(settings.service_name, request.method, route_path, str(response.status_code)).inc()
        REQUEST_DURATION.labels(settings.service_name, request.method, route_path).observe(duration)
        return response

    # Identity resolution: available to every router through `get_context`.
    # The override MUST be registered against the exact function object the
    # routers import, otherwise FastAPI keeps calling the original (which has no
    # database-backed validator bound to it).
    from orbit_shared.deps import get_context as _get_context

    async def _context_dependency(request: Request):
        validator = getattr(app.state, "service_validator", None)
        context = build_context(request, validator)
        request.state.context = context
        return context

    app.dependency_overrides[_get_context] = _context_dependency

    @app.exception_handler(AppError)
    async def _handle_app_error(request: Request, exc: AppError) -> JSONResponse:
        log_fields = {
            "status": exc.status_code,
            "error_code": exc.code,
            "failure_class": exc.failure_class,
            "path": request.url.path,
            "method": request.method,
        }
        if exc.status_code >= 500:
            logger.error("request failed", extra={"extra_fields": log_fields})
        else:
            logger.warning("request rejected", extra={"extra_fields": log_fields})

        return JSONResponse(
            status_code=exc.status_code,
            content={
                "error": exc.to_dict(),
                "meta": {
                    "requestId": getattr(request.state, "request_id", None),
                    "correlationId": getattr(request.state, "correlation_id", None),
                    "timestamp": _now_iso(),
                },
            },
            headers=dict(exc.headers) if exc.headers else None,
        )

    @app.exception_handler(RequestValidationError)
    async def _handle_validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        details = [
            {"field": ".".join(str(part) for part in error["loc"]), "message": error["msg"]} for error in exc.errors()
        ]
        return JSONResponse(
            status_code=400,
            content={
                "error": {
                    "code": "VALIDATION_ERROR",
                    "message": "Request validation failed",
                    "details": details,
                },
                "meta": {
                    "requestId": getattr(request.state, "request_id", None),
                    "correlationId": getattr(request.state, "correlation_id", None),
                    "timestamp": _now_iso(),
                },
            },
        )

    @app.exception_handler(Exception)
    async def _handle_unexpected(request: Request, exc: Exception) -> JSONResponse:
        logger.error(
            "unhandled exception",
            exc_info=exc,
            extra={"extra_fields": {"path": request.url.path, "method": request.method}},
        )
        return JSONResponse(
            status_code=500,
            content={
                "error": {"code": "INTERNAL_ERROR", "message": "Internal server error"},
                "meta": {
                    "requestId": getattr(request.state, "request_id", None),
                    "correlationId": getattr(request.state, "correlation_id", None),
                    "timestamp": _now_iso(),
                },
            },
        )

    @app.get("/health", tags=["system"], include_in_schema=False)
    async def health() -> dict[str, Any]:
        return {
            "data": {
                "status": "UP",
                "service": settings.service_name,
                "instanceId": settings.instance_id,
                "uptimeSeconds": int(time.time() - started_at),
                "timestamp": _now_iso(),
            }
        }

    @app.get("/ready", tags=["system"], include_in_schema=False)
    async def ready() -> JSONResponse:
        checker: ReadinessHandler | None = state.get("readiness")
        if checker is None:
            return JSONResponse(status_code=200, content={"data": {"ready": True, "status": "READY"}})
        report = await checker()
        return JSONResponse(status_code=200 if report.get("ready") else 503, content={"data": report})

    if include_metrics:

        @app.get("/metrics", tags=["system"], include_in_schema=False)
        async def metrics() -> Response:
            return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app
