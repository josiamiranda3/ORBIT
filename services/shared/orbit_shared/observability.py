"""OpenTelemetry wiring for the Python services.

Tracing is opt-in (`OTEL_ENABLED`) so that local runs and unit tests do not need
a collector. When enabled, HTTPX and FastAPI are instrumented and W3C Trace
Context is propagated through the `traceparent` header — including between
services that communicate over RabbitMQ, where the header is copied manually by
the messaging layer (see docs/OBSERVABILITY.md for the limitation).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover
    from fastapi import FastAPI

    from orbit_shared.config import BaseServiceSettings


def setup_tracing(settings: BaseServiceSettings) -> Any | None:  # pragma: no cover - needs a collector
    """Initialises the OTLP/HTTP exporter and global tracer provider."""
    from opentelemetry import trace
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    resource = Resource.create(
        {
            "service.name": settings.service_name,
            "service.version": settings.service_version,
            "service.namespace": settings.otel_service_namespace,
            "service.instance.id": settings.instance_id,
            "deployment.environment.name": settings.environment,
        }
    )
    provider = TracerProvider(resource=resource)
    exporter = OTLPSpanExporter(endpoint=f"{settings.otel_endpoint.rstrip('/')}/v1/traces")
    provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    return provider


def instrument_fastapi(app: FastAPI, service_name: str) -> None:  # pragma: no cover - needs a collector
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

    FastAPIInstrumentor.instrument_app(app, excluded_urls="health,ready,metrics")
    HTTPXClientInstrumentor().instrument()
