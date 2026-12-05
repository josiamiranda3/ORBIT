"""Prometheus metrics for the Python services.

These are the *same* metric names and label sets the Node services export, so a
single Grafana dashboard can query the whole platform regardless of runtime.

Cardinality discipline matches the Node side: service names, queue names and
outcome strings are bounded; no request id, execution id or message id is ever a
label.

The `_existing` helpers exist because module-level metric construction runs once
per process, but tests import the module more than once; prometheus_client raises
on a duplicate collector name.
"""

from __future__ import annotations

from prometheus_client import REGISTRY, Counter, Gauge, Histogram


def _existing[MetricT: (Counter, Gauge, Histogram)](name: str, expected: type[MetricT]) -> MetricT | None:
    """Returns an already-registered collector of the expected type, if any."""
    # _names_to_collectors is the documented way to look up a collector by name.
    collector = REGISTRY._names_to_collectors.get(name)
    if collector is None:
        return None
    return collector if isinstance(collector, expected) else None


def _counter(name: str, documentation: str, labels: tuple[str, ...]) -> Counter:
    return _existing(name, Counter) or Counter(name, documentation, labels)


def _gauge(name: str, documentation: str, labels: tuple[str, ...]) -> Gauge:
    return _existing(name, Gauge) or Gauge(name, documentation, labels)


def _histogram(name: str, documentation: str, labels: tuple[str, ...], buckets: tuple[float, ...]) -> Histogram:
    return _existing(name, Histogram) or Histogram(name, documentation, labels, buckets=buckets)


#: Messages consumed from a queue, by outcome. Matches the Node broker metric.
RABBITMQ_MESSAGES_CONSUMED = _counter(
    "rabbitmq_messages_consumed_total",
    "Messages consumed from RabbitMQ",
    ("queue", "outcome"),
)

#: Messages published to an exchange, by routing key and outcome.
RABBITMQ_MESSAGES_PUBLISHED = _counter(
    "rabbitmq_messages_published_total",
    "Messages published to RabbitMQ",
    ("exchange", "routing_key", "outcome"),
)

#: Messages requeued after a failed handler (retry path).
RABBITMQ_REDELIVERIES = _counter(
    "rabbitmq_redeliveries_total",
    "Messages redelivered after a failed handler execution",
    ("queue",),
)

#: Messages that exhausted retries and were dead-lettered.
RABBITMQ_DEAD_LETTERED = _counter(
    "rabbitmq_dead_lettered_total",
    "Messages routed to a dead-letter queue",
    ("queue",),
)

#: Events waiting in this service's transactional outbox.
OUTBOX_PENDING = _gauge(
    "outbox_pending_events",
    "Events pending dispatch in the transactional outbox",
    ("producer",),
)

#: Outbox dispatch outcomes.
OUTBOX_DISPATCHED = _counter(
    "outbox_dispatched_total",
    "Outbox events dispatched, by outcome",
    ("producer", "outcome"),
)

#: Errors raised while calling another service.
SERVICE_REQUEST_ERRORS = _counter(
    "service_request_errors_total",
    "Errors observed when calling another service",
    ("service", "operation", "error_code"),
)

#: Health of a registered instance, by status.
SERVICE_HEALTH_STATUS = _gauge(
    "service_health_status",
    "Health status of a registered instance (1 for the current status label)",
    ("service_name", "instance_id", "status"),
)

#: Dependency availability.
DEPENDENCY_UP = _gauge(
    "dependency_up",
    "Dependency availability (1=up, 0=down)",
    ("dependency", "service"),
)


__all__ = [
    "DEPENDENCY_UP",
    "OUTBOX_DISPATCHED",
    "OUTBOX_PENDING",
    "RABBITMQ_DEAD_LETTERED",
    "RABBITMQ_MESSAGES_CONSUMED",
    "RABBITMQ_MESSAGES_PUBLISHED",
    "RABBITMQ_REDELIVERIES",
    "SERVICE_HEALTH_STATUS",
    "SERVICE_REQUEST_ERRORS",
]
