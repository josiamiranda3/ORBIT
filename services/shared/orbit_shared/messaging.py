"""RabbitMQ plumbing for the Python services (aio-pika).

Implements the same delivery contract as the Node broker:
- durable topic exchanges, durable queues, persistent messages;
- publisher confirms (a publish returns only after the broker persisted it);
- manual consumer acknowledgement with bounded retries and a dead-letter queue;
- idempotent consumers backed by the `processed_messages` table.

At-least-once is the only delivery guarantee claimed. Consumers must be
idempotent; `IdempotencyStore.claim()` is the enforcement point.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from aio_pika.abc import AbstractChannel, AbstractExchange, AbstractIncomingMessage, AbstractRobustConnection

from orbit_shared.errors import DependencyUnavailableError
from orbit_shared.logging import get_logger
from orbit_shared.metrics import (
    RABBITMQ_DEAD_LETTERED,
    RABBITMQ_MESSAGES_CONSUMED,
    RABBITMQ_MESSAGES_PUBLISHED,
    RABBITMQ_REDELIVERIES,
)

logger = get_logger(__name__)

EVENTS_EXCHANGE = "orbit.events"
EVENTS_DLX = "orbit.events.dlx"
COMMANDS_EXCHANGE = "orbit.commands"
COMMANDS_DLX = "orbit.commands.dlx"
AUDIT_EXCHANGE = "orbit.audit"

Handler = Callable[[dict[str, Any], int], Awaitable[None]]


@dataclass(frozen=True)
class QueueSpec:
    name: str
    exchange: str
    routing_key: str
    dead_letter_exchange: str
    dead_letter_queue: str
    max_retries: int = 3


class Broker:
    """Owns the AMQP connection and the publishing channel."""

    def __init__(
        self,
        url: str,
        *,
        service_name: str,
        connect_retries: int = 5,
        prefetch: int = 10,
    ) -> None:
        self._url = url
        self._service_name = service_name
        self._connect_retries = connect_retries
        self._prefetch = prefetch
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None
        self._exchanges: dict[str, AbstractExchange] = {}
        self._consumers: list[tuple[AbstractChannel, str]] = []
        self._publish_lock = asyncio.Lock()

    @property
    def connected(self) -> bool:
        return self._channel is not None and not self._channel.is_closed

    async def connect(self) -> None:
        if self.connected:
            return
        last_error: Exception | None = None
        for attempt in range(1, self._connect_retries + 1):
            try:
                self._connection = await aio_pika.connect_robust(
                    self._url,
                    client_properties={"connection_name": f"{self._service_name}"},
                    heartbeat=30,
                )
                self._channel = await self._connection.channel(publisher_confirms=True)
                await self._channel.set_qos(prefetch_count=self._prefetch)
                await self._declare_topology()
                logger.info("connected to RabbitMQ")
                return
            except Exception as exc:
                last_error = exc
                if attempt < self._connect_retries:
                    await asyncio.sleep(min(2**attempt * 0.25, 4.0))
        raise DependencyUnavailableError("rabbitmq", str(last_error))

    async def _declare_topology(self) -> None:
        channel = self._require_channel()
        for name in (EVENTS_EXCHANGE, COMMANDS_EXCHANGE, AUDIT_EXCHANGE, EVENTS_DLX, COMMANDS_DLX):
            exchange = await channel.declare_exchange(name, ExchangeType.TOPIC, durable=True)
            self._exchanges[name] = exchange

    def _require_channel(self) -> AbstractChannel:
        if self._channel is None or self._channel.is_closed:
            raise DependencyUnavailableError("rabbitmq", "channel is not open")
        return self._channel

    async def publish(
        self,
        body: Mapping[str, Any],
        *,
        exchange: str,
        routing_key: str,
        message_id: str | None = None,
        correlation_id: str | None = None,
        causation_id: str | None = None,
        headers: Mapping[str, Any] | None = None,
    ) -> None:
        if not self.connected:
            await self.connect()
        channel = self._require_channel()
        exchange_obj = self._exchanges.get(exchange)
        if exchange_obj is None:
            exchange_obj = await channel.declare_exchange(exchange, ExchangeType.TOPIC, durable=True)
            self._exchanges[exchange] = exchange_obj

        merged_headers: dict[str, Any] = dict(headers or {})
        if correlation_id:
            merged_headers.setdefault("x-correlation-id", correlation_id)
        if causation_id:
            merged_headers.setdefault("x-causation-id", causation_id)
        merged_headers.setdefault(
            "x-published-at", __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat()
        )

        message = Message(
            body=json.dumps(body, default=str).encode("utf-8"),
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            message_id=message_id or str(uuid.uuid4()),
            correlation_id=correlation_id,
            timestamp=__import__("datetime").datetime.now(__import__("datetime").timezone.utc),
            headers=merged_headers,
        )

        async with self._publish_lock:
            # aio-pika with publisher_confirms=True waits for the broker ACK.
            try:
                await exchange_obj.publish(message, routing_key=routing_key)
            except Exception:
                RABBITMQ_MESSAGES_PUBLISHED.labels(exchange=exchange, routing_key=routing_key, outcome="failure").inc()
                raise
            RABBITMQ_MESSAGES_PUBLISHED.labels(exchange=exchange, routing_key=routing_key, outcome="success").inc()

    async def declare_queue(self, spec: QueueSpec) -> None:
        channel = self._require_channel()
        await self._declare_work_queue(channel, spec)

    async def consume(self, spec: QueueSpec, handler: Handler, *, idempotency: IdempotencyStore | None = None) -> None:
        channel = await self._connection.channel(publisher_confirms=True)  # type: ignore[union-attr]
        await channel.set_qos(prefetch_count=self._prefetch)
        # The queue must be (re)declared with EXACTLY the same arguments as in
        # `declare_queue`; AMQP rejects a redeclaration with different
        # arguments (PRECONDITION_FAILED), so both paths share this helper.
        await self._declare_work_queue(channel, spec)
        queue = await channel.get_queue(spec.name, ensure=False)
        consumer_tag = await queue.consume(self._make_callback(handler, channel, spec, idempotency), no_ack=False)
        self._consumers.append((channel, consumer_tag))
        logger.info("consumer started", extra={"extra_fields": {"queue": spec.name}})

    async def _declare_work_queue(self, channel: AbstractChannel, spec: QueueSpec) -> None:
        await channel.declare_exchange(spec.dead_letter_exchange, ExchangeType.TOPIC, durable=True)
        dlq = await channel.declare_queue(spec.dead_letter_queue, durable=True)
        await dlq.bind(spec.dead_letter_exchange, routing_key=spec.dead_letter_queue)
        queue = await channel.declare_queue(
            spec.name,
            durable=True,
            arguments={
                "x-dead-letter-exchange": spec.dead_letter_exchange,
                "x-dead-letter-routing-key": spec.dead_letter_queue,
            },
        )
        await queue.bind(spec.exchange, routing_key=spec.routing_key)

    def _make_callback(
        self,
        handler: Handler,
        channel: AbstractChannel,
        spec: QueueSpec,
        idempotency: IdempotencyStore | None,
    ) -> Callable[[AbstractIncomingMessage], Awaitable[None]]:
        async def _callback(message: AbstractIncomingMessage) -> None:
            raw_retry = (message.headers or {}).get("x-retry-count", 0)
            retry_count = int(raw_retry) if isinstance(raw_retry, int | str) else 0
            try:
                payload = json.loads(message.body.decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError):
                logger.error(
                    "malformed message dead-lettered",
                    extra={"extra_fields": {"queue": spec.name, "message_id": message.message_id}},
                )
                RABBITMQ_MESSAGES_CONSUMED.labels(queue=spec.name, outcome="malformed").inc()
                RABBITMQ_DEAD_LETTERED.labels(queue=spec.name).inc()
                await message.nack(requeue=False)
                return

            message_id = message.message_id or str(uuid.uuid4())
            try:
                if idempotency is not None and not await idempotency.claim(spec.name, message_id, payload):
                    logger.info(
                        "duplicate message ignored",
                        extra={"extra_fields": {"queue": spec.name, "message_id": message_id}},
                    )
                    RABBITMQ_MESSAGES_CONSUMED.labels(queue=spec.name, outcome="duplicate").inc()
                    await message.ack()
                    return

                await handler(payload, retry_count)
                RABBITMQ_MESSAGES_CONSUMED.labels(queue=spec.name, outcome="success").inc()
                await message.ack()
            except Exception as exc:
                logger.warning(
                    "consumer handler failed",
                    extra={
                        "extra_fields": {
                            "queue": spec.name,
                            "message_id": message_id,
                            "retry_count": retry_count,
                            "error": str(exc)[:300],
                        }
                    },
                )
                if retry_count < spec.max_retries:
                    headers = dict(message.headers or {})
                    headers["x-retry-count"] = retry_count + 1
                    # Republish through the DLX so the attempt is durable and
                    # the original can be acked without losing the message.
                    dlx = self._exchanges.get(spec.dead_letter_exchange)
                    if dlx is None:
                        dlx = await channel.declare_exchange(
                            spec.dead_letter_exchange, ExchangeType.TOPIC, durable=True
                        )
                        self._exchanges[spec.dead_letter_exchange] = dlx
                    await dlx.publish(
                        Message(
                            body=message.body,
                            content_type="application/json",
                            delivery_mode=DeliveryMode.PERSISTENT,
                            message_id=message_id,
                            correlation_id=message.correlation_id,
                            headers=headers,
                        ),
                        routing_key=spec.dead_letter_queue,
                    )
                    RABBITMQ_MESSAGES_CONSUMED.labels(queue=spec.name, outcome="retried").inc()
                    RABBITMQ_REDELIVERIES.labels(queue=spec.name).inc()
                    await message.ack()
                else:
                    RABBITMQ_MESSAGES_CONSUMED.labels(queue=spec.name, outcome="dead_lettered").inc()
                    RABBITMQ_DEAD_LETTERED.labels(queue=spec.name).inc()
                    await message.nack(requeue=False)

        return _callback

    async def queue_depth(self, queue_name: str) -> int:
        try:
            channel = await self._connection.channel() if self._connection else None
            if channel is None:
                return 0
            queue = await channel.declare_queue(queue_name, durable=True, passive=True)
            declared = await queue.declare()
            await channel.close()
            return int(declared.message_count or 0)
        except Exception:
            return 0

    async def health(self) -> dict[str, Any]:
        return {"ok": self.connected and self._connection is not None and not self._connection.is_closed}

    async def close(self) -> None:
        for channel, tag in self._consumers:
            try:
                await channel.cancel(tag)  # type: ignore[attr-defined]
            except Exception:
                pass
        self._consumers.clear()
        if self._channel is not None and not self._channel.is_closed:
            await self._channel.close()
        if self._connection is not None and not self._connection.is_closed:
            await self._connection.close()
        self._channel = None
        self._connection = None


class IdempotencyStore:
    """Deduplicates consumed messages using the `processed_messages` ledger.

    `claim()` inserts the (consumer, message_id) pair and returns False when the
    pair already exists, which makes the consumer idempotent under at-least-once
    delivery. The insert is the concurrency guard: two instances racing on the
    same message produce exactly one winner because of the unique index.
    """

    def __init__(self, database: Any, *, ttl_days: int = 7) -> None:
        self._database = database
        self._ttl_days = ttl_days

    async def claim(self, consumer: str, message_id: str, payload: Mapping[str, Any] | None = None) -> bool:
        from sqlalchemy import text
        from sqlalchemy.exc import IntegrityError

        event_type = ""
        correlation_id = None
        if payload:
            event_type = str(payload.get("eventType", ""))
            correlation_id = payload.get("correlationId")

        try:
            async with self._database.session() as session:
                await session.execute(
                    text(
                        """
                        INSERT INTO processed_messages (consumer, message_id, event_type, correlation_id, expires_at)
                        VALUES (:consumer, :message_id, :event_type, :correlation_id, now() + make_interval(days => :ttl))
                        """
                    ),
                    {
                        "consumer": consumer,
                        "message_id": message_id,
                        "event_type": event_type,
                        "correlation_id": correlation_id,
                        "ttl": self._ttl_days,
                    },
                )
            return True
        except IntegrityError:
            return False

    async def purge_expired(self) -> int:
        from sqlalchemy import text

        async with self._database.session() as session:
            result = await session.execute(text("DELETE FROM processed_messages WHERE expires_at < now()"))
            return int(result.rowcount or 0)


class Consumer:
    """Convenience wrapper bundling a queue spec, its handler and dedup store."""

    def __init__(
        self,
        broker: Broker,
        spec: QueueSpec,
        handler: Handler,
        *,
        database: Any | None = None,
    ) -> None:
        self.broker = broker
        self.spec = spec
        self.handler = handler
        self.idempotency = IdempotencyStore(database) if database is not None else None

    async def start(self) -> None:
        await self.broker.declare_queue(self.spec)
        await self.broker.consume(self.spec, self.handler, idempotency=self.idempotency)
