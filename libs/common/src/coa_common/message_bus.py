# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Message publishing and consuming: SQS + EventBridge, or RabbitMQ.

:func:`get_message_bus` returns the backend for ``COA_PLATFORM``.

A target is either a **queue** or a **topic**:

* queue — any target that is a URL or has no ``/``: the SQS ``QueueUrl`` on
  AWS; on RabbitMQ the queue name (a URL is reduced to its last path segment,
  so the same ``*_QUEUE_URL`` setting can carry a bare name on onprem);
* topic — ``"<source>/<detail-type>"`` from :func:`event_topic`: an EventBridge
  event on the default bus on AWS; on RabbitMQ a persistent message on the
  ``coa.events`` topic exchange with routing key ``<source>.<detail-type>`` and
  an EventBridge-shaped body (``source``, ``detail-type``, ``detail``).

RabbitMQ queues are durable and each has a ``<name>.dlq`` bound through the
``coa.dlx`` dead-letter exchange. ``delay_s`` routes through a
``<name>.delay.<seconds>`` queue whose message TTL dead-letters into the target.
RabbitMQ has no message groups; ``group_id`` travels as the ``x-group-id``
header and ordering holds only with a single consumer.
"""

from __future__ import annotations

import json
import os
import threading
from collections.abc import Callable, Mapping
from importlib import import_module
from typing import Any, Literal, Protocol

import boto3
import structlog

from .aws_config import sync_boto_config
from .config import resolve_region
from .platform import is_onprem

logger = structlog.get_logger(__name__)

AMQP_URL_ENV = "COA_AMQP_URL"
DEAD_LETTER_EXCHANGE = "coa.dlx"
EVENTS_EXCHANGE = "coa.events"

Message = str | Mapping[str, Any]
Handler = Callable[[str], None]


class MessageBusError(RuntimeError):
    """A non-AWS broker failure (connection, channel, refused publish)."""


class MessageBus(Protocol):
    """Publish to queues/topics and consume queues."""

    def publish(
        self, queue_or_topic: str, message: Message, *, delay_s: int | None = None, group_id: str | None = None
    ) -> None:
        """Publish ``message`` (a mapping is JSON-encoded) to a queue or topic."""
        ...

    def consume(self, queue: str, handler: Handler, *, stop: threading.Event | None = None, wait_s: int = 20) -> None:
        """Call ``handler`` with each message body until ``stop`` is set.

        A message is acknowledged when ``handler`` returns and left for redelivery
        (eventually the queue's DLQ) when it raises. ``wait_s`` is the SQS long-poll.
        """
        ...


def event_topic(source: str, detail_type: str) -> str:
    """Topic name for events with ``source`` and ``detail_type``."""
    return f"{source}/{detail_type}"


def _split_topic(topic: str) -> tuple[str, str]:
    source, sep, detail_type = topic.partition("/")
    if not sep or not source or not detail_type:
        raise ValueError(f"Topic {topic!r} is not '<source>/<detail-type>'")
    return source, detail_type


def _is_queue_url(target: str) -> bool:
    return target.startswith(("https://", "http://"))


def _is_topic(target: str) -> bool:
    return "/" in target and not _is_queue_url(target)


def _encode(message: Message) -> str:
    return message if isinstance(message, str) else json.dumps(message, default=str)


class AwsMessageBus:
    """SQS for queue URLs, EventBridge for topics."""

    def __init__(self, *, sqs_client: Any = None, events_client: Any = None, region: str | None = None):
        """Use the given clients when supplied, else create them lazily in ``region``."""
        self._sqs = sqs_client
        self._events = events_client
        self._region = region

    def _client(self, service: Literal["sqs", "events"]) -> Any:
        return boto3.client(service, region_name=self._region or resolve_region(), config=sync_boto_config())

    def publish(
        self, queue_or_topic: str, message: Message, *, delay_s: int | None = None, group_id: str | None = None
    ) -> None:
        """SendMessage to a queue URL, or PutEvents for a topic."""
        body = _encode(message)
        if not _is_topic(queue_or_topic):
            kwargs: dict[str, Any] = {"QueueUrl": queue_or_topic, "MessageBody": body}
            if delay_s is not None:
                kwargs["DelaySeconds"] = delay_s
            if group_id is not None:
                kwargs["MessageGroupId"] = group_id
            if self._sqs is None:
                self._sqs = self._client("sqs")
            self._sqs.send_message(**kwargs)
            return
        if delay_s is not None or group_id is not None:
            raise ValueError("delay_s and group_id apply to queues, not topics")
        source, detail_type = _split_topic(queue_or_topic)
        if self._events is None:
            self._events = self._client("events")
        resp = self._events.put_events(Entries=[{"Source": source, "DetailType": detail_type, "Detail": body}])
        if resp.get("FailedEntryCount", 0):
            raise RuntimeError(
                f"put_events reported FailedEntryCount={resp['FailedEntryCount']}: {resp.get('Entries')}"
            )

    def consume(self, queue: str, handler: Handler, *, stop: threading.Event | None = None, wait_s: int = 20) -> None:
        """Long-poll the queue URL; delete each message ``handler`` accepts."""
        if self._sqs is None:
            self._sqs = self._client("sqs")
        while stop is None or not stop.is_set():
            resp = self._sqs.receive_message(QueueUrl=queue, MaxNumberOfMessages=10, WaitTimeSeconds=wait_s)
            for msg in resp.get("Messages", []):
                try:
                    handler(msg["Body"])
                except Exception:
                    logger.exception("message_handler_failed", queue=queue, message_id=msg.get("MessageId"))
                    continue
                self._sqs.delete_message(QueueUrl=queue, ReceiptHandle=msg["ReceiptHandle"])


def queue_name(target: str) -> str:
    """RabbitMQ queue name for a queue name or SQS-style queue URL."""
    return target.rstrip("/").rsplit("/", 1)[-1] if _is_queue_url(target) else target


class RabbitMqMessageBus:
    """RabbitMQ over one blocking connection, serialized by a lock."""

    def __init__(self, url: str, *, connect: Callable[[str], Any] | None = None):
        """Connect to ``url`` on first use; ``connect`` overrides the connection factory."""
        self._url = url
        self._connect = connect or _pika_connect
        self._lock = threading.Lock()
        self._conn: Any = None
        self._channel: Any = None
        self._declared: set[str] = set()

    @classmethod
    def from_env(cls) -> RabbitMqMessageBus:
        """Build from ``COA_AMQP_URL``."""
        url = os.environ.get(AMQP_URL_ENV, "")
        if not url:
            raise ValueError(f"{AMQP_URL_ENV} must be set when COA_PLATFORM=onprem")
        return cls(url)

    def _open(self) -> Any:
        if self._channel is None or not self._channel.is_open:
            self._conn = self._connect(self._url)
            self._channel = self._conn.channel()
            self._channel.confirm_delivery()
            self._channel.exchange_declare(DEAD_LETTER_EXCHANGE, exchange_type="direct", durable=True)
            self._channel.exchange_declare(EVENTS_EXCHANGE, exchange_type="topic", durable=True)
            self._declared.clear()
        return self._channel

    def _declare(self, channel: Any, name: str) -> None:
        if name not in self._declared:
            _declare_queue(channel, name)
            self._declared.add(name)

    def _declare_delay(self, channel: Any, name: str, delay_s: int) -> str:
        delay_queue = f"{name}.delay.{delay_s}"
        if delay_queue not in self._declared:
            channel.queue_declare(
                delay_queue,
                durable=True,
                arguments={
                    "x-message-ttl": delay_s * 1000,
                    "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": name,
                },
            )
            self._declared.add(delay_queue)
        return delay_queue

    def _with_channel(self, op: Callable[[Any], None]) -> None:
        pika_exc = import_module("pika.exceptions")
        with self._lock:
            for attempt in (1, 2):
                try:
                    op(self._open())
                    return
                except (pika_exc.UnroutableError, pika_exc.NackError) as exc:
                    raise MessageBusError(f"RabbitMQ refused the publish: {type(exc).__name__}") from exc
                except (pika_exc.AMQPConnectionError, pika_exc.AMQPChannelError) as exc:
                    self._channel = None
                    if attempt == 2:
                        raise MessageBusError(f"RabbitMQ operation failed: {type(exc).__name__}") from exc
                    logger.warning("rabbitmq_reconnect", error=type(exc).__name__)

    def publish(
        self, queue_or_topic: str, message: Message, *, delay_s: int | None = None, group_id: str | None = None
    ) -> None:
        """Persistent publish with publisher confirms."""
        pika = import_module("pika")
        body = _encode(message).encode()
        headers = {"x-group-id": group_id} if group_id is not None else None
        props = pika.BasicProperties(delivery_mode=2, content_type="application/json", headers=headers)

        if not _is_topic(queue_or_topic):
            name = queue_name(queue_or_topic)

            def op(channel: Any) -> None:
                self._declare(channel, name)
                routing_key = self._declare_delay(channel, name, delay_s) if delay_s else name
                channel.basic_publish("", routing_key, body, properties=props, mandatory=True)

            self._with_channel(op)
            return

        if delay_s is not None or group_id is not None:
            raise ValueError("delay_s and group_id apply to queues, not topics")
        source, detail_type = _split_topic(queue_or_topic)
        envelope = json.dumps({"source": source, "detail-type": detail_type, "detail": json.loads(body)}).encode()
        self._with_channel(
            lambda channel: channel.basic_publish(
                EVENTS_EXCHANGE, f"{source}.{detail_type}", envelope, properties=props
            )
        )

    def consume(self, queue: str, handler: Handler, *, stop: threading.Event | None = None, wait_s: int = 20) -> None:
        """Ack on success; on failure requeue once, then dead-letter to ``<queue>.dlq``."""
        name = queue_name(queue)
        conn = self._connect(self._url)
        try:
            channel = conn.channel()
            channel.exchange_declare(DEAD_LETTER_EXCHANGE, exchange_type="direct", durable=True)
            _declare_queue(channel, name)
            channel.basic_qos(prefetch_count=1)
            for method, _props, body in channel.consume(name, inactivity_timeout=1):
                if stop is not None and stop.is_set():
                    break
                if method is None:
                    continue
                try:
                    handler(body.decode())
                except Exception:
                    logger.exception("message_handler_failed", queue=name, redelivered=method.redelivered)
                    channel.basic_nack(method.delivery_tag, requeue=not method.redelivered)
                    continue
                channel.basic_ack(method.delivery_tag)
            channel.cancel()
        finally:
            conn.close()


def _declare_queue(channel: Any, name: str) -> None:
    dlq = f"{name}.dlq"
    channel.queue_declare(dlq, durable=True)
    channel.queue_bind(dlq, DEAD_LETTER_EXCHANGE, routing_key=name)
    channel.queue_declare(
        name,
        durable=True,
        arguments={"x-dead-letter-exchange": DEAD_LETTER_EXCHANGE, "x-dead-letter-routing-key": name},
    )


def _pika_connect(url: str) -> Any:
    pika = import_module("pika")
    return pika.BlockingConnection(pika.URLParameters(url))


_rabbit_bus: RabbitMqMessageBus | None = None
_rabbit_lock = threading.Lock()


def get_message_bus(*, sqs_client: Any = None, events_client: Any = None, region: str | None = None) -> MessageBus:
    """Return the message bus for the configured platform.

    The clients and ``region`` apply to AWS only. The RabbitMQ bus is a
    process-wide singleton so its connection is reused.
    """
    if not is_onprem():
        return AwsMessageBus(sqs_client=sqs_client, events_client=events_client, region=region)
    global _rabbit_bus
    with _rabbit_lock:
        if _rabbit_bus is None:
            _rabbit_bus = RabbitMqMessageBus.from_env()
        return _rabbit_bus
