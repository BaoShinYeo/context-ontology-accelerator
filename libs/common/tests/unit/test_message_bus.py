# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for coa_common.message_bus."""

from __future__ import annotations

import json
import threading
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import boto3
import pika.exceptions
import pytest
from coa_common import message_bus
from coa_common.message_bus import (
    DEAD_LETTER_EXCHANGE,
    EVENTS_EXCHANGE,
    AwsMessageBus,
    MessageBusError,
    RabbitMqMessageBus,
    event_topic,
    get_message_bus,
    queue_name,
)
from moto import mock_aws

pytestmark = pytest.mark.unit


class TestAws:
    @mock_aws
    def test_sqs_publish_and_consume(self) -> None:
        sqs = boto3.client("sqs", region_name="us-east-1")
        url = sqs.create_queue(QueueName="q")["QueueUrl"]
        bus = AwsMessageBus(sqs_client=sqs)
        bus.publish(url, {"a": 1})
        bus.publish(url, "raw")

        stop = threading.Event()
        seen: list[str] = []

        def handle(body: str) -> None:
            seen.append(body)
            if len(seen) == 2:
                stop.set()

        bus.consume(url, handle, stop=stop, wait_s=0)
        assert set(seen) == {'{"a": 1}', "raw"}
        assert "Messages" not in sqs.receive_message(QueueUrl=url, WaitTimeSeconds=0)

    def test_sqs_kwargs(self) -> None:
        sqs = MagicMock()
        AwsMessageBus(sqs_client=sqs).publish("https://sqs/q", "b", delay_s=30, group_id="g")
        sqs.send_message.assert_called_once_with(
            QueueUrl="https://sqs/q", MessageBody="b", DelaySeconds=30, MessageGroupId="g"
        )

    @pytest.mark.parametrize("queue", ["https://sqs/q", "bare-queue-name"])
    def test_sqs_plain_kwargs_unchanged(self, queue: str) -> None:
        sqs = MagicMock()
        AwsMessageBus(sqs_client=sqs).publish(queue, "b")
        sqs.send_message.assert_called_once_with(QueueUrl=queue, MessageBody="b")

    def test_failed_handler_leaves_message(self) -> None:
        sqs = MagicMock()
        stop = threading.Event()
        sqs.receive_message.side_effect = lambda **_: (stop.set(), {"Messages": [{"Body": "x", "ReceiptHandle": "r"}]})[
            1
        ]

        def boom(_: str) -> None:
            raise RuntimeError

        AwsMessageBus(sqs_client=sqs).consume("https://sqs/q", boom, stop=stop, wait_s=0)
        sqs.delete_message.assert_not_called()

    def test_eventbridge_topic(self) -> None:
        events = MagicMock()
        events.put_events.return_value = {"FailedEntryCount": 0}
        AwsMessageBus(events_client=events).publish(event_topic("coa.ontology", "ontology.deployed"), {"n": 1})
        events.put_events.assert_called_once_with(
            Entries=[{"Source": "coa.ontology", "DetailType": "ontology.deployed", "Detail": '{"n": 1}'}]
        )

    def test_eventbridge_failed_entry_raises(self) -> None:
        events = MagicMock()
        events.put_events.return_value = {"FailedEntryCount": 1, "Entries": []}
        with pytest.raises(RuntimeError, match="FailedEntryCount=1"):
            AwsMessageBus(events_client=events).publish("s/d", "{}")

    @pytest.mark.parametrize("target", ["/d", "s/"])
    def test_bad_topic(self, target: str) -> None:
        with pytest.raises(ValueError):
            AwsMessageBus(events_client=MagicMock()).publish(target, "{}")

    def test_topic_rejects_delay(self) -> None:
        with pytest.raises(ValueError):
            AwsMessageBus(events_client=MagicMock()).publish("s/d", "{}", delay_s=1)

    def test_default_factory_is_aws(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("COA_PLATFORM", raising=False)
        assert isinstance(get_message_bus(sqs_client=MagicMock()), AwsMessageBus)


def _rabbit() -> tuple[RabbitMqMessageBus, MagicMock]:
    conn = MagicMock()
    channel = conn.channel.return_value
    channel.is_open = True
    return RabbitMqMessageBus("amqp://x", connect=lambda _url: conn), channel


class TestRabbit:
    def test_queue_name(self) -> None:
        assert queue_name("https://sqs.us-east-1.amazonaws.com/123/coa-scan") == "coa-scan"
        assert queue_name("coa-scan") == "coa-scan"

    def test_publish_declares_durable_queue_with_dlq(self) -> None:
        bus, ch = _rabbit()
        bus.publish("https://sqs/123/scan", {"a": 1})
        bus.publish("scan", "again")

        ch.confirm_delivery.assert_called_once()
        ch.exchange_declare.assert_any_call(DEAD_LETTER_EXCHANGE, exchange_type="direct", durable=True)
        ch.queue_declare.assert_any_call("scan.dlq", durable=True)
        ch.queue_bind.assert_called_once_with("scan.dlq", DEAD_LETTER_EXCHANGE, routing_key="scan")
        ch.queue_declare.assert_any_call(
            "scan",
            durable=True,
            arguments={"x-dead-letter-exchange": DEAD_LETTER_EXCHANGE, "x-dead-letter-routing-key": "scan"},
        )
        assert ch.queue_declare.call_count == 2
        first = ch.basic_publish.call_args_list[0]
        assert first.args == ("", "scan", b'{"a": 1}')
        assert first.kwargs["mandatory"] is True
        assert first.kwargs["properties"].delivery_mode == 2

    def test_delay_uses_ttl_queue(self) -> None:
        bus, ch = _rabbit()
        bus.publish("scan", "m", delay_s=30, group_id="g")
        ch.queue_declare.assert_any_call(
            "scan.delay.30",
            durable=True,
            arguments={"x-message-ttl": 30000, "x-dead-letter-exchange": "", "x-dead-letter-routing-key": "scan"},
        )
        call = ch.basic_publish.call_args
        assert call.args[1] == "scan.delay.30"
        assert call.kwargs["properties"].headers == {"x-group-id": "g"}

    def test_topic_publishes_envelope(self) -> None:
        bus, ch = _rabbit()
        bus.publish(event_topic("coa.ontology", "ontology.deployed"), {"namespace": "n"})
        exchange, key, body = ch.basic_publish.call_args.args
        assert (exchange, key) == (EVENTS_EXCHANGE, "coa.ontology.ontology.deployed")
        assert json.loads(body) == {
            "source": "coa.ontology",
            "detail-type": "ontology.deployed",
            "detail": {"namespace": "n"},
        }

    def test_reconnects_once_then_raises(self) -> None:
        bus, ch = _rabbit()
        ch.basic_publish.side_effect = [pika.exceptions.StreamLostError(), None]
        bus.publish("q", "m")
        assert ch.basic_publish.call_count == 2

        ch.basic_publish.side_effect = pika.exceptions.AMQPConnectionError()
        with pytest.raises(MessageBusError):
            bus.publish("q", "m")

    def test_nack_is_not_retried(self) -> None:
        bus, ch = _rabbit()
        ch.basic_publish.side_effect = pika.exceptions.NackError([])
        with pytest.raises(MessageBusError, match="refused"):
            bus.publish("q", "m")
        assert ch.basic_publish.call_count == 1

    def test_consume_acks_requeues_once_then_dead_letters(self) -> None:
        bus, ch = _rabbit()
        stop = threading.Event()

        def deliveries() -> Any:
            yield SimpleNamespace(delivery_tag=1, redelivered=False), None, b"ok"
            yield SimpleNamespace(delivery_tag=2, redelivered=False), None, b"bad"
            yield SimpleNamespace(delivery_tag=3, redelivered=True), None, b"bad"
            yield None, None, None
            stop.set()
            yield None, None, None

        ch.consume.return_value = deliveries()
        handled: list[str] = []

        def handle(body: str) -> None:
            handled.append(body)
            if body == "bad":
                raise ValueError

        bus.consume("https://sqs/1/jobs", handle, stop=stop)
        assert handled == ["ok", "bad", "bad"]
        ch.basic_ack.assert_called_once_with(1)
        assert [c.kwargs["requeue"] for c in ch.basic_nack.call_args_list] == [True, False]
        ch.consume.assert_called_once_with("jobs", inactivity_timeout=1)

    def test_onprem_factory_singleton(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("COA_PLATFORM", "onprem")
        monkeypatch.setenv("COA_AMQP_URL", "amqp://guest:guest@rabbit:5672/")
        monkeypatch.setattr(message_bus, "_rabbit_bus", None)
        bus = get_message_bus()
        assert isinstance(bus, RabbitMqMessageBus)
        assert get_message_bus() is bus

    def test_onprem_requires_url(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("COA_PLATFORM", "onprem")
        monkeypatch.delenv("COA_AMQP_URL", raising=False)
        monkeypatch.setattr(message_bus, "_rabbit_bus", None)
        with pytest.raises(ValueError, match="COA_AMQP_URL"):
            get_message_bus()
