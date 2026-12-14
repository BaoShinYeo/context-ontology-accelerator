# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Message-bus consumers: the on-prem stand-in for the SQS-triggered Lambdas.

    python -m coa_workflows.consumer --queue coa-dev-sources-db-scan-queue [--queue ...]

Each queue is consumed on its own thread through :class:`coa_common.message_bus.MessageBus`.
A message is wrapped in a one-record SQS event and handed to the Lambda handler
registered for the queue (matched on the queue name's suffix, so the deployment
prefix does not matter). A handler exception nacks the message, which the bus
requeues once and then dead-letters to ``<queue>.dlq``.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib
import signal
import sys
import threading
import time
from collections.abc import Callable
from typing import Any

import structlog

logger = structlog.get_logger(__name__)

LambdaHandler = Callable[[dict[str, Any], Any], Any]

# Queue-name suffix -> "module:function". Longest suffix wins, so DLQs match before their queue.
QUEUE_HANDLERS: dict[str, str] = {
    "sources-db-scan-queue": "coa_workflows.scan_trigger:handler",
    "sources-doc-ingestion-queue": "coa_sources.documents.trigger.index:handler",
    "sources-doc-ingestion-queue.dlq": "coa_sources.documents.ingestion_dlq.index:handler",
    "sources-graph-verify-queue": "coa_sources.database.graph_verify.handler:handler",
    "sources-bulk-review-queue": "coa_sources.database.bulk_review.worker:handler",
    "sources-delete-queue": "coa_sources.api.source_deletion_worker:handler",
}

# Queues whose AWS consumer has no on-prem equivalent yet: consuming them is skipped with a log line.
DISABLED_QUEUES: dict[str, str] = {
    "metric-import-queue": "the metric import worker relies on SQS message attributes and is SQS-only",
    "metric-import-queue.dlq": "the metric import worker relies on SQS message attributes and is SQS-only",
    "glue-event-queue": "Glue catalog events have no on-prem source",
}


def _match(queue: str, table: dict[str, str]) -> str | None:
    for suffix in sorted(table, key=len, reverse=True):
        if queue == suffix or queue.endswith("-" + suffix):
            return table[suffix]
    return None


def resolve_handler(queue: str) -> LambdaHandler | None:
    """The Lambda handler for ``queue``; None when the queue is disabled on-prem.

    Raises:
        ValueError: If no handler is registered for the queue.
    """
    reason = _match(queue, DISABLED_QUEUES)
    if reason is not None:
        logger.warning("queue_consumer_disabled", queue=queue, reason=reason)
        return None
    ref = _match(queue, QUEUE_HANDLERS)
    if ref is None:
        raise ValueError(f"No consumer registered for queue {queue!r}; known: {', '.join(sorted(QUEUE_HANDLERS))}")
    module_name, _, attr = ref.partition(":")
    handler: LambdaHandler = getattr(importlib.import_module(module_name), attr)
    return handler


def sqs_event(queue: str, body: str) -> dict[str, Any]:
    """A one-record SQS event for ``body``.

    The message ID is a hash of the queue and body, so a redelivered message keeps its ID.
    """
    message_id = hashlib.sha256(f"{queue}\n{body}".encode()).hexdigest()[:32]
    return {
        "Records": [
            {
                "messageId": message_id,
                "body": body,
                "attributes": {"ApproximateReceiveCount": "1", "SentTimestamp": str(int(time.time() * 1000))},
                "messageAttributes": {},
                "eventSource": "coa:rabbitmq",
                "eventSourceARN": queue,
            }
        ]
    }


def make_message_handler(queue: str, handler: LambdaHandler) -> Callable[[str], None]:
    """Adapt a Lambda handler to the bus's ``(body) -> None`` handler."""

    def on_message(body: str) -> None:
        response = handler(sqs_event(queue, body), None)
        # ReportBatchItemFailures: a listed failure is a failed message.
        if isinstance(response, dict) and response.get("batchItemFailures"):
            raise RuntimeError(f"handler reported a failed message on {queue}")

    return on_message


def _consume_forever(queue: str, on_message: Callable[[str], None], stop: threading.Event) -> None:
    from coa_common.message_bus import get_message_bus

    bus = get_message_bus()
    while not stop.is_set():
        try:
            logger.info("queue_consumer_started", queue=queue)
            bus.consume(queue, on_message, stop=stop)
        except Exception:
            logger.exception("queue_consumer_crashed", queue=queue)
            stop.wait(5)


def main(argv: list[str] | None = None) -> int:
    """Run one consumer thread per ``--queue`` until SIGTERM."""
    from coa_common.logging import setup_logging

    setup_logging("INFO")
    parser = argparse.ArgumentParser(prog="coa_workflows.consumer")
    parser.add_argument("--queue", action="append", required=True, help="queue name (repeatable)")
    args = parser.parse_args(argv)

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    threads = []
    for queue in args.queue:
        handler = resolve_handler(queue)
        if handler is None:
            continue
        thread = threading.Thread(
            target=_consume_forever, args=(queue, make_message_handler(queue, handler), stop), name=queue, daemon=True
        )
        thread.start()
        threads.append(thread)
    if not threads:
        logger.warning("no_queues_consumed", queues=args.queue)
    stop.wait()
    for thread in threads:
        thread.join(timeout=30)
    return 0


if __name__ == "__main__":
    sys.exit(main())
