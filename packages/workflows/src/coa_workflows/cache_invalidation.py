# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Cache-invalidation listener: the on-prem stand-in for the DynamoDB Streams trigger.

    python -m coa_workflows.cache_invalidation

``deploy/sql/001_coa_schema.sql`` writes every change to the roles and
resource-role-mapping tables to ``coa_cache_invalidation_outbox`` and sends
``NOTIFY coa_cache_invalidation``. This process LISTENs on that channel, hands
each batch of pending outbox rows to the AWS stream handler (which bumps the
authorizer's cache version) and marks them processed. It also drains the outbox
every ``COA_CACHE_INVALIDATION_POLL_S`` seconds, so a notification sent while
it was down is not lost.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
from collections.abc import Callable
from typing import Any

import structlog

logger = structlog.get_logger(__name__)

CHANNEL = "coa_cache_invalidation"
POLL_ENV = "COA_CACHE_INVALIDATION_POLL_S"
_BATCH = 500

StreamHandler = Callable[[dict[str, Any], Any], Any]


def stream_records(rows: list[tuple[Any, ...]]) -> list[dict[str, Any]]:
    """DynamoDB-Streams-shaped records for outbox rows ``(id, table, op, pk, sk)``."""
    event_names = {"INSERT": "INSERT", "UPDATE": "MODIFY", "DELETE": "REMOVE"}
    records = []
    for row_id, table, op, pk, sk in rows:
        keys: dict[str, Any] = {"PK": {"S": pk}}
        if sk is not None:
            keys["SK"] = {"S": sk}
        records.append(
            {
                "eventID": str(row_id),
                "eventName": event_names.get(op, op),
                "eventSource": "coa:postgres",
                "eventSourceARN": table,
                "dynamodb": {"Keys": keys},
            }
        )
    return records


def drain(conn: Any, handler: StreamHandler) -> int:
    """Hand every pending outbox row to ``handler`` and mark it processed; returns the count.

    Rows are locked for the batch, so two listeners never process the same row,
    and stay pending if the handler raises.
    """
    total = 0
    while True:
        with conn.transaction():
            rows = conn.execute(
                "SELECT id, table_name, operation, pk, sk FROM coa_cache_invalidation_outbox "
                "WHERE processed_at IS NULL ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED",
                (_BATCH,),
            ).fetchall()
            if not rows:
                return total
            handler({"Records": stream_records(rows)}, None)
            conn.execute(
                "UPDATE coa_cache_invalidation_outbox SET processed_at = now() WHERE id = ANY(%s)",
                ([r[0] for r in rows],),
            )
        total += len(rows)


def _default_handler() -> StreamHandler:
    from coa_control_plane.authorization.stream_handler import handler

    return handler


def run(stop: threading.Event, *, dsn: str | None = None, handler: StreamHandler | None = None) -> None:
    """Listen and drain until ``stop`` is set, reconnecting after a connection failure."""
    import psycopg
    from coa_common.dao.postgres import PG_DSN_ENV

    dsn = dsn or os.environ[PG_DSN_ENV]
    handler = handler or _default_handler()
    poll_s = float(os.environ.get(POLL_ENV, "30"))
    while not stop.is_set():
        try:
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute(f"LISTEN {CHANNEL}")
                logger.info("cache_invalidation_listening", channel=CHANNEL, poll_s=poll_s)
                processed = drain(conn, handler)
                if processed:
                    logger.info("cache_invalidation_drained", rows=processed)
                while not stop.is_set():
                    notified = False
                    for notify in conn.notifies(timeout=poll_s, stop_after=1):
                        notified = True
                        logger.debug("cache_invalidation_notified", payload=json.loads(notify.payload))
                    processed = drain(conn, handler)
                    if processed:
                        logger.info("cache_invalidation_drained", rows=processed, notified=notified)
        except Exception:
            logger.exception("cache_invalidation_listener_failed")
            stop.wait(5)


def main() -> int:
    """Run the listener until SIGTERM or SIGINT."""
    from coa_common.logging import setup_logging

    setup_logging(os.environ.get("LOG_LEVEL", "INFO"))
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    run(stop)
    return 0


if __name__ == "__main__":
    sys.exit(main())
