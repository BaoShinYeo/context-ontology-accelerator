# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Postgres conversation memory for the on-prem profile (``COA_PLATFORM=onprem``).

A drop-in for the part of ``bedrock_agentcore.memory.MemorySessionManager`` that
:class:`coa_serve.session.SessionManager` uses — ``create_memory_session`` (with
``get_last_k_turns`` / ``add_turns``), ``list_events`` and ``delete_event`` —
with the same event payloads and the same turn grouping, so the session layer
above it is unchanged. Schema: ``deploy/sql/010_sessions.sql``.

Environment:
    COA_PG_DSN: libpq connection string of the sessions database.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from typing import Any, Protocol

import structlog

logger = structlog.get_logger(__name__)

DSN_ENV = "COA_PG_DSN"
_PAGE = 100

_INSERT = "INSERT INTO coa_session_events (event_id, actor_id, session_id, payload) VALUES (%s, %s, %s, %s::jsonb)"
_SELECT_PAGE = (
    "SELECT event_id, payload, created_at FROM coa_session_events"
    " WHERE actor_id = %s AND session_id = %s ORDER BY seq DESC LIMIT %s OFFSET %s"
)
_DELETE = "DELETE FROM coa_session_events WHERE actor_id = %s AND session_id = %s AND event_id = %s"


class _Cursor(Protocol):
    def execute(self, query: str, params: Sequence[Any] = ...) -> Any: ...

    def fetchall(self) -> list[tuple[Any, ...]]: ...


class _Connection(Protocol):
    def cursor(self) -> Any: ...

    def close(self) -> None: ...


Connect = Callable[[str], _Connection]


def _psycopg_connect(dsn: str) -> _Connection:
    import psycopg  # type: ignore[import-not-found,unused-ignore]

    connection: _Connection = psycopg.connect(dsn, autocommit=True)
    return connection


def _payload_item(message: Any) -> dict[str, Any]:
    """AgentCore's payload item for a ``ConversationalMessage`` or ``BlobMessage``."""
    if hasattr(message, "text") and hasattr(message, "role"):
        role = getattr(message.role, "value", message.role)
        return {"conversational": {"content": {"text": message.text}, "role": str(role)}}
    if hasattr(message, "data"):
        return {"blob": json.dumps(message.data, default=str)}
    raise TypeError(f"unsupported memory message type {type(message).__name__}")


class PostgresMemorySessionManager:
    """Short-term conversation events in Postgres, keyed by (actor, session)."""

    def __init__(self, dsn: str | None = None, *, connect: Connect | None = None) -> None:
        """Use ``dsn`` (default ``COA_PG_DSN``); ``connect`` replaces ``psycopg.connect`` (tests)."""
        resolved = dsn or os.environ.get(DSN_ENV, "")
        if not resolved:
            raise RuntimeError(f"{DSN_ENV} must be set for on-prem session memory")
        self._dsn = resolved
        self._connect = connect or _psycopg_connect

    @contextmanager
    def _cursor(self) -> Iterator[_Cursor]:
        connection = self._connect(self._dsn)
        try:
            with connection.cursor() as cursor:
                yield cursor
        finally:
            connection.close()

    def create_memory_session(self, actor_id: str, session_id: str) -> PostgresMemorySession:
        """A handle bound to one (actor, session), like ``MemorySessionManager.create_memory_session``."""
        return PostgresMemorySession(self, actor_id, session_id)

    def add_turns(self, actor_id: str, session_id: str, messages: Sequence[Any]) -> dict[str, Any]:
        """Store ``messages`` as one event, in order; returns the event."""
        if not messages:
            raise ValueError("at least one message is required")
        event_id = str(uuid.uuid4())
        payload = [_payload_item(m) for m in messages]
        with self._cursor() as cursor:
            cursor.execute(_INSERT, (event_id, actor_id, session_id, json.dumps(payload)))
        return {"eventId": event_id, "actorId": actor_id, "sessionId": session_id, "payload": payload}

    def _events(self, actor_id: str, session_id: str, *, limit: int, offset: int) -> list[dict[str, Any]]:
        with self._cursor() as cursor:
            cursor.execute(_SELECT_PAGE, (actor_id, session_id, limit, offset))
            rows = cursor.fetchall()
        events = []
        for event_id, payload, created_at in rows:
            items = json.loads(payload) if isinstance(payload, str | bytes) else payload
            events.append(
                {
                    "eventId": event_id,
                    "actorId": actor_id,
                    "sessionId": session_id,
                    "eventTimestamp": created_at,
                    "payload": items,
                }
            )
        return events

    def list_events(
        self, actor_id: str, session_id: str, max_results: int = _PAGE, include_payload: bool = True
    ) -> list[dict[str, Any]]:
        """The session's newest events, at most ``max_results``."""
        events = self._events(actor_id, session_id, limit=max_results, offset=0)
        if not include_payload:
            for event in events:
                event.pop("payload", None)
        return events

    def delete_event(self, actor_id: str, session_id: str, event_id: str) -> None:
        """Delete one event of the session."""
        with self._cursor() as cursor:
            cursor.execute(_DELETE, (actor_id, session_id, event_id))

    def get_last_k_turns(self, actor_id: str, session_id: str, k: int = 5) -> list[list[dict[str, Any]]]:
        """The last ``k`` turns, newest first, grouped as AgentCore groups them.

        Events are read newest first; a ``USER`` message closes the turn being
        collected and starts the next one, so each turn lists its messages in
        that read order.
        """
        turns: list[list[dict[str, Any]]] = []
        current: list[dict[str, Any]] = []
        offset = 0
        while len(turns) < k:
            events = self._events(actor_id, session_id, limit=_PAGE, offset=offset)
            if not events:
                break
            offset += len(events)
            for event in events:
                if len(turns) >= k:
                    break
                for item in event.get("payload") or []:
                    message = item.get("conversational")
                    if message is None:
                        continue
                    if message.get("role") == "USER" and current:
                        turns.append(current)
                        current = []
                    current.append(message)
            if len(events) < _PAGE:
                break
        if current and len(turns) < k:
            turns.append(current)
        return turns[:k]


class PostgresMemorySession:
    """One (actor, session) of :class:`PostgresMemorySessionManager`, like AgentCore's ``MemorySession``."""

    def __init__(self, manager: PostgresMemorySessionManager, actor_id: str, session_id: str) -> None:
        """Bind ``manager`` to one actor and session."""
        self._manager = manager
        self.actor_id = actor_id
        self.session_id = session_id

    def add_turns(self, messages: Sequence[Any]) -> dict[str, Any]:
        """Store ``messages`` as one event of this session."""
        return self._manager.add_turns(self.actor_id, self.session_id, messages)

    def get_last_k_turns(self, k: int = 5) -> list[list[dict[str, Any]]]:
        """The last ``k`` turns of this session, newest first."""
        return self._manager.get_last_k_turns(self.actor_id, self.session_id, k)
