# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""On-prem conversation memory: the Postgres event store behind SessionManager."""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from bedrock_agentcore.memory.constants import ConversationalMessage, MessageRole
from coa_serve.pg_memory import PostgresMemorySessionManager
from coa_serve.session import SessionManager

pytestmark = pytest.mark.unit

DDL = Path(__file__).resolve().parents[4] / "deploy" / "sql" / "010_sessions.sql"


class FakePostgres:
    """The three statements pg_memory issues, over an in-memory table."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.connections = 0
        self.closed = 0

    def connect(self, dsn: str) -> FakePostgres._Connection:
        assert dsn == "postgresql://coa@pg/coa"
        self.connections += 1
        return FakePostgres._Connection(self)

    class _Connection:
        def __init__(self, db: FakePostgres) -> None:
            self.db = db

        def cursor(self) -> FakePostgres._Cursor:
            return FakePostgres._Cursor(self.db)

        def close(self) -> None:
            self.db.closed += 1

    class _Cursor:
        def __init__(self, db: FakePostgres) -> None:
            self.db = db
            self.result: list[tuple[Any, ...]] = []

        def __enter__(self) -> FakePostgres._Cursor:
            return self

        def __exit__(self, *exc: object) -> None:
            return None

        def execute(self, query: str, params: tuple[Any, ...]) -> None:
            if query.startswith("INSERT"):
                event_id, actor, session, payload = params
                seq = len(self.db.rows) + 1
                self.db.rows.append(
                    {"seq": seq, "event_id": event_id, "actor": actor, "session": session, "payload": payload}
                )
            elif query.startswith("SELECT"):
                actor, session, limit, offset = params
                rows = sorted(
                    (r for r in self.db.rows if (r["actor"], r["session"]) == (actor, session)),
                    key=lambda r: -r["seq"],
                )[offset : offset + limit]
                created = datetime(2026, 12, 12, tzinfo=UTC)
                self.result = [(r["event_id"], json.loads(r["payload"]), created) for r in rows]
            elif query.startswith("DELETE"):
                actor, session, event_id = params
                self.db.rows = [r for r in self.db.rows if (r["actor"], r["session"], r["event_id"]) != params]
            else:
                raise AssertionError(query)

        def fetchall(self) -> list[tuple[Any, ...]]:
            return self.result


@pytest.fixture()
def db() -> FakePostgres:
    return FakePostgres()


@pytest.fixture()
def manager(db: FakePostgres) -> PostgresMemorySessionManager:
    return PostgresMemorySessionManager("postgresql://coa@pg/coa", connect=db.connect)


def _turn(n: int) -> list[ConversationalMessage]:
    return [ConversationalMessage(f"q{n}", MessageRole.USER), ConversationalMessage(f"a{n}", MessageRole.ASSISTANT)]


def test_events_use_the_agentcore_payload_shape(manager: PostgresMemorySessionManager, db: FakePostgres) -> None:
    event = manager.create_memory_session("u/ns", "s1").add_turns(_turn(1))
    assert event["payload"] == [
        {"conversational": {"content": {"text": "q1"}, "role": "USER"}},
        {"conversational": {"content": {"text": "a1"}, "role": "ASSISTANT"}},
    ]
    assert db.connections == db.closed == 1


def test_last_k_turns_are_newest_first_and_session_scoped(manager: PostgresMemorySessionManager) -> None:
    session = manager.create_memory_session("u/ns", "s1")
    for n in range(1, 4):
        session.add_turns(_turn(n))
    manager.create_memory_session("u/other", "s1").add_turns(_turn(99))
    turns = session.get_last_k_turns(2)
    assert [[m["content"]["text"] for m in turn] for turn in turns] == [["q3", "a3"], ["q2", "a2"]]
    assert turns[0][0]["role"] == "USER"


def test_last_k_turns_pages_past_one_hundred_events(manager: PostgresMemorySessionManager) -> None:
    session = manager.create_memory_session("u", "s")
    for n in range(150):
        session.add_turns(_turn(n))
    turns = session.get_last_k_turns(120)
    assert len(turns) == 120
    assert turns[-1][0]["content"]["text"] == "q30"


def test_list_and_delete_events(manager: PostgresMemorySessionManager) -> None:
    session = manager.create_memory_session("u", "s")
    session.add_turns(_turn(1))
    session.add_turns(_turn(2))
    events = manager.list_events("u", "s", max_results=100, include_payload=False)
    assert len(events) == 2
    assert "payload" not in events[0]
    manager.delete_event("u", "s", events[0]["eventId"])
    assert [e["payload"][0]["conversational"]["content"]["text"] for e in manager.list_events("u", "s")] == ["q1"]


def test_dsn_is_required(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("COA_PG_DSN", raising=False)
    with pytest.raises(RuntimeError, match="COA_PG_DSN"):
        PostgresMemorySessionManager()


def test_psycopg_is_imported_only_on_connect(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "psycopg", None)
    manager = PostgresMemorySessionManager("postgresql://x")
    with pytest.raises(ImportError):
        manager.list_events("u", "s")


async def test_session_manager_round_trip_on_postgres(db: FakePostgres) -> None:
    with patch("coa_serve.pg_memory._psycopg_connect", side_effect=db.connect):
        sm = SessionManager.onprem("postgresql://coa@pg/coa")
        sid, history = await sm.create_or_resume("ada", "ns-1")
        assert history == []
        await sm.append_turn("ada", sid, "how many orders?", "42", namespace_id="ns-1", result_metadata={"tier": 1})
        _, history = await sm.create_or_resume("ada", "ns-1", session_id=sid)
        rich = await sm.get_rich_history("ada", sid, namespace_id="ns-1")
        other_ns = await sm.get_rich_history("ada", sid, namespace_id="ns-2")
        deleted = await sm.delete_session_events("ada", sid, namespace_id="ns-1")
        _, after = await sm.create_or_resume("ada", "ns-1", session_id=sid)
    assert history == [{"role": "user", "content": "how many orders?"}, {"role": "assistant", "content": "42"}]
    assert rich[1] == {"role": "assistant", "content": "42", "metadata": {"tier": 1}}
    assert other_ns == []
    assert deleted == 1
    assert after == []


def test_build_session_manager_uses_postgres_on_prem(monkeypatch: pytest.MonkeyPatch) -> None:
    from coa_serve import main

    monkeypatch.setattr(main, "is_onprem", lambda: True)
    monkeypatch.setenv("COA_PG_DSN", "postgresql://coa@pg/coa")
    built = main._build_session_manager(object())  # type: ignore[arg-type]
    assert isinstance(built, SessionManager)
    assert isinstance(built._manager, PostgresMemorySessionManager)
    monkeypatch.delenv("COA_PG_DSN")
    assert main._build_session_manager(object()) is None  # type: ignore[arg-type]


def test_ddl_matches_the_statements() -> None:
    ddl = DDL.read_text()
    for column in ("seq", "event_id", "actor_id", "session_id", "payload", "created_at"):
        assert column in ddl
    assert "coa_session_events" in ddl
