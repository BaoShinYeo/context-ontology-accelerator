# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Worker, consumer, scan trigger and cache-invalidation entrypoints."""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import MagicMock

import pytest
from coa_common.workflow_starter import WorkflowAlreadyStartedError
from coa_workflows import cache_invalidation, consumer, scan_trigger, worker
from coa_workflows.pipelines import DB_SCAN_PIPELINE, DOC_INGESTION_PIPELINE

pytestmark = pytest.mark.unit


def test_worker_hosts_every_implemented_pipeline() -> None:
    names = {getattr(cls, "__temporal_workflow_definition").name for cls in worker.workflows()}
    assert DB_SCAN_PIPELINE in names
    assert DOC_INGESTION_PIPELINE in names
    activity_names = {getattr(a, "__temporal_activity_definition").name for a in worker.activities()}
    assert {"invoke_handler", "run_container_task", "ddb_update_item"} <= activity_names


@pytest.mark.parametrize(
    ("queue", "handler"),
    [
        ("coa-dev-sources-db-scan-queue", "coa_workflows.scan_trigger:handler"),
        ("coa-dev-sources-doc-ingestion-queue", "coa_sources.documents.trigger.index:handler"),
        ("coa-dev-sources-doc-ingestion-queue.dlq", "coa_sources.documents.ingestion_dlq.index:handler"),
        ("sources-delete-queue", "coa_sources.api.source_deletion_worker:handler"),
    ],
)
def test_queues_route_to_their_lambda_handler(queue: str, handler: str) -> None:
    assert consumer._match(queue, consumer.QUEUE_HANDLERS) == handler


def test_disabled_queue_is_skipped() -> None:
    assert consumer.resolve_handler("coa-dev-metric-import-queue") is None


def test_unknown_queue_is_refused() -> None:
    with pytest.raises(ValueError, match="No consumer registered"):
        consumer.resolve_handler("coa-dev-something-else")


def test_sqs_event_message_id_is_stable_across_redelivery() -> None:
    first = consumer.sqs_event("q", '{"a": 1}')["Records"][0]
    second = consumer.sqs_event("q", '{"a": 1}')["Records"][0]
    assert first["messageId"] == second["messageId"]
    assert first["body"] == '{"a": 1}'


def test_batch_item_failure_fails_the_message() -> None:
    on_message = consumer.make_message_handler("q", lambda event, ctx: {"batchItemFailures": [{"itemIdentifier": "x"}]})
    with pytest.raises(RuntimeError):
        on_message("{}")


def _scan_body(**extra: Any) -> dict[str, Any]:
    return {"datasourceId": "DS#abc", "scanJobId": "SCAN#job-1", "namespaceId": "ns", "scanType": "FULL", **extra}


def test_scan_input_matches_the_lambda() -> None:
    result = scan_trigger.execution_input(_scan_body(runId="r1", isRescan=True))
    assert result["sourceId"] == "abc"
    assert result["runId"] == "r1"
    assert result["isRescan"] == "true"
    assert result["hadOpenRescan"] == "false"
    assert result["namespaceLanguage"] == ""
    assert scan_trigger.execution_name("SCAN#job-1") == "job-1"


def test_scan_trigger_starts_the_workflow(monkeypatch: pytest.MonkeyPatch) -> None:
    starter = MagicMock()
    monkeypatch.setattr(scan_trigger, "get_workflow_starter", lambda pipeline: starter)
    scan_trigger.handler({"Records": [{"body": json.dumps(_scan_body())}]}, None)
    name, execution_input = starter.start.call_args.args
    assert name == "job-1"
    assert execution_input["datasourceId"] == "DS#abc"


def test_scan_trigger_drops_malformed_and_duplicate_messages(monkeypatch: pytest.MonkeyPatch) -> None:
    starter = MagicMock()
    starter.start.side_effect = WorkflowAlreadyStartedError("job-1")
    monkeypatch.setattr(scan_trigger, "get_workflow_starter", lambda pipeline: starter)
    scan_trigger.handler({"Records": [{"body": "not json"}, {"body": json.dumps(_scan_body())}]}, None)
    assert starter.start.call_count == 1


def test_outbox_rows_become_stream_records() -> None:
    records = cache_invalidation.stream_records(
        [(7, "coa_roles", "UPDATE", "ROLE#a", "META"), (8, "t", "DELETE", "p", None)]
    )
    assert records[0]["eventName"] == "MODIFY"
    assert records[0]["dynamodb"]["Keys"] == {"PK": {"S": "ROLE#a"}, "SK": {"S": "META"}}
    assert records[1]["eventName"] == "REMOVE"
    assert "SK" not in records[1]["dynamodb"]["Keys"]


class _FakeConn:
    def __init__(self, batches: list[list[tuple[Any, ...]]]) -> None:
        self._batches = batches
        self.marked: list[list[int]] = []

    def transaction(self) -> Any:
        conn = self

        class _Tx:
            def __enter__(self) -> _FakeConn:
                return conn

            def __exit__(self, *exc: object) -> None:
                return None

        return _Tx()

    def execute(self, sql: str, params: tuple[Any, ...]) -> Any:
        if sql.startswith("UPDATE"):
            self.marked.append(list(params[0]))
            return None
        result = MagicMock()
        result.fetchall.return_value = self._batches.pop(0) if self._batches else []
        return result


def test_drain_hands_rows_to_the_handler_and_marks_them() -> None:
    conn = _FakeConn([[(1, "coa_roles", "INSERT", "p", "s")]])
    handler = MagicMock()
    assert cache_invalidation.drain(conn, handler) == 1
    assert handler.call_args.args[0]["Records"][0]["eventID"] == "1"
    assert conn.marked == [[1]]


def test_drain_leaves_rows_pending_when_the_handler_fails() -> None:
    conn = _FakeConn([[(1, "coa_roles", "INSERT", "p", "s")]])
    with pytest.raises(RuntimeError):
        cache_invalidation.drain(conn, MagicMock(side_effect=RuntimeError("boom")))
    assert conn.marked == []
