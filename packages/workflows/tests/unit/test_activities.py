# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import json
from decimal import Decimal
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError
from coa_workflows import activities
from temporalio.exceptions import ApplicationError

pytestmark = pytest.mark.unit


class TransientScanError(RuntimeError):
    pass


def _client_error(code: str, **extra: object) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}, **extra}, "UpdateItem")  # type: ignore[arg-type,typeddict-item]


def test_every_registered_handler_imports(monkeypatch):
    for var in ("SOURCES_TABLE", "SOURCE_SCAN_JOBS_TABLE", "SMUS_DOMAIN_ID", "NAMESPACES_TABLE"):
        monkeypatch.setenv(var, "test")
    for name in activities.HANDLERS:
        assert callable(activities.load_handler(name))


def test_unknown_handler_is_non_retryable():
    with pytest.raises(ApplicationError) as exc:
        activities.load_handler("nope")
    assert exc.value.non_retryable


def test_invoke_handler_passes_the_event_and_makes_the_result_json_safe(monkeypatch):
    seen = {}

    def handler(event, context):
        seen.update(event=event, context=context)
        return {"count": Decimal("3")}

    monkeypatch.setattr(activities, "load_handler", lambda name: handler)

    assert activities.invoke_handler("db_discovery", {"a": 1}) == {"count": "3"}
    assert seen == {"event": {"a": 1}, "context": None}


def test_invoke_handler_names_the_error_after_the_exception_class(monkeypatch):
    def handler(event, context):
        raise TransientScanError("throttled")

    monkeypatch.setattr(activities, "load_handler", lambda name: handler)

    with pytest.raises(ApplicationError) as exc:
        activities.invoke_handler("db_discovery", {})
    assert exc.value.type == "TransientScanError"
    assert json.loads(exc.value.message) == {"errorMessage": "throttled", "errorType": "TransientScanError"}


def test_reap_execution_builds_a_status_change_event(monkeypatch):
    received = []
    monkeypatch.setattr(activities, "load_handler", lambda name: lambda event, ctx: received.append(event))
    monkeypatch.delenv(activities.DOC_INGESTION_ARN_ENV, raising=False)

    activities.reap_execution(
        {
            "reaper": "scan_reaper",
            "pipeline": "sources-doc-ingestion-pipeline",
            "workflow_id": "ingest-abc",
            "status": "TIMED_OUT",
            "input": {"namespace_id": "ns"},
            "error": "States.Timeout",
            "cause": "late",
        }
    )

    event = received[0]
    assert event["detail-type"] == "Step Functions Execution Status Change"
    assert event["time"].endswith("Z")
    assert event["detail"] == {
        "executionArn": "ingest-abc",
        "stateMachineArn": "sources-doc-ingestion-pipeline",
        "name": "ingest-abc",
        "status": "TIMED_OUT",
        "input": json.dumps({"namespace_id": "ns"}),
        "error": "States.Timeout",
        "cause": "late",
    }


@pytest.mark.parametrize(
    ("exc", "name"),
    [
        (_client_error("ConditionalCheckFailedException"), "DynamoDB.ConditionalCheckFailedException"),
        (_client_error("ProvisionedThroughputExceededException"), "DynamoDB.ProvisionedThroughputExceededException"),
        (
            _client_error("TransactionCanceledException", CancellationReasons=[{"Code": "ConditionalCheckFailed"}]),
            "DynamoDB.ConditionalCheckFailedException",
        ),
        (type("ConditionalCheckFailedError", (Exception,), {})(), "DynamoDB.ConditionalCheckFailedException"),
        (OSError("down"), "DynamoDB.OSError"),
    ],
)
def test_dynamodb_error_names(exc, name):
    assert activities.dynamodb_error_name(exc) == name


def test_update_item_uses_the_factory_dao_with_the_state_timestamp(monkeypatch):
    dao = MagicMock()
    monkeypatch.setattr(activities, "_dao", lambda table: dao)
    monkeypatch.setenv("SOURCES_TABLE", "sources")

    activities.ddb_update_item(
        {
            "table_env": "SOURCES_TABLE",
            "key": {"PK": "NS#n", "SK": "SRC#s"},
            "fields": {"status": "SCAN_FAILED", "updatedAt": "t"},
            "condition": "#r = :r",
            "names": {"#r": "currentRunId"},
            "values": {":r": "run"},
        }
    )

    dao.update.assert_called_once_with(
        {"PK": "NS#n", "SK": "SRC#s"},
        {"status": "SCAN_FAILED", "updatedAt": "t"},
        condition="#r = :r",
        condition_names={"#r": "currentRunId"},
        condition_values={":r": "run"},
        auto_timestamp=False,
    )


def test_update_item_reports_a_refused_condition_by_its_step_functions_name(monkeypatch):
    dao = MagicMock()
    dao.update.side_effect = _client_error("ConditionalCheckFailedException")
    monkeypatch.setattr(activities, "_dao", lambda table: dao)
    monkeypatch.setenv("SOURCES_TABLE", "sources")

    with pytest.raises(ApplicationError) as exc:
        activities.ddb_update_item({"table_env": "SOURCES_TABLE", "key": {}, "fields": {}})
    assert exc.value.type == "DynamoDB.ConditionalCheckFailedException"


def test_delete_item_is_a_conditional_one_item_transaction(monkeypatch):
    dao = MagicMock()
    monkeypatch.setattr(activities, "_dao", lambda table: dao)
    monkeypatch.setenv("SOURCES_TABLE", "sources")

    activities.ddb_delete_item(
        {
            "table_env": "SOURCES_TABLE",
            "key": {"PK": "p", "SK": "s"},
            "condition": "#s = :d",
            "names": {"#s": "status"},
            "values": {":d": "DELETING"},
        }
    )

    dao.transact_write.assert_called_once_with(
        [
            {
                "Delete": {
                    "TableName": "sources",
                    "Key": {"PK": "p", "SK": "s"},
                    "ConditionExpression": "#s = :d",
                    "ExpressionAttributeNames": {"#s": "status"},
                    "ExpressionAttributeValues": {":d": "DELETING"},
                }
            }
        ]
    )


def test_missing_table_variable_fails_the_step(monkeypatch):
    monkeypatch.delenv("SOURCES_TABLE", raising=False)
    with pytest.raises(ApplicationError):
        activities.ddb_update_item({"table_env": "SOURCES_TABLE", "key": {}, "fields": {}})


def test_pipeline_settings_defaults_and_validation(monkeypatch):
    monkeypatch.delenv("COA_DB_SCAN_ENRICHMENT_TIMEOUT_MINUTES", raising=False)
    monkeypatch.delenv("COA_DOC_RUN_CLEANUP_QUIESCENCE_SECONDS", raising=False)
    assert activities.pipeline_settings() == {
        "db_scan_enrichment_timeout_minutes": 120,
        "run_cleanup_quiescence_seconds": 300,
    }
    monkeypatch.setenv("COA_DOC_RUN_CLEANUP_QUIESCENCE_SECONDS", "90")
    with pytest.raises(ValueError, match="above 90"):
        activities.load_pipeline_settings()
    monkeypatch.setenv("COA_DOC_RUN_CLEANUP_QUIESCENCE_SECONDS", "300")
    monkeypatch.setenv("COA_DB_SCAN_ENRICHMENT_TIMEOUT_MINUTES", "0")
    with pytest.raises(ValueError, match="positive"):
        activities.load_pipeline_settings()
