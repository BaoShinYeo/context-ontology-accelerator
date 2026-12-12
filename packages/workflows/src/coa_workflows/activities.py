# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Activities that stand in for the state machines' Lambda and DynamoDB tasks.

Each Lambda task calls the same handler function the Lambda runs, with the
same event, so the business logic is shared between platforms. A handler's
exception is reported under its class name, which is the error name Lambda
gives Step Functions, so the workflows' retriers and catches match unchanged.

Handlers and the DAO factory are imported lazily: the worker process loads
only what the workflows it hosts actually call.
"""

from __future__ import annotations

import importlib
import json
import os
from collections.abc import Callable
from datetime import UTC, datetime
from functools import cache
from typing import Any

import structlog
from temporalio import activity
from temporalio.exceptions import ApplicationError

from coa_workflows.asl import CONDITIONAL_CHECK_FAILED
from coa_workflows.pipelines import DOC_INGESTION_PIPELINE

logger = structlog.get_logger(__name__)

# The Lambda handlers the state machines invoke, by the name workflows use.
HANDLERS: dict[str, str] = {
    "db_discovery": "coa_sources.database.pipeline.discovery_handler:handler",
    "db_federation": "coa_sources.database.pipeline.federation_handler:handler",
    "scan_reaper": "coa_sources.database.pipeline.reaper_handler:handler",
    "doc_s3_cleanup": "coa_sources.documents.deletion.cleanup_handler:handler",
    "doc_run_cleanup": "coa_sources.documents.run_cleanup.handler:handler",
    "ns_delete_sources": "coa_control_plane.namespace.deletion_pipeline.delete_sources:handler",
    "ns_delete_metrics": "coa_control_plane.namespace.deletion_pipeline.delete_metrics:handler",
    "ns_delete_ontology": "coa_control_plane.namespace.deletion_pipeline.delete_ontology:handler",
    "ns_delete_platform": "coa_control_plane.namespace.deletion_pipeline.delete_platform:handler",
    "ns_finalize": "coa_control_plane.namespace.deletion_pipeline.finalize:handler",
    "ns_mark_failed": "coa_control_plane.namespace.deletion_pipeline.mark_failed:handler",
    "sources_api": "coa_sources.api.sources_handler:handler",
}

Handler = Callable[[dict[str, Any], Any], Any]

STATUS_CHANGE_DETAIL_TYPE = "Step Functions Execution Status Change"
DOC_INGESTION_ARN_ENV = "DOC_INGESTION_STATE_MACHINE_ARN"


def load_handler(name: str) -> Handler:
    """Import the handler registered as ``name``."""
    try:
        ref = HANDLERS[name]
    except KeyError:
        raise ApplicationError(f"Unknown handler {name!r}", type="UnknownHandler", non_retryable=True) from None
    module_name, _, attr = ref.partition(":")
    handler: Handler = getattr(importlib.import_module(module_name), attr)
    return handler


def _json_safe(value: Any) -> Any:
    return json.loads(json.dumps(value, default=str))


def _handler_error(exc: Exception) -> ApplicationError:
    name = type(exc).__name__
    # Lambda's Cause shape, without the stack trace: workflows write Cause into
    # caller-visible fields.
    cause = json.dumps({"errorMessage": str(exc), "errorType": name})
    return ApplicationError(cause, type=name)


@activity.defn(name="invoke_handler")
def invoke_handler(name: str, event: dict[str, Any]) -> Any:
    """Run a Lambda handler with a Step Functions task's payload."""
    handler = load_handler(name)
    try:
        return _json_safe(handler(event, None))
    except Exception as exc:
        logger.warning("handler_failed", handler=name, error_type=type(exc).__name__, exc_info=True)
        raise _handler_error(exc) from exc


@activity.defn(name="reap_execution")
def reap_execution(request: dict[str, Any]) -> Any:
    """Deliver an execution's terminal status to a reaper handler.

    Builds the EventBridge "Step Functions Execution Status Change" event the
    reaper Lambdas consume, with the workflow ID in place of the execution ARN.
    """
    pipeline = str(request["pipeline"])
    workflow_id = str(request["workflow_id"])
    state_machine = pipeline
    if pipeline == DOC_INGESTION_PIPELINE:
        # The scan reaper releases the ingestion admission slot only for events
        # whose stateMachineArn equals this variable, which it reads at import.
        state_machine = os.environ.setdefault(DOC_INGESTION_ARN_ENV, DOC_INGESTION_PIPELINE)
    detail: dict[str, Any] = {
        "executionArn": workflow_id,
        "stateMachineArn": state_machine,
        "name": workflow_id,
        "status": request["status"],
        "input": json.dumps(request["input"]),
    }
    if request.get("error"):
        detail["error"] = request["error"]
        detail["cause"] = request.get("cause") or ""
    event = {
        "version": "0",
        "source": "coa.workflows",
        "detail-type": STATUS_CHANGE_DETAIL_TYPE,
        "time": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "detail": detail,
    }
    handler = load_handler(str(request["reaper"]))
    try:
        return _json_safe(handler(event, None))
    except Exception as exc:
        logger.warning("reaper_failed", reaper=request["reaper"], workflow_id=workflow_id, exc_info=True)
        raise _handler_error(exc) from exc


@cache
def _dao(table_name: str) -> Any:
    from coa_common.dao.factory import build_dao

    return build_dao(table_name)


def _table(table_env: str) -> str:
    table = os.environ.get(table_env, "")
    if not table:
        raise ApplicationError(f"{table_env} is not set", type="DynamoDB.ResourceNotFoundException", non_retryable=True)
    return table


def dynamodb_error_name(exc: BaseException) -> str:
    """The Step Functions error name of a failed DynamoDB integration call."""
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        response = {}
    code = response.get("Error", {}).get("Code")
    if code == "TransactionCanceledException":
        reasons = response.get("CancellationReasons") or []
        if any(isinstance(r, dict) and r.get("Code") == "ConditionalCheckFailed" for r in reasons):
            return CONDITIONAL_CHECK_FAILED
    if code:
        return f"DynamoDB.{code}"
    name = type(exc).__name__
    if "ConditionalCheckFailed" in name or "ConditionFailed" in name:
        return CONDITIONAL_CHECK_FAILED
    return f"DynamoDB.{name}"


def _dynamodb_failure(exc: Exception) -> ApplicationError:
    return ApplicationError(str(exc), type=dynamodb_error_name(exc))


@activity.defn(name="ddb_update_item")
def ddb_update_item(request: dict[str, Any]) -> None:
    """``DynamoUpdateItem``: SET ``fields`` on ``key`` under an optional condition."""
    dao = _dao(_table(request["table_env"]))
    try:
        dao.update(
            request["key"],
            request["fields"],
            condition=request.get("condition"),
            condition_names=request.get("names"),
            condition_values=request.get("values"),
            auto_timestamp=False,
        )
    except Exception as exc:
        raise _dynamodb_failure(exc) from exc


@activity.defn(name="ddb_delete_item")
def ddb_delete_item(request: dict[str, Any]) -> None:
    """``DynamoDeleteItem`` with a condition, as a one-item transaction."""
    table = _table(request["table_env"])
    delete: dict[str, Any] = {"TableName": table, "Key": request["key"]}
    if request.get("condition"):
        delete["ConditionExpression"] = request["condition"]
        delete["ExpressionAttributeNames"] = request.get("names") or {}
        delete["ExpressionAttributeValues"] = request.get("values") or {}
    try:
        _dao(table).transact_write([{"Delete": delete}])
    except Exception as exc:
        raise _dynamodb_failure(exc) from exc


def _positive_number(env: str, default: float) -> float:
    raw = os.environ.get(env)
    value = float(raw) if raw else default
    if not value > 0:
        raise ValueError(f"{env} must be a positive number, got: {raw!r}")
    return value


def load_pipeline_settings() -> dict[str, Any]:
    """Deploy-time knobs the CDK read from context, read from the environment here.

    Raises:
        ValueError: On a value the CDK would also have refused to synthesize.
    """
    quiescence_raw = os.environ.get("COA_DOC_RUN_CLEANUP_QUIESCENCE_SECONDS", "300")
    quiescence = int(quiescence_raw)
    # Must outlast the KG task's 60 s heartbeat self-fence plus a 30 s stop grace.
    if quiescence <= 90:
        raise ValueError(f"COA_DOC_RUN_CLEANUP_QUIESCENCE_SECONDS must be an integer above 90, got: {quiescence_raw}")
    return {
        "db_scan_enrichment_timeout_minutes": _positive_number("COA_DB_SCAN_ENRICHMENT_TIMEOUT_MINUTES", 120),
        "run_cleanup_quiescence_seconds": quiescence,
    }


@activity.defn(name="pipeline_settings")
def pipeline_settings() -> dict[str, Any]:
    """Local activity: record the worker's settings in history so replays stay deterministic."""
    return load_pipeline_settings()


ALL_ACTIVITIES = [invoke_handler, reap_execution, ddb_update_item, ddb_delete_item, pipeline_settings]
