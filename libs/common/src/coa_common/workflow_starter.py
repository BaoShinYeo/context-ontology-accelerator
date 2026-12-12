# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Start, stop and inspect pipeline executions on the configured platform.

On AWS a pipeline is a Step Functions state machine addressed by its ARN; on
the on-prem platform it is a Temporal workflow type named after the state
machine, hosted by ``coa_workflows.worker``. Callers name the execution
(``name``), and get back the identifier to store and later stop or describe:
the execution ARN on AWS, the workflow ID on-prem.

Both implementations share Step Functions semantics: a start whose name
belongs to a *running* execution returns that execution, and a start whose
name belongs to a *closed* one raises :class:`WorkflowAlreadyStartedError`.

The Temporal implementation lives in ``coa_workflows`` (an on-prem-only
package) and is imported only when ``COA_PLATFORM=onprem``.
"""

from __future__ import annotations

import importlib
import json
from collections.abc import Callable
from typing import Any, Protocol

from coa_common.platform import is_onprem

DB_SCAN_PIPELINE = "sources-db-scan-pipeline"
DOC_INGESTION_PIPELINE = "sources-doc-ingestion-pipeline"
DOC_DELETION_PIPELINE = "sources-doc-deletion-pipeline"
DOC_RUN_CLEANUP_PIPELINE = "sources-doc-run-cleanup"
NAMESPACE_DELETION_PIPELINE = "namespace-deletion-pipeline"

PIPELINES = frozenset(
    {
        DB_SCAN_PIPELINE,
        DOC_INGESTION_PIPELINE,
        DOC_DELETION_PIPELINE,
        DOC_RUN_CLEANUP_PIPELINE,
        NAMESPACE_DELETION_PIPELINE,
    }
)

# Step Functions execution statuses; the Temporal implementation maps onto them.
RUNNING = "RUNNING"
SUCCEEDED = "SUCCEEDED"
FAILED = "FAILED"
TIMED_OUT = "TIMED_OUT"
ABORTED = "ABORTED"

_TEMPORAL_MODULE = "coa_workflows.starter"


class WorkflowStarterError(Exception):
    """Base class for platform-neutral execution errors."""


class WorkflowAlreadyStartedError(WorkflowStarterError):
    """An execution with this name exists and has closed (Step Functions ``ExecutionAlreadyExists``)."""


class WorkflowNotFoundError(WorkflowStarterError):
    """No execution has this identifier (Step Functions ``ExecutionDoesNotExist``)."""


class WorkflowServiceError(WorkflowStarterError):
    """The workflow service answered with an error: the call did not take effect."""


class WorkflowStarter(Protocol):
    """One pipeline's executions."""

    def start(self, name: str, execution_input: dict[str, Any]) -> str:
        """Start execution ``name``; return its identifier."""
        ...

    def stop(self, execution_id: str, *, error: str, cause: str) -> bool:
        """Stop a running execution. Returns False when it had already closed or never existed."""
        ...

    def status(self, execution_id: str) -> str:
        """Step Functions status of the execution; raises :class:`WorkflowNotFoundError` if absent."""
        ...

    def execution_id(self, name: str) -> str:
        """Identifier of the execution called ``name`` (whether or not it exists)."""
        ...


def _error_code(exc: BaseException) -> str:
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        return str(response.get("Error", {}).get("Code") or "")
    return ""


def _error_message(exc: BaseException) -> str:
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        return str(response.get("Error", {}).get("Message") or "").lower()
    return ""


class StepFunctionsWorkflowStarter:
    """A state machine's executions through the Step Functions API.

    ``client`` is a boto3 ``stepfunctions`` client, or a zero-argument callable
    returning one, so callers can keep resolving a lazily created (or test
    patched) module client on every call. Only the outcomes the interface names
    are translated; every other ``ClientError`` propagates unchanged.
    """

    def __init__(self, state_machine_arn: str, client: Any | Callable[[], Any]) -> None:
        """Bind to ``state_machine_arn``."""
        self._arn = state_machine_arn
        self._client = client

    def _sfn(self) -> Any:
        if callable(self._client) and not hasattr(self._client, "start_execution"):
            return self._client()
        return self._client

    def start(self, name: str, execution_input: dict[str, Any]) -> str:
        """``StartExecution``; returns the execution ARN."""
        client = self._sfn()
        already_exists = getattr(getattr(client, "exceptions", None), "ExecutionAlreadyExists", None)
        try:
            response = client.start_execution(stateMachineArn=self._arn, name=name, input=json.dumps(execution_input))
        except Exception as exc:
            if _error_code(exc) == "ExecutionAlreadyExists" or (
                isinstance(already_exists, type) and isinstance(exc, already_exists)
            ):
                raise WorkflowAlreadyStartedError(name) from exc
            raise
        arn = response.get("executionArn") if isinstance(response, dict) else None
        return str(arn) if arn else self.execution_id(name)

    def stop(self, execution_id: str, *, error: str, cause: str) -> bool:
        """``StopExecution``; an execution that already ended or never existed returns False."""
        try:
            self._sfn().stop_execution(executionArn=execution_id, error=error, cause=cause)
        except Exception as exc:
            code = _error_code(exc)
            message = _error_message(exc)
            if code == "ExecutionDoesNotExist" or (
                code == "ValidationException" and ("not running" in message or "not in a running state" in message)
            ):
                return False
            raise
        return True

    def status(self, execution_id: str) -> str:
        """``DescribeExecution`` status."""
        try:
            response = self._sfn().describe_execution(executionArn=execution_id)
        except Exception as exc:
            if _error_code(exc) == "ExecutionDoesNotExist":
                raise WorkflowNotFoundError(execution_id) from exc
            raise
        return str(response["status"])

    def execution_id(self, name: str) -> str:
        """The execution ARN for ``name`` under this unqualified state machine."""
        return f"{self._arn.replace(':stateMachine:', ':execution:', 1)}:{name}"


def get_workflow_starter(
    pipeline: str, *, state_machine_arn: str = "", sfn_client: Any | Callable[[], Any] = None
) -> WorkflowStarter:
    """Return the starter for ``pipeline`` on the configured platform.

    Args:
        pipeline: One of :data:`PIPELINES` (the state machine's unprefixed name).
        state_machine_arn: The state machine ARN (AWS only).
        sfn_client: The Step Functions client or a getter for it (AWS only).
    """
    if pipeline not in PIPELINES:
        raise ValueError(f"Unknown pipeline {pipeline!r}")
    if is_onprem():
        starter: WorkflowStarter = importlib.import_module(_TEMPORAL_MODULE).TemporalWorkflowStarter(pipeline)
        return starter
    if not state_machine_arn:
        raise ValueError(f"No state machine ARN configured for {pipeline}")
    if sfn_client is None:
        import boto3

        sfn_client = boto3.client("stepfunctions")
    return StepFunctionsWorkflowStarter(state_machine_arn, sfn_client)


def workflow_configured(state_machine_arn: str) -> bool:
    """Whether a pipeline can be started: always on-prem, with an ARN on AWS."""
    return is_onprem() or bool(state_machine_arn)


class RescanScheduleManager(Protocol):
    """Per-source recurring rescan schedules (on-prem: Temporal Schedules)."""

    def upsert(self, schedule_id: str, expression: str, timezone: str, payload: dict[str, Any]) -> None:
        """Create or replace the schedule that sends ``payload`` to the Sources API on ``expression``."""
        ...

    def delete(self, schedule_id: str) -> bool:
        """Delete the schedule. True when it is gone (or never existed); never raises."""
        ...


def get_rescan_schedule_manager() -> RescanScheduleManager:
    """The on-prem schedule manager. AWS callers keep using EventBridge Scheduler directly."""
    manager: RescanScheduleManager = importlib.import_module(_TEMPORAL_MODULE).TemporalRescanScheduleManager()
    return manager
