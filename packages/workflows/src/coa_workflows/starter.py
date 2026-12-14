# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Temporal implementation of :mod:`coa_common.workflow_starter`.

The execution name is the workflow ID. A start whose ID belongs to a running
workflow returns it (``USE_EXISTING``); one whose ID belongs to a closed
workflow raises :class:`WorkflowAlreadyStartedError` (``REJECT_DUPLICATE``),
as Step Functions does for a reused execution name.

Callers are synchronous Lambda handlers, so every call runs on one background
event loop that keeps a single client connection for the process.
"""

from __future__ import annotations

import asyncio
import os
import threading
from collections.abc import Coroutine
from typing import Any, TypeVar

import structlog
from coa_common.workflow_starter import (
    ABORTED,
    FAILED,
    RUNNING,
    SUCCEEDED,
    TIMED_OUT,
    WorkflowAlreadyStartedError,
    WorkflowNotFoundError,
    WorkflowServiceError,
)

logger = structlog.get_logger(__name__)

ADDRESS_ENV = "COA_TEMPORAL_ADDRESS"
NAMESPACE_ENV = "COA_TEMPORAL_NAMESPACE"
TASK_QUEUE_ENV = "COA_TEMPORAL_TASK_QUEUE"
DEFAULT_TASK_QUEUE = "coa-main"
_CALL_TIMEOUT_S = 30.0

T = TypeVar("T")


def temporal_address() -> str:
    """``COA_TEMPORAL_ADDRESS`` (``host:port`` of the frontend)."""
    return os.environ.get(ADDRESS_ENV, "localhost:7233")


def temporal_namespace() -> str:
    """``COA_TEMPORAL_NAMESPACE`` (default ``default``)."""
    return os.environ.get(NAMESPACE_ENV, "default")


def task_queue() -> str:
    """``COA_TEMPORAL_TASK_QUEUE``: the queue the worker polls."""
    return os.environ.get(TASK_QUEUE_ENV, DEFAULT_TASK_QUEUE)


class _Runner:
    """A daemon thread running one event loop, plus the Temporal client it owns."""

    def __init__(self) -> None:
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name="temporal-client", daemon=True)
        self._thread.start()
        self._client: Any = None
        self._lock = asyncio.Lock()

    def run(self, coro: Coroutine[Any, Any, T]) -> T:
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result(timeout=_CALL_TIMEOUT_S)

    async def client(self) -> Any:
        async with self._lock:
            if self._client is None:
                from temporalio.client import Client

                self._client = await Client.connect(temporal_address(), namespace=temporal_namespace())
            return self._client


_runner: _Runner | None = None
_runner_lock = threading.Lock()


def _get_runner() -> _Runner:
    global _runner
    with _runner_lock:
        if _runner is None:
            _runner = _Runner()
        return _runner


def _status_name(status: Any) -> str:
    from temporalio.client import WorkflowExecutionStatus as S

    return {
        S.RUNNING: RUNNING,
        S.CONTINUED_AS_NEW: RUNNING,
        S.COMPLETED: SUCCEEDED,
        S.FAILED: FAILED,
        S.TIMED_OUT: TIMED_OUT,
        S.CANCELED: ABORTED,
        S.TERMINATED: ABORTED,
    }.get(status, RUNNING)


def _is_not_found(exc: BaseException) -> bool:
    from temporalio.service import RPCError, RPCStatusCode

    return isinstance(exc, RPCError) and exc.status == RPCStatusCode.NOT_FOUND


class TemporalWorkflowStarter:
    """One pipeline's executions as Temporal workflows of the same type name."""

    def __init__(self, pipeline: str, *, runner: _Runner | None = None) -> None:
        """Bind to the workflow type ``pipeline``."""
        self._pipeline = pipeline
        self._runner = runner

    def _run(self, coro: Coroutine[Any, Any, T]) -> T:
        return (self._runner or _get_runner()).run(coro)

    async def _client(self) -> Any:
        return await (self._runner or _get_runner()).client()

    def start(self, name: str, execution_input: dict[str, Any]) -> str:
        """Start workflow ``name``; return its ID (the existing one if it is running)."""
        from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
        from temporalio.exceptions import WorkflowAlreadyStartedError as TemporalAlreadyStarted
        from temporalio.service import RPCError

        async def start() -> str:
            client = await self._client()
            handle = await client.start_workflow(
                self._pipeline,
                execution_input,
                id=name,
                task_queue=task_queue(),
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            )
            return str(handle.id)

        try:
            workflow_id = self._run(start())
        except TemporalAlreadyStarted as exc:
            raise WorkflowAlreadyStartedError(name) from exc
        except RPCError as exc:
            raise WorkflowServiceError(f"Temporal refused to start {name}: {exc}") from exc
        logger.info("workflow_started", pipeline=self._pipeline, workflow_id=workflow_id)
        return workflow_id

    def stop(self, execution_id: str, *, error: str, cause: str) -> bool:
        """Cancel a running workflow, so its reaper hook runs; False when it is closed or absent."""
        from temporalio.service import RPCError

        async def stop() -> bool:
            client = await self._client()
            handle = client.get_workflow_handle(execution_id)
            description = await handle.describe()
            if _status_name(description.status) != RUNNING:
                return False
            await handle.cancel()
            return True

        try:
            stopped = self._run(stop())
        except RPCError as exc:
            if _is_not_found(exc):
                return False
            raise WorkflowServiceError(f"Temporal refused to stop {execution_id}: {exc}") from exc
        if stopped:
            logger.info("workflow_stop_requested", workflow_id=execution_id, error=error, cause=cause)
        return stopped

    def status(self, execution_id: str) -> str:
        """Step Functions status of the workflow."""
        from temporalio.service import RPCError

        async def describe() -> Any:
            client = await self._client()
            return await client.get_workflow_handle(execution_id).describe()

        try:
            description = self._run(describe())
        except RPCError as exc:
            if _is_not_found(exc):
                raise WorkflowNotFoundError(execution_id) from exc
            raise WorkflowServiceError(f"Temporal could not describe {execution_id}: {exc}") from exc
        return _status_name(description.status)

    def execution_id(self, name: str) -> str:
        """The workflow ID is the execution name."""
        return name


class TemporalRescanScheduleManager:
    """Recurring rescans as Temporal Schedules: not implemented yet on onprem.

    ``upsert`` logs and does nothing, so registering a source with a rescan
    schedule still succeeds; rescans must be triggered by hand until then.
    """

    def upsert(self, schedule_id: str, expression: str, timezone: str, payload: dict[str, Any]) -> None:
        """Log that the schedule was not created."""
        logger.warning(
            "rescan_schedule_disabled",
            schedule_id=schedule_id,
            expression=expression,
            reason="Temporal Schedules for rescans are not implemented on onprem yet",
        )

    def delete(self, schedule_id: str) -> bool:
        """Nothing was created, so there is nothing to delete."""
        return True
