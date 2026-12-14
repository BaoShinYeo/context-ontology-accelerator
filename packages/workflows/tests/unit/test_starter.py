# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""TemporalWorkflowStarter against the time-skipping test server."""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta
from typing import Any

import pytest
from coa_common.workflow_starter import (
    ABORTED,
    RUNNING,
    SUCCEEDED,
    WorkflowAlreadyStartedError,
    WorkflowNotFoundError,
)
from coa_workflows import starter as starter_mod
from coa_workflows.starter import TemporalWorkflowStarter
from temporalio import workflow
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

pytestmark = pytest.mark.unit


@workflow.defn(name="starter-test-wait", sandboxed=False)
class _WaitWorkflow:
    def __init__(self) -> None:
        self._release = False

    @workflow.signal
    def release(self) -> None:
        self._release = True

    @workflow.run
    async def run(self, execution_input: dict[str, Any]) -> dict[str, Any]:
        await workflow.wait_condition(lambda: self._release, timeout=timedelta(hours=1))
        return execution_input


class _EnvRunner:
    """Runs the starter's coroutines on the test's own event loop thread pool."""

    def __init__(self, env: WorkflowEnvironment, loop: asyncio.AbstractEventLoop) -> None:
        self._env = env
        self._loop = loop

    def run(self, coro: Any) -> Any:
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result(timeout=30)

    async def client(self) -> Any:
        return self._env.client


def test_status_mapping() -> None:
    from temporalio.client import WorkflowExecutionStatus as S

    assert starter_mod._status_name(S.COMPLETED) == SUCCEEDED
    assert starter_mod._status_name(S.TERMINATED) == ABORTED
    assert starter_mod._status_name(S.CONTINUED_AS_NEW) == RUNNING


@pytest.mark.asyncio(loop_scope="session")
async def test_start_reuses_running_rejects_closed_and_stops(temporal_env: WorkflowEnvironment) -> None:
    queue = f"starter-{uuid.uuid4()}"
    loop = asyncio.get_running_loop()
    starter = TemporalWorkflowStarter("starter-test-wait", runner=_EnvRunner(temporal_env, loop))  # type: ignore[arg-type]
    name = f"wf-{uuid.uuid4()}"

    def call(fn: Any, *args: Any, **kwargs: Any) -> Any:
        return loop.run_in_executor(None, lambda: fn(*args, **kwargs))

    import os

    os.environ[starter_mod.TASK_QUEUE_ENV] = queue
    try:
        async with Worker(temporal_env.client, task_queue=queue, workflows=[_WaitWorkflow]):
            assert await call(starter.start, name, {"a": 1}) == name
            assert await call(starter.start, name, {"a": 1}) == name
            assert await call(starter.status, name) == RUNNING
            assert await call(starter.stop, name, error="E", cause="c") is True
            await asyncio.sleep(0.5)
            assert await call(starter.status, name) == ABORTED
            assert await call(starter.stop, name, error="E", cause="c") is False
            with pytest.raises(WorkflowAlreadyStartedError):
                await call(starter.start, name, {"a": 1})
            with pytest.raises(WorkflowNotFoundError):
                await call(starter.status, f"missing-{uuid.uuid4()}")
            assert starter.execution_id(name) == name
    finally:
        os.environ.pop(starter_mod.TASK_QUEUE_ENV, None)
