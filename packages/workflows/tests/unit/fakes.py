# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Fake activities registered under the real activity names, recording every call."""

import inspect
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

from temporalio import activity
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

DEFAULT_SETTINGS = {"db_scan_enrichment_timeout_minutes": 120, "run_cleanup_quiescence_seconds": 300}


def fail(error: str, cause: str = "boom") -> ApplicationError:
    """An activity failure carrying a Step Functions error name."""
    return ApplicationError(cause, type=error, non_retryable=True)


@dataclass
class Fakes:
    """Scripted activity behaviour; each script is a list consumed per call (last entry repeats)."""

    handlers: dict[str, list[Any]] = field(default_factory=dict)
    containers: dict[str, list[Any]] = field(default_factory=dict)
    updates: list[Any] = field(default_factory=list)
    deletes: list[Any] = field(default_factory=list)
    settings: dict[str, Any] = field(default_factory=lambda: dict(DEFAULT_SETTINGS))
    calls: list[tuple[str, Any]] = field(default_factory=list)
    reaps: list[dict[str, Any]] = field(default_factory=list)
    stopped: list[str] = field(default_factory=list)
    _counters: dict[str, int] = field(default_factory=dict)

    def _next(self, key: str, script: Sequence[Any]) -> Any:
        if not script:
            return None
        index = self._counters.get(key, 0)
        self._counters[key] = index + 1
        outcome = script[min(index, len(script) - 1)]
        if isinstance(outcome, BaseException):
            raise outcome
        if callable(outcome):
            return outcome()
        return outcome

    def calls_to(self, name: str) -> list[Any]:
        return [payload for called, payload in self.calls if called == name]

    def activities(self) -> list[Callable[..., Any]]:
        @activity.defn(name="invoke_handler")
        async def invoke_handler(name: str, event: dict[str, Any]) -> Any:
            self.calls.append((name, event))
            return self._next(name, self.handlers.get(name, []))

        @activity.defn(name="reap_execution")
        async def reap_execution(request: dict[str, Any]) -> None:
            self.reaps.append(request)

        @activity.defn(name="ddb_update_item")
        async def ddb_update_item(request: dict[str, Any]) -> None:
            self.calls.append(("ddb_update_item", request))
            status = request["fields"].get("status")
            self._next(f"update:{status}", [o for s, o in self.updates if s == status])

        @activity.defn(name="ddb_delete_item")
        async def ddb_delete_item(request: dict[str, Any]) -> None:
            self.calls.append(("ddb_delete_item", request))
            self._next("delete", self.deletes)

        @activity.defn(name="run_container_task")
        async def run_container_task(spec: dict[str, Any]) -> dict[str, Any]:
            self.calls.append(("run_container_task", spec))
            result = self._next(spec["task"], self.containers.get(spec["task"], []))
            if inspect.isawaitable(result):
                result = await result
            return result or {"jobName": spec["job_name"], "status": "SUCCEEDED"}

        @activity.defn(name="delete_container_task")
        async def delete_container_task(name: str) -> None:
            self.stopped.append(name)

        @activity.defn(name="pipeline_settings")
        async def pipeline_settings() -> dict[str, Any]:
            return self.settings

        return [
            invoke_handler,
            reap_execution,
            ddb_update_item,
            ddb_delete_item,
            run_container_task,
            delete_container_task,
            pipeline_settings,
        ]


async def run_workflow(
    env: WorkflowEnvironment, workflow_cls: Any, execution_input: dict[str, Any], fakes: Fakes, workflow_id: str = ""
) -> tuple[Any, BaseException | None]:
    """Execute ``workflow_cls`` against ``fakes``; return (result, failure cause)."""
    task_queue = f"test-{uuid.uuid4()}"
    async with Worker(env.client, task_queue=task_queue, workflows=[workflow_cls], activities=fakes.activities()):
        try:
            result = await env.client.execute_workflow(
                workflow_cls.run, execution_input, id=workflow_id or f"wf-{uuid.uuid4()}", task_queue=task_queue
            )
        except WorkflowFailureError as exc:
            return None, exc.cause
    return result, None
