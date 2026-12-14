# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Workflow-side task states: Lambda, DynamoDB and container steps.

Activities are addressed by name, so workflow modules never import the
handlers or clients the activities use.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from coa_workflows.asl import (
        SINGLE_ATTEMPT,
        STATES_TIMEOUT,
        Retrier,
        StateError,
        TerminalHook,
        run_step,
        state_error_from,
        string_at,
    )
    from coa_workflows.container_tasks import job_name

DYNAMODB_TIMEOUT = timedelta(seconds=30)
CONTAINER_HEARTBEAT_TIMEOUT = timedelta(minutes=2)
# Only heartbeat timeouts (a lost worker) reach this policy; every task failure
# is non-retryable and handled by the state's ASL retriers.
_CONTAINER_REATTACH = RetryPolicy(initial_interval=timedelta(seconds=10), maximum_interval=timedelta(minutes=1))
_CLEANUP_RETRY = RetryPolicy(initial_interval=timedelta(seconds=2), maximum_attempts=5)
# EventBridge's Lambda target and the async invoke retry a failed reaper; the
# run-cleanup rule sets retryAttempts 4.
_REAPER_RETRY = RetryPolicy(initial_interval=timedelta(seconds=2), maximum_attempts=5)


def container_environment(state: dict[str, Any], paths: dict[str, str]) -> dict[str, str]:
    """Container override environment: each variable read with ``JsonPath.stringAt``."""
    return {name: string_at(state, path) for name, path in paths.items()}


def entered_time() -> str:
    """``$$.State.EnteredTime``: the workflow clock in Step Functions' format."""
    now = workflow.now()
    return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"


async def invoke(handler: str, event: dict[str, Any], *, timeout: timedelta, retriers: Sequence[Retrier] = ()) -> Any:
    """``LambdaInvoke`` of a registered handler (the result is the Lambda payload)."""
    return await run_step(
        lambda _: workflow.execute_activity(
            "invoke_handler",
            args=[handler, event],
            start_to_close_timeout=timeout,
            retry_policy=SINGLE_ATTEMPT,
            summary=handler,
        ),
        retriers,
    )


async def update_item(
    table_env: str,
    key: dict[str, Any],
    fields: dict[str, Any],
    *,
    condition: str | None = None,
    names: dict[str, str] | None = None,
    values: dict[str, Any] | None = None,
    retriers: Sequence[Retrier] = (),
) -> None:
    """``DynamoUpdateItem``: SET ``fields`` under ``condition`` on the table named by ``table_env``."""
    request = {
        "table_env": table_env,
        "key": key,
        "fields": fields,
        "condition": condition,
        "names": names,
        "values": values,
    }
    await run_step(
        lambda _: workflow.execute_activity(
            "ddb_update_item", request, start_to_close_timeout=DYNAMODB_TIMEOUT, retry_policy=SINGLE_ATTEMPT
        ),
        retriers,
    )


async def delete_item(
    table_env: str,
    key: dict[str, Any],
    *,
    condition: str,
    names: dict[str, str],
    values: dict[str, Any],
    retriers: Sequence[Retrier] = (),
) -> None:
    """``DynamoDeleteItem`` under ``condition``."""
    request = {"table_env": table_env, "key": key, "condition": condition, "names": names, "values": values}
    await run_step(
        lambda _: workflow.execute_activity(
            "ddb_delete_item", request, start_to_close_timeout=DYNAMODB_TIMEOUT, retry_policy=SINGLE_ATTEMPT
        ),
        retriers,
    )


async def _stop_container(name: str) -> None:
    try:
        await workflow.execute_activity(
            "delete_container_task", name, start_to_close_timeout=timedelta(minutes=1), retry_policy=_CLEANUP_RETRY
        )
    except ActivityError:
        workflow.logger.error("could not stop container task %s; delete the Job by hand", name)


async def run_container(
    task: str,
    step: str,
    *,
    environment: dict[str, str],
    timeout: timedelta,
    command: list[str] | None = None,
    inherit_env: Sequence[str] = (),
    retriers: Sequence[Retrier] = (),
) -> dict[str, Any]:
    """``EcsRunTask`` with ``RUN_JOB``: run the task's container and wait for it to exit.

    ``timeout`` is the state's ``taskTimeout`` (or, where the state has none,
    the execution's): when it passes the step fails ``States.Timeout`` and the
    container is stopped. ``inherit_env`` names worker variables copied into the
    container when set (stack values the CDK put in the override).
    """
    workflow_id = workflow.info().workflow_id

    async def attempt(number: int) -> dict[str, Any]:
        name = job_name(task, workflow_id, step, number)
        spec = {
            "task": task,
            "job_name": name,
            "workflow_id": workflow_id,
            "environment": environment,
            "command": command,
            "inherit_env": list(inherit_env),
            "timeout_seconds": int(timeout.total_seconds()),
        }
        try:
            result: dict[str, Any] = await workflow.execute_activity(
                "run_container_task",
                spec,
                schedule_to_close_timeout=timeout,
                heartbeat_timeout=CONTAINER_HEARTBEAT_TIMEOUT,
                retry_policy=_CONTAINER_REATTACH,
                summary=f"{task} {name}",
            )
        except BaseException as exc:
            if is_cancelled_exception(exc) or (
                isinstance(exc, ActivityError) and state_error_from(exc).error == STATES_TIMEOUT
            ):
                await _stop_container(name)
            raise
        return result

    return await run_step(attempt, retriers)


def reaper_hook(reaper: str, pipeline: str, execution_input: dict[str, Any]) -> TerminalHook:
    """Terminal hook that hands the execution's outcome to a reaper handler.

    A reaper failure is logged, as the EventBridge rule's DLQ would have held it;
    it never changes the execution's own outcome.
    """

    async def hook(status: str, error: StateError | None) -> None:
        request = {
            "reaper": reaper,
            "pipeline": pipeline,
            "workflow_id": workflow.info().workflow_id,
            "status": status,
            "input": execution_input,
            "error": error.error if error else None,
            "cause": error.reason if error else None,
        }
        try:
            await workflow.execute_activity(
                "reap_execution", request, start_to_close_timeout=timedelta(minutes=1), retry_policy=_REAPER_RETRY
            )
        except ActivityError:
            workflow.logger.error("reaper %s failed for %s execution; reap it by hand", reaper, status)

    return hook


async def load_settings() -> dict[str, Any]:
    """The worker's pipeline settings, recorded in history."""
    settings: dict[str, Any] = await workflow.execute_local_activity(
        "pipeline_settings", start_to_close_timeout=timedelta(seconds=10)
    )
    return settings
