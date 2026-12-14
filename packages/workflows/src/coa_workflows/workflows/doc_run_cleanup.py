# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``sources-doc-run-cleanup``: remove one stopped ingestion run.

DocRunCleanupQuiescence -> SourcesDocRunGraphCleanup -> SourcesDocRunDeleteStaging
-> SourcesDocRunFinalizeStop. Any caught failure runs ``fail_stop`` (STOP_FAILED)
and ends in ``RunCleanupFailed``; the run-cleanup handler, as reaper, receives
every TIMED_OUT, ABORTED and FAILED outcome, so STOPPING always ends. Every
source write is fenced in the handler on the source still STOPPING this run
under this cleanup attempt.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from coa_workflows.asl import (
        JOB_LAUNCH_ERROR,
        STATES_TASK_FAILED,
        TERMINAL_ABORTED,
        TERMINAL_FAILED,
        TERMINAL_TIMED_OUT,
        Retrier,
        StateError,
        number_at,
        run_execution,
        string_at,
        worst_case_seconds,
    )
    from coa_workflows.container_tasks import KG_BUILD_TASK
    from coa_workflows.pipelines import DOC_RUN_CLEANUP_PIPELINE
    from coa_workflows.steps import container_environment, invoke, load_settings, reaper_hook, run_container

CLEANUP_STEP_TIMEOUT = timedelta(minutes=5)
GRAPH_CLEANUP_TIMEOUT = timedelta(minutes=90)
CATCH_ALL_RETRY = Retrier(interval=timedelta(seconds=2), max_attempts=3)
# What LambdaInvoke adds for the invoke's own service errors; it only enters
# the derived execution timeout, so the two platforms time out alike.
LAMBDA_SERVICE_RETRY = Retrier(interval=timedelta(seconds=2), max_attempts=6)
CONTAINER_LAUNCH_RETRY = Retrier(errors=(JOB_LAUNCH_ERROR,), interval=timedelta(seconds=30), max_attempts=3)
# The task verifies with its own retries; one more run covers a transient
# graph-store failure before the stop is reported failed.
GRAPH_TASK_FAILED_RETRY = Retrier(errors=(STATES_TASK_FAILED,), interval=timedelta(seconds=60), max_attempts=1)
# A run stopped during preprocessing can keep writing staging until its task
# exits; these retries (1 + 2 + 4 + 8 + 16 minutes) repeat the delete meanwhile.
STAGING_NOT_EMPTY_RETRY = Retrier(errors=("StagingNotEmptyError",), interval=timedelta(minutes=1), max_attempts=5)

GRAPH_CLEANUP_COMMAND = ["python", "-m", "coa_sources.documents.kg_build.run_graph_cleanup"]
GRAPH_CLEANUP_ENV = {
    "DOC_SOURCE_ID": "$.doc_source_id",
    "NAMESPACE_ID": "$.namespace_id",
    "TENANT_ID": "$.tenant_id",
    "CLEANUP_RUN_ID": "$.run_id",
}
GRAPH_ENDPOINT_ENV = ("NEPTUNE_ENDPOINT", "OPENSEARCH_ENDPOINT")


def execution_timeout(quiescence_seconds: float) -> timedelta:
    """Longer than the states' combined worst case, so a state always times out first."""
    return timedelta(
        seconds=quiescence_seconds
        + worst_case_seconds(GRAPH_CLEANUP_TIMEOUT, [GRAPH_TASK_FAILED_RETRY], [CONTAINER_LAUNCH_RETRY])
        + worst_case_seconds(CLEANUP_STEP_TIMEOUT, [STAGING_NOT_EMPTY_RETRY, CATCH_ALL_RETRY], [LAMBDA_SERVICE_RETRY])
        + 2 * worst_case_seconds(CLEANUP_STEP_TIMEOUT, [CATCH_ALL_RETRY], [LAMBDA_SERVICE_RETRY])
        + timedelta(minutes=10).total_seconds()
    )


@workflow.defn(name=DOC_RUN_CLEANUP_PIPELINE)
class DocRunCleanupWorkflow:
    """The document run cleanup state machine."""

    @workflow.run
    async def run(self, execution_input: dict[str, Any]) -> dict[str, Any]:
        """Clean up one stopped run; the input is the Sources API's stop-cleanup input."""
        settings = await load_settings()
        quiescence = timedelta(seconds=float(settings["run_cleanup_quiescence_seconds"]))
        return await run_execution(
            lambda: self._cleanup(dict(execution_input), quiescence),
            timeout=execution_timeout(quiescence.total_seconds()),
            on_terminal=reaper_hook("doc_run_cleanup", DOC_RUN_CLEANUP_PIPELINE, execution_input),
            terminal_statuses=frozenset({TERMINAL_TIMED_OUT, TERMINAL_ABORTED, TERMINAL_FAILED}),
        )

    def _target(self, state: dict[str, Any]) -> dict[str, Any]:
        return {
            "namespace_id": string_at(state, "$.namespace_id"),
            "doc_source_id": string_at(state, "$.doc_source_id"),
            "run_id": string_at(state, "$.run_id"),
            "ingestion_generation": number_at(state, "$.ingestion_generation"),
            "cleanup_attempt": number_at(state, "$.cleanup_attempt"),
        }

    async def _step(self, state: dict[str, Any], payload: dict[str, Any], retriers: list[Retrier]) -> None:
        await invoke(
            "doc_run_cleanup",
            {**self._target(state), **payload},
            timeout=CLEANUP_STEP_TIMEOUT,
            retriers=[*retriers, CATCH_ALL_RETRY],
        )

    async def _cleanup(self, state: dict[str, Any], quiescence: timedelta) -> dict[str, Any]:
        # Outlasts the stopped KG task's heartbeat self-fence, so it has exited
        # before its rows are read.
        await workflow.sleep(quiescence)
        try:
            await run_container(
                KG_BUILD_TASK,
                "SourcesDocRunGraphCleanup",
                command=GRAPH_CLEANUP_COMMAND,
                environment=container_environment(state, GRAPH_CLEANUP_ENV),
                inherit_env=GRAPH_ENDPOINT_ENV,
                timeout=GRAPH_CLEANUP_TIMEOUT,
                retriers=[CONTAINER_LAUNCH_RETRY, GRAPH_TASK_FAILED_RETRY],
            )
            await self._step(
                state,
                {"action": "delete_staging", "bucket_name": string_at(state, "$.bucket_name")},
                [STAGING_NOT_EMPTY_RETRY],
            )
            await self._step(
                state, {"action": "finalize_stop", "stop_requested_at": string_at(state, "$.stop_requested_at")}, []
            )
        except StateError as err:
            state["error"] = err.to_state()
            await self._step(state, {"action": "fail_stop", "error": err.to_state()}, [])
            raise ApplicationError(
                "The stopped run's data could not be removed; the source is STOP_FAILED",
                type="RunCleanupFailed",
                non_retryable=True,
            ) from None
        return state
