# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``sources-doc-deletion-pipeline``: S3 cleanup, graph cleanup, then the source record.

SourcesDocCleanupS3 -> SourcesDocGraphCleanup -> SourcesDocDeleteDdbRecord. Any
caught failure writes DELETE_FAILED and ends in ``DeletionError``. Both source
writes carry the deletion fence: the source is still DELETING under this
execution's ``deletion_run_id``, so a late failure of an earlier attempt cannot
overwrite or remove a retried one.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from coa_workflows.asl import JOB_LAUNCH_ERROR, Retrier, StateError, run_execution, string_at
    from coa_workflows.container_tasks import KG_BUILD_TASK
    from coa_workflows.pipelines import DOC_DELETION_PIPELINE
    from coa_workflows.steps import container_environment, delete_item, entered_time, invoke, run_container, update_item

SOURCES_TABLE_ENV = "SOURCES_TABLE"
EXECUTION_TIMEOUT = timedelta(hours=2)
S3_CLEANUP_TIMEOUT = timedelta(minutes=5)
S3_CLEANUP_RETRY = Retrier(interval=timedelta(seconds=2), max_attempts=3)
CONTAINER_LAUNCH_RETRY = Retrier(errors=(JOB_LAUNCH_ERROR,), interval=timedelta(seconds=30), max_attempts=3)
GRAPH_CLEANUP_COMMAND = ["python", "-m", "coa_sources.documents.kg_build.graph_cleanup"]
GRAPH_CLEANUP_ENV = {"DOC_SOURCE_ID": "$.doc_source_id", "NAMESPACE_ID": "$.namespace_id", "TENANT_ID": "$.tenant_id"}
# Stack values the CDK put in the container override.
GRAPH_ENDPOINT_ENV = ("NEPTUNE_ENDPOINT", "OPENSEARCH_ENDPOINT")

DELETION_FENCE = "#s = :deleting AND #dr = :delete_run"
DELETION_FENCE_NAMES = {"#s": "status", "#dr": "deletionRunId"}


@workflow.defn(name=DOC_DELETION_PIPELINE)
class DocDeletionWorkflow:
    """The document source deletion state machine."""

    @workflow.run
    async def run(self, execution_input: dict[str, Any]) -> dict[str, Any]:
        """Delete one document source; the input is the Sources API's StartExecution input."""
        return await run_execution(lambda: self._delete(dict(execution_input)), timeout=EXECUTION_TIMEOUT)

    async def _delete(self, state: dict[str, Any]) -> dict[str, Any]:
        try:
            payload = await invoke("doc_s3_cleanup", state, timeout=S3_CLEANUP_TIMEOUT, retriers=[S3_CLEANUP_RETRY])
            state["cleanupResult"] = {
                field: string_at({"Payload": payload}, f"$.Payload.{field}")
                for field in ("namespace_id", "doc_source_id", "tenant_id")
            }
        except StateError as err:
            await self._error_chain(state, err)
        try:
            state["graphCleanupResult"] = await run_container(
                KG_BUILD_TASK,
                "SourcesDocGraphCleanup",
                command=GRAPH_CLEANUP_COMMAND,
                environment=container_environment(state, GRAPH_CLEANUP_ENV),
                inherit_env=GRAPH_ENDPOINT_ENV,
                timeout=EXECUTION_TIMEOUT,
                retriers=[CONTAINER_LAUNCH_RETRY],
            )
        except StateError as err:
            await self._error_chain(state, err)
        try:
            await delete_item(
                SOURCES_TABLE_ENV,
                self._key(state),
                condition=DELETION_FENCE,
                names=DELETION_FENCE_NAMES,
                values=self._fence_values(state),
            )
        except StateError as err:
            await self._error_chain(state, err)
        return state

    def _key(self, state: dict[str, Any]) -> dict[str, str]:
        return {"PK": f"NS#{string_at(state, '$.namespace_id')}", "SK": f"SRC#{string_at(state, '$.doc_source_id')}"}

    def _fence_values(self, state: dict[str, Any]) -> dict[str, Any]:
        return {":deleting": "DELETING", ":delete_run": string_at(state, "$.deletion_run_id")}

    async def _error_chain(self, state: dict[str, Any], err: StateError) -> None:
        state["error"] = err.to_state()
        await update_item(
            SOURCES_TABLE_ENV,
            self._key(state),
            {"status": "DELETE_FAILED", "updatedAt": entered_time(), "errorMessage": err.reason},
            condition=DELETION_FENCE,
            names=DELETION_FENCE_NAMES,
            values=self._fence_values(state),
        )
        raise ApplicationError("Deletion pipeline failed", type="DeletionError", non_retryable=True)
