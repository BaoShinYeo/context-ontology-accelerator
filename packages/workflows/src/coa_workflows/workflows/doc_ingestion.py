# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``sources-doc-ingestion-pipeline``: preprocessing, then the KG build container.

DocUpdateStatusIngesting -> SourcesPreProcessing -> SourcesStagingPrefix ->
SourcesKGBuild. Every source write is under the run fence (the source still owns
this run and generation, uncancelled). The KG-build task commits COMPLETED
itself, so the workflow has no success write. A caught task failure writes
SCAN_FAILED unless the task already recorded its own reason; the scan reaper
receives every terminal status, which also releases the admission slot.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from coa_workflows.asl import (
        CONDITIONAL_CHECK_FAILED,
        JOB_LAUNCH_ERROR,
        TERMINAL_ABORTED,
        TERMINAL_FAILED,
        TERMINAL_SUCCEEDED,
        TERMINAL_TIMED_OUT,
        Retrier,
        StateError,
        run_execution,
        string_at,
    )
    from coa_workflows.container_tasks import DOC_PREPROCESSING_TASK, KG_BUILD_TASK
    from coa_workflows.pipelines import DOC_INGESTION_PIPELINE
    from coa_workflows.steps import container_environment, entered_time, reaper_hook, run_container, update_item

SOURCES_TABLE_ENV = "SOURCES_TABLE"
EXECUTION_TIMEOUT = timedelta(hours=24)
PREPROCESSING_TIMEOUT = timedelta(hours=8)
# Launch and monitoring failures only: retrying an application failure would
# bill every vision page again.
CONTAINER_LAUNCH_RETRY = Retrier(errors=(JOB_LAUNCH_ERROR,), interval=timedelta(seconds=30), max_attempts=3)
# A refused condition is the expected outcome and is never retried; anything
# else is, since nothing else moves a document source out of SCANNING.
FAILED_WRITE_RETRIERS = (
    Retrier(errors=(CONDITIONAL_CHECK_FAILED,), max_attempts=0),
    Retrier(interval=timedelta(seconds=2), max_attempts=3),
)

RUN_FENCE_NAMES = {"#r": "currentRunId", "#g": "ingestionGeneration", "#c": "cancellationState"}
RUN_FENCE_CONDITION = "#r = :r AND #g = :g AND #c = :none"

PREPROCESSING_ENV = {
    "DOC_SOURCE_ID": "$.doc_source_id",
    "NAMESPACE_ID": "$.namespace_id",
    "S3_PREFIXES": "$.s3_prefixes_csv",
    "PDF_TEXT_EXTRACTION": "$.extraction_config.pdf_text_extraction",
    "ENABLE_TABLE_EXTRACTION": "$.extraction_config.enable_table_extraction",
    "SOURCE_BUCKET_ARN": "$.source_bucket_arn_str",
    "ROLE_ARN": "$.role_arn_str",
    "RUN_ID": "$.run_id",
    "INGESTION_GENERATION": "$.ingestion_generation",
}
KG_BUILD_ENV = {
    "DOC_SOURCE_ID": "$.doc_source_id",
    "NAMESPACE_ID": "$.namespace_id",
    "NAMESPACE_LANGUAGE": "$.namespace_language",
    "TENANT_ID": "$.tenant_id",
    "RUN_ID": "$.run_id",
    "INGESTION_GENERATION": "$.ingestion_generation",
    "STAGING_PREFIX": "$.preprocessResult.staging_prefix",
    **{
        name: f"$.extraction_config.{name.lower()}"
        for name in (
            "EXTRACTION_MODE",
            "USE_BATCH_INFERENCE",
            "ENABLE_VERSIONING",
            "ENABLE_PROPOSITION_EXTRACTION",
            "INFER_ENTITY_CLASSIFICATIONS",
            "PREFERRED_ENTITY_CLASSIFICATIONS",
            "PREFERRED_TOPICS",
            "ENABLE_TABLE_EXTRACTION",
            "CHUNK_SIZE",
            "CHUNK_OVERLAP",
            "BEDROCK_MODEL_ARN",
            "DELETE_PREV_VERSIONS",
            "ONTOLOGY_S3_URI",
            "ONTOLOGY_AUTHORITY",
        )
    },
}


@workflow.defn(name=DOC_INGESTION_PIPELINE)
class DocIngestionWorkflow:
    """The document ingestion state machine."""

    @workflow.run
    async def run(self, execution_input: dict[str, Any]) -> dict[str, Any]:
        """Run one ingestion run; the input is the ingestion trigger's StartExecution input."""
        return await run_execution(
            lambda: self._ingest(dict(execution_input)),
            timeout=EXECUTION_TIMEOUT,
            on_terminal=reaper_hook("scan_reaper", DOC_INGESTION_PIPELINE, execution_input),
            terminal_statuses=frozenset({TERMINAL_SUCCEEDED, TERMINAL_TIMED_OUT, TERMINAL_ABORTED, TERMINAL_FAILED}),
        )

    async def _ingest(self, state: dict[str, Any]) -> dict[str, Any]:
        # Only a run that has not started yet may enter SCANNING.
        await self._source_status(state, "SCANNING", expected_status="REGISTERED")
        try:
            await run_container(
                DOC_PREPROCESSING_TASK,
                "SourcesPreProcessing",
                environment=container_environment(state, PREPROCESSING_ENV),
                timeout=PREPROCESSING_TIMEOUT,
                retriers=[CONTAINER_LAUNCH_RETRY],
            )
        except StateError as err:
            await self._error_chain(state, err)
        # Must equal the prefix the preprocessing task builds from the same ids.
        state["preprocessResult"] = {
            "staging_prefix": (
                f"{string_at(state, '$.namespace_id')}/staging/"
                f"{string_at(state, '$.doc_source_id')}/{string_at(state, '$.run_id')}/"
            )
        }
        try:
            state["kgBuildResult"] = await run_container(
                KG_BUILD_TASK,
                "SourcesKGBuild",
                environment=container_environment(state, KG_BUILD_ENV),
                timeout=EXECUTION_TIMEOUT,
                retriers=[CONTAINER_LAUNCH_RETRY],
            )
        except StateError as err:
            await self._error_chain(state, err)
        return state

    async def _source_status(
        self,
        state: dict[str, Any],
        status: str,
        *,
        expected_status: str | None = None,
        error_message: str | None = None,
        retriers: tuple[Retrier, ...] = (),
    ) -> None:
        fields: dict[str, Any] = {"status": status, "updatedAt": entered_time()}
        names = dict(RUN_FENCE_NAMES)
        values: dict[str, Any] = {
            ":r": string_at(state, "$.run_id"),
            ":g": int(string_at(state, "$.ingestion_generation")),
            ":none": "NONE",
        }
        condition = RUN_FENCE_CONDITION
        if expected_status is not None:
            names["#s"] = "status"
            values[":expected"] = expected_status
            condition += " AND #s = :expected"
        if error_message is not None:
            fields["errorMessage"] = error_message
            # Not over a run that already committed, nor a reason the KG-build
            # task wrote (it sets SCAN_FAILED itself), nor a deleted source.
            names["#s"] = "status"
            names["#committed"] = "committedRunId"
            values[":s"] = status
            condition += (
                " AND (attribute_not_exists(#committed) OR #committed <> :r) AND (attribute_exists(PK) AND #s <> :s)"
            )
        await update_item(
            SOURCES_TABLE_ENV,
            {"PK": f"NS#{string_at(state, '$.namespace_id')}", "SK": f"SRC#{string_at(state, '$.doc_source_id')}"},
            fields,
            condition=condition,
            names=names,
            values=values,
            retriers=retriers,
        )

    async def _error_chain(self, state: dict[str, Any], err: StateError) -> None:
        state["error"] = err.to_state()
        try:
            await self._source_status(state, "SCAN_FAILED", error_message=err.reason, retriers=FAILED_WRITE_RETRIERS)
        except StateError as kept:
            if kept.error != CONDITIONAL_CHECK_FAILED:
                raise
            state["failureReasonKept"] = kept.to_state()
        raise ApplicationError("Ingestion pipeline failed", type="IngestionError", non_retryable=True)
