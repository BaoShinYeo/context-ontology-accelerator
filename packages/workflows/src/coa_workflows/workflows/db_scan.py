# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``sources-db-scan-pipeline``: discovery, federation, then the enrichment container.

DbUpdateStatusDiscovering -> DbDiscovery -> DbFederation -> DbUpdateStatusEnriching
-> DbEnrichment -> DbUpdateStatusCompleted. A caught failure of a task state runs
the error chain: scan job FAILED, then the source SCAN_FAILED under the scan-run
fence (a refused fence is skipped), then the ``ScanError`` fail state. The scan
reaper receives every TIMED_OUT, ABORTED and FAILED outcome.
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
        TERMINAL_TIMED_OUT,
        Retrier,
        StateError,
        run_execution,
        string_at,
    )
    from coa_workflows.container_tasks import DB_ENRICHMENT_TASK
    from coa_workflows.pipelines import DB_SCAN_PIPELINE
    from coa_workflows.steps import (
        container_environment,
        entered_time,
        invoke,
        load_settings,
        reaper_hook,
        run_container,
        update_item,
    )

SCAN_JOBS_TABLE_ENV = "SOURCE_SCAN_JOBS_TABLE"
SOURCES_TABLE_ENV = "SOURCES_TABLE"

DISCOVERY_TIMEOUT = timedelta(minutes=15)
FEDERATION_TIMEOUT = timedelta(minutes=5)
# Only failures a re-run can fix; PermanentScanError goes straight to the catch.
DISCOVERY_RETRY = Retrier(
    errors=(
        "TransientScanError",
        "Lambda.ServiceException",
        "Lambda.AWSLambdaException",
        "Lambda.SdkClientException",
        "Lambda.TooManyRequestsException",
    ),
    interval=timedelta(seconds=5),
    max_attempts=3,
)
FEDERATION_RETRY = Retrier(interval=timedelta(seconds=5), max_attempts=2)
ENRICHMENT_RETRY = Retrier(errors=(JOB_LAUNCH_ERROR,), interval=timedelta(seconds=30), max_attempts=3)
# The execution timeout sits this far above the enrichment task timeout so the
# catchable States.Timeout on DbEnrichment always fires first.
EXECUTION_TIMEOUT_MARGIN = timedelta(minutes=2)

ENRICHMENT_ENV = {
    "DATASOURCE_ID": "$.datasourceId",
    "SCAN_JOB_ID": "$.scanJobId",
    "SCAN_JOB_SK": "$.scanJobSK",
    "NAMESPACE_ID": "$.namespaceId",
    "NAMESPACE_LANGUAGE": "$.namespaceLanguage",
    "SCAN_TYPE": "$.scanType",
    "IS_RESCAN": "$.isRescan",
    "RESCAN_REVIEW_NEEDED": "$.discoveryResult.Payload.reviewNeeded",
}


@workflow.defn(name=DB_SCAN_PIPELINE)
class DbScanWorkflow:
    """The database scan state machine."""

    @workflow.run
    async def run(self, execution_input: dict[str, Any]) -> dict[str, Any]:
        """Run one scan job; the input is the db-scan trigger's StartExecution input."""
        settings = await load_settings()
        enrichment_timeout = timedelta(minutes=float(settings["db_scan_enrichment_timeout_minutes"]))
        return await run_execution(
            lambda: self._scan(dict(execution_input), enrichment_timeout),
            timeout=enrichment_timeout + EXECUTION_TIMEOUT_MARGIN,
            on_terminal=reaper_hook("scan_reaper", DB_SCAN_PIPELINE, execution_input),
            terminal_statuses=frozenset({TERMINAL_TIMED_OUT, TERMINAL_ABORTED, TERMINAL_FAILED}),
        )

    async def _scan(self, state: dict[str, Any], enrichment_timeout: timedelta) -> dict[str, Any]:
        await self._scan_job_status(state, "DISCOVERING")
        try:
            discovery = await invoke("db_discovery", state, timeout=DISCOVERY_TIMEOUT, retriers=[DISCOVERY_RETRY])
            # A LambdaInvoke without payloadResponseOnly stores the whole envelope.
            state["discoveryResult"] = {"Payload": discovery}
            federation = await invoke("db_federation", state, timeout=FEDERATION_TIMEOUT, retriers=[FEDERATION_RETRY])
            state["federationResult"] = {"Payload": federation}
        except StateError as err:
            await self._error_chain(state, err)
        await self._scan_job_status(state, "ENRICHING")
        try:
            state["enrichmentResult"] = await run_container(
                DB_ENRICHMENT_TASK,
                "DbEnrichment",
                environment=container_environment(state, ENRICHMENT_ENV),
                timeout=enrichment_timeout,
                retriers=[ENRICHMENT_RETRY],
            )
        except StateError as err:
            await self._error_chain(state, err)
        await self._scan_job_status(state, "COMPLETED")
        return state

    async def _scan_job_status(self, state: dict[str, Any], status: str) -> None:
        await update_item(
            SCAN_JOBS_TABLE_ENV,
            {"PK": string_at(state, "$.scanJobPK"), "SK": string_at(state, "$.scanJobSK")},
            {"status": status, "updatedAt": entered_time()},
        )

    async def _error_chain(self, state: dict[str, Any], err: StateError) -> None:
        state["error"] = err.to_state()
        await self._scan_job_status(state, "FAILED")
        scan_job_sk = string_at(state, "$.scanJobSK")
        try:
            # Same expression as SCAN_RUN_FENCE in coa_sources/database/scan_run.py.
            await update_item(
                SOURCES_TABLE_ENV,
                {"PK": f"NS#{string_at(state, '$.namespaceId')}", "SK": f"SRC#{string_at(state, '$.sourceId')}"},
                {"status": "SCAN_FAILED", "updatedAt": entered_time(), "lastScanJobId": scan_job_sk},
                condition="attribute_exists(PK) AND (attribute_not_exists(#run) OR #run <= :run)",
                names={"#run": "currentScanJobId"},
                values={":run": scan_job_sk},
            )
        except StateError as skipped:
            if skipped.error != CONDITIONAL_CHECK_FAILED:
                raise
            state["sourceStatusSkipped"] = skipped.to_state()
        raise ApplicationError("Scan pipeline failed", type="ScanError", non_retryable=True)
