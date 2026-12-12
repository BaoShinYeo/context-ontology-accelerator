# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from coa_workflows.asl import CONDITIONAL_CHECK_FAILED, JOB_LAUNCH_ERROR, STATES_RUNTIME, STATES_TIMEOUT
from coa_workflows.workflows.db_scan import DbScanWorkflow
from temporalio.exceptions import ApplicationError

from .fakes import Fakes, fail, run_workflow

pytestmark = [pytest.mark.unit, pytest.mark.asyncio(loop_scope="session")]

INPUT = {
    "datasourceId": "DS#src-1",
    "scanJobId": "SCAN#2026-12-12T00:00:00Z",
    "namespaceId": "ns-1",
    "scanType": "full",
    "scanJobPK": "SRC#src-1",
    "scanJobSK": "2026-12-12T00:00:00Z",
    "sourceId": "src-1",
    "runId": "run-1",
    "isRescan": "false",
    "hadOpenRescan": "false",
    "namespaceLanguage": "en",
}
DISCOVERY_OK = {"tablesDiscovered": 3, "reviewNeeded": "true"}


def statuses(fakes: Fakes) -> list[str]:
    return [r["fields"]["status"] for r in fakes.calls_to("ddb_update_item")]


async def test_happy_path_runs_every_state_in_order(temporal_env):
    fakes = Fakes(handlers={"db_discovery": [DISCOVERY_OK], "db_federation": [{"provisioned": True}]})

    result, failure = await run_workflow(temporal_env, DbScanWorkflow, INPUT, fakes)

    assert failure is None
    assert statuses(fakes) == ["DISCOVERING", "ENRICHING", "COMPLETED"]
    assert [name for name, _ in fakes.calls] == [
        "ddb_update_item",
        "db_discovery",
        "db_federation",
        "ddb_update_item",
        "run_container_task",
        "ddb_update_item",
    ]
    assert result["discoveryResult"] == {"Payload": DISCOVERY_OK}
    # Federation receives the state accumulated so far, as a LambdaInvoke does.
    assert fakes.calls_to("db_federation")[0]["discoveryResult"] == {"Payload": DISCOVERY_OK}
    spec = fakes.calls_to("run_container_task")[0]
    assert spec["task"] == "db-enrichment"
    assert spec["timeout_seconds"] == 120 * 60
    assert spec["environment"] == {
        "DATASOURCE_ID": "DS#src-1",
        "SCAN_JOB_ID": "SCAN#2026-12-12T00:00:00Z",
        "SCAN_JOB_SK": "2026-12-12T00:00:00Z",
        "NAMESPACE_ID": "ns-1",
        "NAMESPACE_LANGUAGE": "en",
        "SCAN_TYPE": "full",
        "IS_RESCAN": "false",
        "RESCAN_REVIEW_NEEDED": "true",
    }
    update = fakes.calls_to("ddb_update_item")[0]
    assert update["table_env"] == "SOURCE_SCAN_JOBS_TABLE"
    assert update["key"] == {"PK": "SRC#src-1", "SK": "2026-12-12T00:00:00Z"}
    assert update["fields"]["updatedAt"].endswith("Z")
    assert fakes.reaps == []


async def test_transient_discovery_error_is_retried_three_times_then_caught(temporal_env):
    fakes = Fakes(handlers={"db_discovery": [fail("TransientScanError")]})

    _, failure = await run_workflow(temporal_env, DbScanWorkflow, INPUT, fakes)

    assert len(fakes.calls_to("db_discovery")) == 4
    assert isinstance(failure, ApplicationError)
    assert failure.type == "ScanError"
    assert statuses(fakes) == ["DISCOVERING", "FAILED", "SCAN_FAILED"]
    source_write = fakes.calls_to("ddb_update_item")[-1]
    assert source_write["table_env"] == "SOURCES_TABLE"
    assert source_write["key"] == {"PK": "NS#ns-1", "SK": "SRC#src-1"}
    assert source_write["fields"]["lastScanJobId"] == "2026-12-12T00:00:00Z"
    assert source_write["condition"] == "attribute_exists(PK) AND (attribute_not_exists(#run) OR #run <= :run)"
    assert [r["status"] for r in fakes.reaps] == ["FAILED"]
    assert fakes.reaps[0]["reaper"] == "scan_reaper"
    assert fakes.reaps[0]["input"] == INPUT


async def test_permanent_discovery_error_is_not_retried(temporal_env):
    fakes = Fakes(handlers={"db_discovery": [fail("PermanentScanError")]})

    _, failure = await run_workflow(temporal_env, DbScanWorkflow, INPUT, fakes)

    assert len(fakes.calls_to("db_discovery")) == 1
    assert failure.type == "ScanError"


async def test_federation_retries_any_error_twice(temporal_env):
    fakes = Fakes(handlers={"db_discovery": [DISCOVERY_OK], "db_federation": [fail("RuntimeError")]})

    _, failure = await run_workflow(temporal_env, DbScanWorkflow, INPUT, fakes)

    assert len(fakes.calls_to("db_federation")) == 3
    assert failure.type == "ScanError"


async def test_refused_source_fence_is_skipped_and_still_fails(temporal_env):
    fakes = Fakes(
        handlers={"db_discovery": [fail("PermanentScanError")]},
        updates=[("SCAN_FAILED", fail(CONDITIONAL_CHECK_FAILED))],
    )

    _, failure = await run_workflow(temporal_env, DbScanWorkflow, INPUT, fakes)

    assert failure.type == "ScanError"


async def test_enrichment_launch_errors_are_retried_but_task_failures_are_not(temporal_env):
    launch = Fakes(handlers={"db_discovery": [DISCOVERY_OK]}, containers={"db-enrichment": [fail(JOB_LAUNCH_ERROR)]})
    _, failure = await run_workflow(temporal_env, DbScanWorkflow, INPUT, launch)
    specs = launch.calls_to("run_container_task")
    assert len(specs) == 4
    assert len({s["job_name"] for s in specs}) == 4
    assert failure.type == "ScanError"

    crashed = Fakes(
        handlers={"db_discovery": [DISCOVERY_OK]}, containers={"db-enrichment": [fail("States.TaskFailed")]}
    )
    _, failure = await run_workflow(temporal_env, DbScanWorkflow, INPUT, crashed)
    assert len(crashed.calls_to("run_container_task")) == 1
    assert statuses(crashed)[-2:] == ["FAILED", "SCAN_FAILED"]


async def test_enrichment_timeout_stops_the_container_and_fails_the_scan(temporal_env):
    fakes = Fakes(handlers={"db_discovery": [DISCOVERY_OK]}, containers={"db-enrichment": [fail(STATES_TIMEOUT)]})

    _, failure = await run_workflow(temporal_env, DbScanWorkflow, INPUT, fakes)

    assert fakes.stopped == [fakes.calls_to("run_container_task")[0]["job_name"]]
    assert failure.type == "ScanError"


async def test_missing_review_flag_is_an_uncaught_runtime_error(temporal_env):
    fakes = Fakes(handlers={"db_discovery": [{"tablesDiscovered": 3}]})

    _, failure = await run_workflow(temporal_env, DbScanWorkflow, INPUT, fakes)

    assert failure.type == STATES_RUNTIME
    assert statuses(fakes) == ["DISCOVERING", "ENRICHING"]
    assert [r["status"] for r in fakes.reaps] == ["FAILED"]


async def test_enrichment_timeout_setting_drives_task_and_execution_timeouts(temporal_env):
    fakes = Fakes(handlers={"db_discovery": [DISCOVERY_OK]})
    fakes.settings["db_scan_enrichment_timeout_minutes"] = 30

    await run_workflow(temporal_env, DbScanWorkflow, INPUT, fakes)

    assert fakes.calls_to("run_container_task")[0]["timeout_seconds"] == 30 * 60
