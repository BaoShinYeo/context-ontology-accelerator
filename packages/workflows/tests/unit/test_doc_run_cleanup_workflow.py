# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from coa_workflows.asl import JOB_LAUNCH_ERROR
from coa_workflows.workflows.doc_run_cleanup import DocRunCleanupWorkflow, execution_timeout

from .fakes import Fakes, fail, run_workflow

pytestmark = [pytest.mark.unit, pytest.mark.asyncio(loop_scope="session")]

INPUT = {
    "namespace_id": "11111111-1111-4111-8111-111111111111",
    "doc_source_id": "src-1",
    "tenant_id": "tenant",
    "run_id": "22222222-2222-4222-8222-222222222222",
    "ingestion_generation": 2,
    "cleanup_attempt": 1,
    "bucket_name": "bucket",
    "stop_requested_at": "2026-12-12T00:00:00Z",
}
TARGET = {k: INPUT[k] for k in ("namespace_id", "doc_source_id", "run_id", "ingestion_generation", "cleanup_attempt")}


def actions(fakes: Fakes) -> list[str]:
    return [event["action"] for event in fakes.calls_to("doc_run_cleanup")]


async def test_execution_timeout_matches_the_cdk_derivation():
    quiescence = 300
    graph = 5400 + (60 + 5400) + (30 + 60 + 120)
    staging = 300 + (60 + 120 + 240 + 480 + 960 + 5 * 300) + (2 + 4 + 8 + 3 * 300) + 126
    finalize_and_fail = 2 * (300 + (2 + 4 + 8 + 3 * 300) + 126)
    margin = 600
    assert execution_timeout(300).total_seconds() == quiescence + graph + staging + finalize_and_fail + margin


async def test_happy_path_waits_cleans_the_graph_then_staging_then_finalizes(temporal_env):
    fakes = Fakes()

    _, failure = await run_workflow(temporal_env, DocRunCleanupWorkflow, INPUT, fakes)

    assert failure is None
    assert actions(fakes) == ["delete_staging", "finalize_stop"]
    staging, finalize = fakes.calls_to("doc_run_cleanup")
    assert staging == {**TARGET, "action": "delete_staging", "bucket_name": "bucket"}
    assert finalize == {**TARGET, "action": "finalize_stop", "stop_requested_at": "2026-12-12T00:00:00Z"}
    (graph,) = fakes.calls_to("run_container_task")
    assert graph["command"] == ["python", "-m", "coa_sources.documents.kg_build.run_graph_cleanup"]
    assert graph["environment"]["CLEANUP_RUN_ID"] == INPUT["run_id"]
    assert graph["timeout_seconds"] == 90 * 60
    assert fakes.reaps == []


async def test_graph_task_failure_is_rerun_once_then_records_stop_failed(temporal_env):
    fakes = Fakes(containers={"kg-build": [fail("States.TaskFailed", "rows remain")]})

    _, failure = await run_workflow(temporal_env, DocRunCleanupWorkflow, INPUT, fakes)

    assert failure.type == "RunCleanupFailed"
    assert len(fakes.calls_to("run_container_task")) == 2
    assert actions(fakes) == ["fail_stop"]
    assert fakes.calls_to("doc_run_cleanup")[0]["error"] == {"Error": "States.TaskFailed", "Cause": "rows remain"}
    assert [(r["reaper"], r["status"]) for r in fakes.reaps] == [("doc_run_cleanup", "FAILED")]


async def test_launch_errors_use_their_own_retrier_first(temporal_env):
    fakes = Fakes(containers={"kg-build": [fail(JOB_LAUNCH_ERROR)]})

    await run_workflow(temporal_env, DocRunCleanupWorkflow, INPUT, fakes)

    # The first matching retrier decides: launch errors never fall through to the TaskFailed one.
    assert len(fakes.calls_to("run_container_task")) == 4


async def test_staging_not_empty_has_five_retries_other_errors_three(temporal_env):
    busy = Fakes(handlers={"doc_run_cleanup": [fail("StagingNotEmptyError")] * 6 + [None]})
    _, failure = await run_workflow(temporal_env, DocRunCleanupWorkflow, INPUT, busy)
    assert failure.type == "RunCleanupFailed"
    assert actions(busy) == ["delete_staging"] * 6 + ["fail_stop"]

    broken = Fakes(handlers={"doc_run_cleanup": [fail("ClientError")] * 4 + [None]})
    _, failure = await run_workflow(temporal_env, DocRunCleanupWorkflow, INPUT, broken)
    assert actions(broken) == ["delete_staging"] * 4 + ["fail_stop"]


async def test_quiescence_setting_is_honoured(temporal_env):
    fakes = Fakes()
    fakes.settings["run_cleanup_quiescence_seconds"] = 120

    _, failure = await run_workflow(temporal_env, DocRunCleanupWorkflow, INPUT, fakes)

    assert failure is None
