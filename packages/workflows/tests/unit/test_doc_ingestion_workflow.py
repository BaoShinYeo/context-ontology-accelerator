# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import asyncio
import uuid

import pytest
from coa_workflows.asl import CONDITIONAL_CHECK_FAILED, STATES_RUNTIME
from coa_workflows.workflows.doc_ingestion import DocIngestionWorkflow
from temporalio import activity
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from .fakes import Fakes, fail, run_workflow

pytestmark = [pytest.mark.unit, pytest.mark.asyncio(loop_scope="session")]

EXTRACTION = {
    "extraction_mode": "graph",
    "use_batch_inference": "false",
    "enable_versioning": "false",
    "enable_proposition_extraction": "true",
    "infer_entity_classifications": "false",
    "preferred_entity_classifications": "[]",
    "preferred_topics": "[]",
    "enable_table_extraction": "false",
    "pdf_text_extraction": "auto",
    "chunk_size": "0",
    "chunk_overlap": "0",
    "bedrock_model_arn": "arn:model",
    "delete_prev_versions": "false",
    "ontology_s3_uri": "",
    "ontology_authority": "",
}
INPUT = {
    "namespace_id": "ns-1",
    "doc_source_id": "src-1",
    "tenant_id": "tenant",
    "run_id": "11111111-2222-4333-8444-555555555555",
    "ingestion_generation": 3,
    "namespace_language": "en",
    "s3_prefixes_csv": "ns-1/raw/",
    "source_bucket_arn_str": "",
    "role_arn_str": "",
    "extraction_config": EXTRACTION,
}
STAGING = "ns-1/staging/src-1/11111111-2222-4333-8444-555555555555/"


def updates(fakes: Fakes) -> list[dict]:
    return fakes.calls_to("ddb_update_item")


async def test_happy_path_fences_every_write_and_releases_the_slot(temporal_env):
    fakes = Fakes()

    result, failure = await run_workflow(temporal_env, DocIngestionWorkflow, INPUT, fakes)

    assert failure is None
    (scanning,) = updates(fakes)
    assert scanning["key"] == {"PK": "NS#ns-1", "SK": "SRC#src-1"}
    assert scanning["fields"]["status"] == "SCANNING"
    assert scanning["condition"] == "#r = :r AND #g = :g AND #c = :none AND #s = :expected"
    assert scanning["values"] == {":r": INPUT["run_id"], ":g": 3, ":none": "NONE", ":expected": "REGISTERED"}
    preprocess, kg_build = fakes.calls_to("run_container_task")
    assert preprocess["task"] == "doc-preprocessing"
    assert preprocess["timeout_seconds"] == 8 * 3600
    assert preprocess["environment"]["S3_PREFIXES"] == "ns-1/raw/"
    assert preprocess["environment"]["INGESTION_GENERATION"] == "3"
    assert kg_build["task"] == "kg-build"
    assert kg_build["command"] is None
    assert kg_build["environment"]["STAGING_PREFIX"] == STAGING
    assert kg_build["environment"]["PREFERRED_TOPICS"] == "[]"
    assert kg_build["environment"]["NAMESPACE_LANGUAGE"] == "en"
    assert result["preprocessResult"] == {"staging_prefix": STAGING}
    assert [(r["reaper"], r["status"]) for r in fakes.reaps] == [("scan_reaper", "SUCCEEDED")]


async def test_task_failure_records_scan_failed_unless_the_task_did(temporal_env):
    fakes = Fakes(containers={"doc-preprocessing": [fail("States.TaskFailed", "exit 1")]})

    _, failure = await run_workflow(temporal_env, DocIngestionWorkflow, INPUT, fakes)

    assert failure.type == "IngestionError"
    failed = updates(fakes)[-1]
    assert failed["fields"]["status"] == "SCAN_FAILED"
    assert failed["fields"]["errorMessage"] == "exit 1"
    assert failed["condition"] == (
        "#r = :r AND #g = :g AND #c = :none"
        " AND (attribute_not_exists(#committed) OR #committed <> :r) AND (attribute_exists(PK) AND #s <> :s)"
    )
    assert failed["values"][":s"] == "SCAN_FAILED"
    assert len(fakes.calls_to("run_container_task")) == 1
    assert [r["status"] for r in fakes.reaps] == ["FAILED"]
    assert fakes.reaps[0]["error"] == "IngestionError"


async def test_kept_failure_reason_is_not_retried(temporal_env):
    fakes = Fakes(
        containers={"kg-build": [fail("States.TaskFailed")]},
        updates=[("SCAN_FAILED", fail(CONDITIONAL_CHECK_FAILED))],
    )

    _, failure = await run_workflow(temporal_env, DocIngestionWorkflow, INPUT, fakes)

    assert failure.type == "IngestionError"
    assert [u["fields"]["status"] for u in updates(fakes)] == ["SCANNING", "SCAN_FAILED"]


async def test_failed_write_is_retried_three_times_then_fails_the_execution(temporal_env):
    fakes = Fakes(
        containers={"kg-build": [fail("States.TaskFailed")]},
        updates=[("SCAN_FAILED", fail("DynamoDB.ProvisionedThroughputExceededException"))],
    )

    _, failure = await run_workflow(temporal_env, DocIngestionWorkflow, INPUT, fakes)

    assert failure.type == "DynamoDB.ProvisionedThroughputExceededException"
    assert [u["fields"]["status"] for u in updates(fakes)].count("SCAN_FAILED") == 4
    assert [r["status"] for r in fakes.reaps] == ["FAILED"]


async def test_superseded_run_never_starts_a_task(temporal_env):
    fakes = Fakes(updates=[("SCANNING", fail(CONDITIONAL_CHECK_FAILED))])

    _, failure = await run_workflow(temporal_env, DocIngestionWorkflow, INPUT, fakes)

    assert failure.type == CONDITIONAL_CHECK_FAILED
    assert fakes.calls_to("run_container_task") == []
    assert [r["status"] for r in fakes.reaps] == ["FAILED"]


async def test_missing_extraction_field_is_an_uncaught_runtime_error(temporal_env):
    config = {k: v for k, v in EXTRACTION.items() if k != "preferred_topics"}

    fakes = Fakes()
    _, failure = await run_workflow(temporal_env, DocIngestionWorkflow, {**INPUT, "extraction_config": config}, fakes)

    assert failure.type == STATES_RUNTIME
    assert [u["fields"]["status"] for u in updates(fakes)] == ["SCANNING"]


async def test_stop_aborts_the_execution_stops_the_task_and_reaps(temporal_env):
    started = asyncio.Event()

    async def hang() -> dict:
        started.set()
        while not activity.is_cancelled():
            activity.heartbeat()
            await asyncio.sleep(0.05)
        raise asyncio.CancelledError

    fakes = Fakes(containers={"doc-preprocessing": [hang]})
    task_queue = f"test-{uuid.uuid4()}"
    # Its own server: the cancelled run keeps the shared time-skipping server from
    # skipping time, which stalls every later test that sleeps.
    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        Worker(env.client, task_queue=task_queue, workflows=[DocIngestionWorkflow], activities=fakes.activities()),
    ):
        handle = await env.client.start_workflow(
            DocIngestionWorkflow.run, INPUT, id=f"ingest-{uuid.uuid4()}", task_queue=task_queue
        )
        await asyncio.wait_for(started.wait(), 30)
        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as exc:
            await handle.result()

    assert isinstance(exc.value.cause, CancelledError)
    assert fakes.stopped == [fakes.calls_to("run_container_task")[0]["job_name"]]
    assert [r["status"] for r in fakes.reaps] == ["ABORTED"]
