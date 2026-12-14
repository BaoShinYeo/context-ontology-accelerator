# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from coa_workflows.asl import CONDITIONAL_CHECK_FAILED, JOB_LAUNCH_ERROR, STATES_RUNTIME
from coa_workflows.workflows.doc_deletion import DocDeletionWorkflow

from .fakes import Fakes, fail, run_workflow

pytestmark = [pytest.mark.unit, pytest.mark.asyncio(loop_scope="session")]

INPUT = {
    "namespace_id": "ns-1",
    "doc_source_id": "src-1",
    "deletion_run_id": "del-run-1",
    "tenant_id": "tenant",
    "bucket_name": "bucket",
    "source_type": "upload",
    "s3_prefixes": ["ns-1/raw/"],
}
CLEANED = {"namespace_id": "ns-1", "doc_source_id": "src-1", "tenant_id": "tenant", "raw_objects_deleted": 4}
FENCE_VALUES = {":deleting": "DELETING", ":delete_run": "del-run-1"}


async def test_happy_path_cleans_up_then_deletes_under_the_deletion_fence(temporal_env):
    fakes = Fakes(handlers={"doc_s3_cleanup": [CLEANED]})

    result, failure = await run_workflow(temporal_env, DocDeletionWorkflow, INPUT, fakes)

    assert failure is None
    assert fakes.calls_to("doc_s3_cleanup") == [INPUT]
    assert result["cleanupResult"] == {"namespace_id": "ns-1", "doc_source_id": "src-1", "tenant_id": "tenant"}
    (graph,) = fakes.calls_to("run_container_task")
    assert graph["task"] == "kg-build"
    assert graph["command"] == ["python", "-m", "coa_sources.documents.kg_build.graph_cleanup"]
    assert graph["environment"] == {"DOC_SOURCE_ID": "src-1", "NAMESPACE_ID": "ns-1", "TENANT_ID": "tenant"}
    assert graph["inherit_env"] == ["NEPTUNE_ENDPOINT", "OPENSEARCH_ENDPOINT"]
    (delete,) = fakes.calls_to("ddb_delete_item")
    assert delete["key"] == {"PK": "NS#ns-1", "SK": "SRC#src-1"}
    assert delete["condition"] == "#s = :deleting AND #dr = :delete_run"
    assert delete["values"] == FENCE_VALUES
    assert fakes.calls_to("ddb_update_item") == []


async def test_s3_cleanup_retries_three_times_then_records_delete_failed(temporal_env):
    fakes = Fakes(handlers={"doc_s3_cleanup": [fail("ValueError", "prefix not scoped")]})

    _, failure = await run_workflow(temporal_env, DocDeletionWorkflow, INPUT, fakes)

    assert failure.type == "DeletionError"
    assert len(fakes.calls_to("doc_s3_cleanup")) == 4
    (failed,) = fakes.calls_to("ddb_update_item")
    assert failed["fields"]["status"] == "DELETE_FAILED"
    assert failed["fields"]["errorMessage"] == "prefix not scoped"
    assert failed["values"] == FENCE_VALUES
    assert fakes.calls_to("run_container_task") == []


async def test_graph_cleanup_failure_and_launch_retries(temporal_env):
    fakes = Fakes(handlers={"doc_s3_cleanup": [CLEANED]}, containers={"kg-build": [fail(JOB_LAUNCH_ERROR)]})

    _, failure = await run_workflow(temporal_env, DocDeletionWorkflow, INPUT, fakes)

    assert failure.type == "DeletionError"
    assert len(fakes.calls_to("run_container_task")) == 4
    assert fakes.calls_to("ddb_delete_item") == []


async def test_refused_record_delete_is_caught(temporal_env):
    fakes = Fakes(handlers={"doc_s3_cleanup": [CLEANED]}, deletes=[fail(CONDITIONAL_CHECK_FAILED)])

    _, failure = await run_workflow(temporal_env, DocDeletionWorkflow, INPUT, fakes)

    assert failure.type == "DeletionError"
    assert len(fakes.calls_to("ddb_update_item")) == 1


async def test_cleanup_result_missing_a_field_is_a_runtime_error(temporal_env):
    fakes = Fakes(handlers={"doc_s3_cleanup": [{"namespace_id": "ns-1"}]})

    _, failure = await run_workflow(temporal_env, DocDeletionWorkflow, INPUT, fakes)

    assert failure.type == STATES_RUNTIME
    assert fakes.calls_to("ddb_update_item") == []
