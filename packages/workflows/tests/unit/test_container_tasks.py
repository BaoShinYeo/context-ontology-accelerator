# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from types import SimpleNamespace as NS
from unittest.mock import MagicMock

import pytest
from coa_workflows import container_tasks
from coa_workflows.container_tasks import (
    KubernetesJobLauncher,
    LaunchError,
    TaskState,
    build_job_manifest,
    job_name,
    run_container_task,
)
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

pytestmark = pytest.mark.unit

SPEC = {
    "task": "kg-build",
    "job_name": "coa-kg-build-abc-0",
    "workflow_id": "ingest-1",
    "environment": {"DOC_SOURCE_ID": "src", "RUN_ID": "run"},
    "command": ["python", "-m", "coa_sources.documents.kg_build.graph_cleanup"],
    "timeout_seconds": 600,
}


class ApiError(Exception):
    def __init__(self, status: int) -> None:
        super().__init__(f"status {status}")
        self.status = status


@pytest.fixture(autouse=True)
def _task_env(monkeypatch):
    monkeypatch.setenv("COA_TASK_IMAGE_KG_BUILD", "registry/kg-build:1")
    monkeypatch.setenv("COA_TASK_ENV_FROM", "configmap:coa-sources,secret:coa-sources-secrets")
    monkeypatch.setenv("COA_TASK_SERVICE_ACCOUNT", "coa-tasks")
    for var in ("COA_TASK_JOB_TEMPLATE", "COA_TASK_JOB_TEMPLATE_KG_BUILD", "COA_TASK_CPU_KG_BUILD"):
        monkeypatch.delenv(var, raising=False)


def test_job_names_are_dns_safe_and_distinct_per_attempt():
    first, second = (
        job_name("kg-build", "ingest-x" * 20, "SourcesKGBuild", 0),
        job_name("kg-build", "ingest-x" * 20, "SourcesKGBuild", 1),
    )
    assert first != second
    assert len(first) <= 63
    assert first == first.lower()


def test_manifest_carries_image_command_env_and_fargate_size():
    job = build_job_manifest(SPEC, "coa")

    assert job["metadata"]["name"] == "coa-kg-build-abc-0"
    assert job["metadata"]["namespace"] == "coa"
    assert job["spec"]["backoffLimit"] == 0
    assert job["spec"]["activeDeadlineSeconds"] == 600
    pod = job["spec"]["template"]["spec"]
    assert pod["restartPolicy"] == "Never"
    assert pod["serviceAccountName"] == "coa-tasks"
    container = pod["containers"][0]
    assert container["image"] == "registry/kg-build:1"
    assert container["command"] == SPEC["command"]
    assert {"name": "RUN_ID", "value": "run"} in container["env"]
    assert container["envFrom"] == [
        {"configMapRef": {"name": "coa-sources"}},
        {"secretRef": {"name": "coa-sources-secrets"}},
    ]
    assert container["resources"]["requests"] == {"cpu": "4", "memory": "16Gi"}


def test_manifest_merges_a_job_template(tmp_path, monkeypatch):
    template = tmp_path / "job.yaml"
    template.write_text(
        "spec:\n  template:\n    spec:\n      nodeSelector: {pool: gpu}\n"
        "      containers:\n      - name: kg\n        env:\n        - {name: RUN_ID, value: stale}\n"
        "        - {name: KEEP, value: '1'}\n"
    )
    monkeypatch.setenv("COA_TASK_JOB_TEMPLATE_KG_BUILD", str(template))

    pod = build_job_manifest(SPEC, "coa")["spec"]["template"]["spec"]

    assert pod["nodeSelector"] == {"pool": "gpu"}
    env = pod["containers"][0]["env"]
    assert {"name": "KEEP", "value": "1"} in env
    assert [e for e in env if e["name"] == "RUN_ID"] == [{"name": "RUN_ID", "value": "run"}]


def test_manifest_without_an_image_is_refused(monkeypatch):
    monkeypatch.delenv("COA_TASK_IMAGE_KG_BUILD")
    with pytest.raises(ValueError, match="COA_TASK_IMAGE_KG_BUILD"):
        build_job_manifest(SPEC, "coa")


def _launcher(job_status=None, pods=()):
    batch, core = MagicMock(), MagicMock()
    batch.read_namespaced_job_status.return_value = NS(status=job_status)
    core.list_namespaced_pod.return_value = NS(items=list(pods))
    return KubernetesJobLauncher(namespace="coa", batch_api=batch, core_api=core), batch


def _pod(waiting=None, terminated=None):
    state = NS(waiting=waiting, terminated=terminated)
    return NS(status=NS(container_statuses=[NS(state=state)]))


def test_launch_adopts_an_existing_job_and_wraps_other_errors():
    launcher, batch = _launcher()
    batch.create_namespaced_job.side_effect = ApiError(409)
    launcher.launch(SPEC)

    batch.create_namespaced_job.side_effect = ApiError(500)
    with pytest.raises(LaunchError):
        launcher.launch(SPEC)


def test_poll_reports_success_failure_and_fatal_waits():
    ok, _ = _launcher(NS(succeeded=1, conditions=None))
    assert ok.poll("j") == TaskState("succeeded")

    failed, _ = _launcher(
        NS(succeeded=0, conditions=[NS(type="Failed", status="True", reason="BackoffLimitExceeded", message="")]),
        pods=[_pod(terminated=NS(exit_code=3, reason="Error"))],
    )
    state = failed.poll("j")
    assert state.phase == "failed"
    assert "exit code 3" in state.reason

    pending = NS(succeeded=0, conditions=None)
    pulling, _ = _launcher(pending, pods=[_pod(waiting=NS(reason="ImagePullBackOff", message="no such image"))])
    assert pulling.poll("j").phase == "failed"

    running, _ = _launcher(pending, pods=[_pod(waiting=NS(reason="ContainerCreating", message=None))])
    assert running.poll("j") == TaskState("running")


def test_poll_of_a_deleted_job_is_a_task_failure():
    launcher, batch = _launcher()
    batch.read_namespaced_job_status.side_effect = ApiError(404)
    assert launcher.poll("j").phase == "failed"


def test_delete_ignores_a_missing_job():
    launcher, batch = _launcher()
    batch.delete_namespaced_job.side_effect = ApiError(404)
    launcher.delete("j")
    batch.delete_namespaced_job.assert_called_once_with(name="j", namespace="coa", propagation_policy="Background")


class ScriptedLauncher:
    def __init__(self, states, launch_error=None):
        self.states = list(states)
        self.launch_error = launch_error
        self.deleted = []

    def launch(self, spec):
        if self.launch_error:
            raise self.launch_error

    def poll(self, name):
        state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        if isinstance(state, Exception):
            raise state
        return state

    def delete(self, name):
        self.deleted.append(name)


@pytest.fixture
def scripted(monkeypatch):
    monkeypatch.setattr(container_tasks, "_POLL_SECONDS", 0)

    def install(launcher):
        monkeypatch.setattr(container_tasks, "get_launcher", lambda: launcher)
        return launcher

    return install


async def test_activity_waits_for_success(scripted):
    scripted(ScriptedLauncher([TaskState("running"), LaunchError("blip"), TaskState("succeeded")]))
    result = await ActivityEnvironment().run(run_container_task, SPEC)
    assert result == {"jobName": SPEC["job_name"], "status": "SUCCEEDED"}


async def test_activity_failure_and_launch_error_names(scripted):
    scripted(ScriptedLauncher([TaskState("failed", "exit 1")]))
    with pytest.raises(ApplicationError) as exc:
        await ActivityEnvironment().run(run_container_task, SPEC)
    assert exc.value.type == "States.TaskFailed"

    scripted(ScriptedLauncher([TaskState("running")], launch_error=LaunchError("quota")))
    with pytest.raises(ApplicationError) as exc:
        await ActivityEnvironment().run(run_container_task, SPEC)
    assert exc.value.type == "Job.LaunchError"


async def test_activity_gives_up_after_repeated_status_failures(scripted):
    launcher = scripted(ScriptedLauncher([LaunchError("api down")]))
    with pytest.raises(ApplicationError) as exc:
        await ActivityEnvironment().run(run_container_task, SPEC)
    assert exc.value.type == "Job.LaunchError"
    assert launcher.deleted == [SPEC["job_name"]]
