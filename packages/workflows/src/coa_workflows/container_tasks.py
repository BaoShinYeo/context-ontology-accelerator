# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Container tasks: the on-prem replacement for ECS ``RunTask`` (``.sync``).

A state that ran an ECS task now runs :func:`run_container_task`, which hands
the same image, command override and environment overrides to a
:class:`ContainerTaskLauncher` and waits for the container to exit. The default
launcher creates a Kubernetes ``batch/v1`` Job; set ``COA_CONTAINER_TASK_LAUNCHER``
to ``module:Class`` to plug in another backend.

Kubernetes launcher configuration (per task, ``<TASK>`` is ``DB_ENRICHMENT``,
``DOC_PREPROCESSING`` or ``KG_BUILD``):

``COA_TASK_IMAGE_<TASK>``
    Container image (required unless a job template sets it).
``COA_TASK_CPU_<TASK>`` / ``COA_TASK_MEMORY_<TASK>``
    Resource requests (default: the Fargate task size).
``COA_TASK_JOB_TEMPLATE_<TASK>`` or ``COA_TASK_JOB_TEMPLATE``
    Optional YAML Job manifest used as the base (node selectors, volumes, ...).
``COA_TASK_NAMESPACE``
    Kubernetes namespace (default: the worker's own namespace).
``COA_TASK_SERVICE_ACCOUNT``, ``COA_TASK_IMAGE_PULL_SECRETS``
    Pod service account and comma-separated pull secrets.
``COA_TASK_ENV_FROM``
    Comma-separated ``configmap:<name>`` / ``secret:<name>`` sources for the
    task definition's static environment (tables, endpoints, model ids).
``COA_TASK_TTL_SECONDS``
    How long a finished Job is kept (default 86400).

The activity is idempotent on the job name: a retry after the worker died
adopts the running Job instead of starting a second one.
"""

from __future__ import annotations

import asyncio
import hashlib
import importlib
import os
import re
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any, Literal, Protocol

import structlog
from temporalio import activity
from temporalio.exceptions import ApplicationError

from coa_workflows.asl import JOB_LAUNCH_ERROR, STATES_TASK_FAILED

logger = structlog.get_logger(__name__)

DB_ENRICHMENT_TASK = "db-enrichment"
DOC_PREPROCESSING_TASK = "doc-preprocessing"
KG_BUILD_TASK = "kg-build"

# Fargate task sizes from the CDK task definitions.
_DEFAULT_RESOURCES: dict[str, tuple[str, str]] = {
    DB_ENRICHMENT_TASK: ("2", "8Gi"),
    DOC_PREPROCESSING_TASK: ("4", "8Gi"),
    KG_BUILD_TASK: ("4", "16Gi"),
}

_POLL_SECONDS = float(os.environ.get("COA_TASK_POLL_SECONDS", "15"))
# Consecutive failed status reads tolerated before the task counts as lost.
_MAX_POLL_FAILURES = 10
_FATAL_WAITING_REASONS = frozenset(
    {"ErrImagePull", "ImagePullBackOff", "InvalidImageName", "CreateContainerConfigError", "CreateContainerError"}
)
_SERVICE_ACCOUNT_NAMESPACE_FILE = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
_MANAGED_BY = "coa-workflows"


class LaunchError(Exception):
    """The task could not be started or its status could not be read."""


@dataclass(frozen=True)
class TaskState:
    """A container task's observed state."""

    phase: Literal["running", "succeeded", "failed"]
    reason: str = ""


class ContainerTaskLauncher(Protocol):
    """Backend that runs one container to completion."""

    def launch(self, spec: dict[str, Any]) -> None:
        """Start the task described by ``spec``; adopt an existing task with the same name."""
        ...

    def poll(self, job_name: str) -> TaskState:
        """Current state of the task."""
        ...

    def delete(self, job_name: str) -> None:
        """Stop the task and remove it; absent is fine."""
        ...


def job_name(task: str, workflow_id: str, step: str, attempt: int) -> str:
    """DNS-1123 Job name, unique per workflow, step and ASL attempt."""
    digest = hashlib.sha256(f"{workflow_id}/{step}".encode()).hexdigest()[:16]
    return f"coa-{task}-{digest}-{attempt}"


def _env_key(task: str) -> str:
    return re.sub(r"[^A-Z0-9]", "_", task.upper())


def _default_namespace() -> str:
    configured = os.environ.get("COA_TASK_NAMESPACE")
    if configured:
        return configured
    try:
        return _SERVICE_ACCOUNT_NAMESPACE_FILE.read_text().strip() or "default"
    except OSError:
        return "default"


def _env_from() -> list[dict[str, Any]]:
    sources: list[dict[str, Any]] = []
    for entry in filter(None, (e.strip() for e in os.environ.get("COA_TASK_ENV_FROM", "").split(","))):
        kind, _, name = entry.partition(":")
        if kind == "configmap" and name:
            sources.append({"configMapRef": {"name": name}})
        elif kind == "secret" and name:
            sources.append({"secretRef": {"name": name}})
        else:
            raise ValueError(f"COA_TASK_ENV_FROM entry {entry!r} must be configmap:<name> or secret:<name>")
    return sources


def _load_template(task: str) -> dict[str, Any] | None:
    path = os.environ.get(f"COA_TASK_JOB_TEMPLATE_{_env_key(task)}") or os.environ.get("COA_TASK_JOB_TEMPLATE")
    if not path:
        return None
    import yaml

    template = yaml.safe_load(Path(path).read_text())
    if not isinstance(template, dict):
        raise ValueError(f"Job template {path} is not a mapping")
    return template


def build_job_manifest(spec: dict[str, Any], namespace: str) -> dict[str, Any]:
    """The Job for ``spec``: the template (if any) with image, command and env applied."""
    task = str(spec["task"])
    name = str(spec["job_name"])
    key = _env_key(task)
    job = _load_template(task) or {}
    job.setdefault("apiVersion", "batch/v1")
    job.setdefault("kind", "Job")
    labels = {"app.kubernetes.io/managed-by": _MANAGED_BY, "coa.workflows/task": task}
    metadata = job.setdefault("metadata", {})
    metadata["name"] = name
    metadata["namespace"] = namespace
    metadata.setdefault("labels", {}).update(labels)
    metadata.setdefault("annotations", {})["coa.workflows/workflow-id"] = str(spec.get("workflow_id", ""))

    job_spec = job.setdefault("spec", {})
    # ECS RunTask starts the container once; retries are the state machine's.
    job_spec["backoffLimit"] = 0
    job_spec.setdefault("ttlSecondsAfterFinished", int(os.environ.get("COA_TASK_TTL_SECONDS", "86400")))
    if spec.get("timeout_seconds"):
        job_spec["activeDeadlineSeconds"] = int(spec["timeout_seconds"])
    template = job_spec.setdefault("template", {})
    template.setdefault("metadata", {}).setdefault("labels", {}).update(labels)
    pod = template.setdefault("spec", {})
    pod["restartPolicy"] = "Never"
    service_account = os.environ.get("COA_TASK_SERVICE_ACCOUNT")
    if service_account:
        pod.setdefault("serviceAccountName", service_account)
    pull_secrets = [s.strip() for s in os.environ.get("COA_TASK_IMAGE_PULL_SECRETS", "").split(",") if s.strip()]
    if pull_secrets:
        pod.setdefault("imagePullSecrets", [{"name": s} for s in pull_secrets])

    containers = pod.setdefault("containers", [{}])
    container = containers[0]
    container.setdefault("name", task)
    image = os.environ.get(f"COA_TASK_IMAGE_{key}") or container.get("image")
    if not image:
        raise ValueError(f"No image configured for task {task}: set COA_TASK_IMAGE_{key}")
    container["image"] = image
    if spec.get("command"):
        container["command"] = list(spec["command"])
    overrides = {str(k): str(v) for k, v in (spec.get("environment") or {}).items()}
    for inherited in spec.get("inherit_env") or []:
        if os.environ.get(inherited):
            overrides.setdefault(inherited, os.environ[inherited])
    env = [e for e in container.get("env", []) if e.get("name") not in overrides]
    env.extend({"name": k, "value": v} for k, v in overrides.items())
    container["env"] = env
    env_from = _env_from()
    if env_from:
        container.setdefault("envFrom", []).extend(env_from)
    cpu, memory = _DEFAULT_RESOURCES.get(task, ("1", "2Gi"))
    resources = container.setdefault("resources", {})
    requests = resources.setdefault("requests", {})
    requests.setdefault("cpu", os.environ.get(f"COA_TASK_CPU_{key}", cpu))
    requests.setdefault("memory", os.environ.get(f"COA_TASK_MEMORY_{key}", memory))
    resources.setdefault("limits", {}).setdefault("memory", requests["memory"])
    return job


class KubernetesJobLauncher:
    """Runs container tasks as Kubernetes Jobs."""

    def __init__(self, namespace: str | None = None, batch_api: Any = None, core_api: Any = None) -> None:
        """Use the given API clients, or in-cluster (then kubeconfig) credentials."""
        if batch_api is None or core_api is None:
            from kubernetes import client, config

            try:
                config.load_incluster_config()  # type: ignore[no-untyped-call]
            except config.ConfigException:
                config.load_kube_config()  # type: ignore[no-untyped-call]
            batch_api = batch_api or client.BatchV1Api()
            core_api = core_api or client.CoreV1Api()
        self._batch = batch_api
        self._core = core_api
        self._namespace = namespace or _default_namespace()

    def launch(self, spec: dict[str, Any]) -> None:
        """Create the Job; an existing Job with the name is adopted."""
        manifest = build_job_manifest(spec, self._namespace)
        try:
            self._batch.create_namespaced_job(namespace=self._namespace, body=manifest)
        except Exception as exc:
            if getattr(exc, "status", None) == 409:
                logger.info("container_task_adopted", job_name=spec["job_name"])
                return
            raise LaunchError(f"Could not create Job {spec['job_name']}: {exc}") from exc
        logger.info("container_task_launched", job_name=spec["job_name"], task=spec["task"])

    def poll(self, job_name: str) -> TaskState:
        """Read the Job (and, while it runs, its pod) status."""
        try:
            job = self._batch.read_namespaced_job_status(name=job_name, namespace=self._namespace)
        except Exception as exc:
            if getattr(exc, "status", None) == 404:
                return TaskState("failed", f"Job {job_name} no longer exists (deleted externally)")
            raise LaunchError(f"Could not read Job {job_name}: {exc}") from exc
        status = job.status
        if status is not None and (status.succeeded or 0) >= 1:
            return TaskState("succeeded")
        for condition in (status.conditions if status is not None else None) or []:
            if condition.type == "Failed" and condition.status == "True":
                return TaskState("failed", self._failure_reason(job_name, condition))
        waiting = self._fatal_waiting_reason(job_name)
        if waiting:
            return TaskState("failed", waiting)
        return TaskState("running")

    def _pods(self, job_name: str) -> list[Any]:
        try:
            pods = self._core.list_namespaced_pod(namespace=self._namespace, label_selector=f"job-name={job_name}")
        except Exception:
            logger.warning("container_task_pod_list_failed", job_name=job_name, exc_info=True)
            return []
        return list(pods.items or [])

    def _failure_reason(self, job_name: str, condition: Any) -> str:
        reason = f"{condition.reason or 'Failed'}: {condition.message or ''}".strip()
        for pod in self._pods(job_name):
            for container in (pod.status.container_statuses if pod.status else None) or []:
                terminated = container.state.terminated if container.state else None
                if terminated is not None and terminated.exit_code:
                    return f"Essential container in task exited (exit code {terminated.exit_code}, {terminated.reason})"
        return reason

    def _fatal_waiting_reason(self, job_name: str) -> str:
        for pod in self._pods(job_name):
            for container in (pod.status.container_statuses if pod.status else None) or []:
                waiting = container.state.waiting if container.state else None
                if waiting is not None and waiting.reason in _FATAL_WAITING_REASONS:
                    return f"{waiting.reason}: {waiting.message or ''}".strip()
        return ""

    def delete(self, job_name: str) -> None:
        """Delete the Job and its pods."""
        try:
            self._batch.delete_namespaced_job(name=job_name, namespace=self._namespace, propagation_policy="Background")
        except Exception as exc:
            if getattr(exc, "status", None) == 404:
                return
            raise LaunchError(f"Could not delete Job {job_name}: {exc}") from exc
        logger.info("container_task_deleted", job_name=job_name)


@cache
def get_launcher() -> ContainerTaskLauncher:
    """The configured launcher (``COA_CONTAINER_TASK_LAUNCHER``, default Kubernetes)."""
    ref = os.environ.get("COA_CONTAINER_TASK_LAUNCHER", "kubernetes")
    if ref == "kubernetes":
        return KubernetesJobLauncher()
    module_name, _, attr = ref.partition(":")
    launcher: ContainerTaskLauncher = getattr(importlib.import_module(module_name), attr)()
    return launcher


def _launch_failure(message: str) -> ApplicationError:
    return ApplicationError(message, type=JOB_LAUNCH_ERROR, non_retryable=True)


@activity.defn(name="run_container_task")
async def run_container_task(spec: dict[str, Any]) -> dict[str, Any]:
    """Launch a container task and wait for it to exit (``RunTask.sync``).

    Raises ``States.TaskFailed`` when the container fails and ``Job.LaunchError``
    when it cannot be started or watched. On cancellation (a step or execution
    timeout, or a stop) the task is deleted, as Step Functions stops the ECS task.
    """
    launcher = get_launcher()
    name = str(spec["job_name"])
    try:
        await asyncio.to_thread(launcher.launch, spec)
    except (LaunchError, ValueError) as exc:
        raise _launch_failure(str(exc)) from exc
    failures = 0
    try:
        while True:
            try:
                state = await asyncio.to_thread(launcher.poll, name)
                failures = 0
            except LaunchError as exc:
                failures += 1
                if failures >= _MAX_POLL_FAILURES:
                    await asyncio.to_thread(launcher.delete, name)
                    raise _launch_failure(str(exc)) from exc
                state = TaskState("running")
            if state.phase == "succeeded":
                return {"jobName": name, "status": "SUCCEEDED"}
            if state.phase == "failed":
                raise ApplicationError(
                    state.reason or "Container task failed", type=STATES_TASK_FAILED, non_retryable=True
                )
            activity.heartbeat(name)
            await asyncio.sleep(_POLL_SECONDS)
    except asyncio.CancelledError:
        logger.info("container_task_cancelled", job_name=name)
        await asyncio.to_thread(launcher.delete, name)
        raise


@activity.defn(name="delete_container_task")
async def delete_container_task(name: str) -> None:
    """Stop a container task; used when a step gives up on it (timeout or stop)."""
    try:
        await asyncio.to_thread(get_launcher().delete, name)
    except LaunchError as exc:
        raise ApplicationError(str(exc), type=JOB_LAUNCH_ERROR) from exc


CONTAINER_ACTIVITIES = [run_container_task, delete_container_task]
