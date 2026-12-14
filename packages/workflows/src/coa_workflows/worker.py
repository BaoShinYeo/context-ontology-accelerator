# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Temporal worker hosting every pipeline workflow and its activities.

    python -m coa_workflows.worker

Connects to ``COA_TEMPORAL_ADDRESS`` / ``COA_TEMPORAL_NAMESPACE`` and polls
``COA_TEMPORAL_TASK_QUEUE``. Synchronous activities (the Lambda handlers and
DAO writes) run on a thread pool of ``COA_WORKER_MAX_ACTIVITIES`` threads,
which also bounds how many container tasks run at once.
"""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import structlog

from coa_workflows.pipelines import NAMESPACE_DELETION_PIPELINE
from coa_workflows.starter import task_queue, temporal_address, temporal_namespace

logger = structlog.get_logger(__name__)

MAX_ACTIVITIES_ENV = "COA_WORKER_MAX_ACTIVITIES"


def workflows() -> list[type]:
    """Every implemented pipeline workflow."""
    from coa_workflows.workflows.db_scan import DbScanWorkflow
    from coa_workflows.workflows.doc_deletion import DocDeletionWorkflow
    from coa_workflows.workflows.doc_ingestion import DocIngestionWorkflow
    from coa_workflows.workflows.doc_run_cleanup import DocRunCleanupWorkflow

    return [DbScanWorkflow, DocIngestionWorkflow, DocDeletionWorkflow, DocRunCleanupWorkflow]


def activities() -> list[Any]:
    """Every activity the workflows call by name."""
    from coa_workflows.activities import ALL_ACTIVITIES
    from coa_workflows.container_tasks import CONTAINER_ACTIVITIES

    return [*ALL_ACTIVITIES, *CONTAINER_ACTIVITIES]


async def run(stop: asyncio.Event) -> None:
    """Poll the task queue until ``stop`` is set."""
    from temporalio.client import Client
    from temporalio.worker import Worker

    max_activities = int(os.environ.get(MAX_ACTIVITIES_ENV, "8"))
    client = await Client.connect(temporal_address(), namespace=temporal_namespace())
    logger.warning(
        "workflow_not_hosted",
        workflow=NAMESPACE_DELETION_PIPELINE,
        reason="namespace-deletion-pipeline is not implemented on onprem yet",
    )
    with ThreadPoolExecutor(max_workers=max_activities, thread_name_prefix="activity") as executor:
        worker = Worker(
            client,
            task_queue=task_queue(),
            workflows=workflows(),
            activities=activities(),
            activity_executor=executor,
            max_concurrent_activities=max_activities,
        )
        logger.info(
            "worker_started",
            address=temporal_address(),
            namespace=temporal_namespace(),
            task_queue=task_queue(),
            max_activities=max_activities,
        )
        async with worker:
            await stop.wait()
    logger.info("worker_stopped")


def main() -> int:
    """Run the worker until SIGTERM or SIGINT."""
    from coa_common.logging import setup_logging

    setup_logging(os.environ.get("LOG_LEVEL", "INFO"))

    async def _main() -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        await run(stop)

    asyncio.run(_main())
    return 0


if __name__ == "__main__":
    sys.exit(main())
