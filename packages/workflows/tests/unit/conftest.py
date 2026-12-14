# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Workflow test harness: one time-skipping Temporal test server per session.

The server binary is downloaded on first use. Where that is impossible the
workflow tests skip; the activity, starter and consumer tests still run.
"""

import asyncio
import os
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from temporalio.testing import WorkflowEnvironment

os.environ.setdefault("ALLOWED_ORIGIN", "https://test.example.com")
os.environ.setdefault("AWS_REGION", "us-east-1")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def temporal_env() -> AsyncIterator[WorkflowEnvironment]:
    try:
        env = await asyncio.wait_for(WorkflowEnvironment.start_time_skipping(), timeout=180)
    except Exception as exc:
        pytest.skip(f"Temporal time-skipping test server unavailable: {exc}")
    yield env
    await env.shutdown()
