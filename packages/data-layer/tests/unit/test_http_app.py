# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The on-prem HTTP app serves every generated data-layer route through its Lambda handler."""

from __future__ import annotations

import pytest
from coa_common.testing_http import check_service_app

pytestmark = pytest.mark.unit


def test_http_app_serves_the_generated_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AGENTCORE_RUNTIME_ARN", "arn:aws:bedrock-agentcore:us-east-1:123456789012:runtime/cm")
    check_service_app("coa_data_layer.http_app", "data-layer")
