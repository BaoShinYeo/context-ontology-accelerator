# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The on-prem HTTP app serves every generated control-plane route through its Lambda handler."""

from __future__ import annotations

import pytest
from coa_common.testing_http import check_service_app

pytestmark = pytest.mark.unit


def test_http_app_serves_the_generated_routes() -> None:
    check_service_app("coa_control_plane.http_app", "control-plane")
