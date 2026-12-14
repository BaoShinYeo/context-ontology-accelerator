# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""On-prem HTTP entry point for the sources API Lambda.

Run with ``uvicorn coa_sources.http_app:app``. Routes come from
``deploy/generated/routes.json`` (``scripts/onprem/gen_routes.py``).
"""

from __future__ import annotations

from coa_common.http_lambda_adapter import build_service_app

app = build_service_app("sources")
