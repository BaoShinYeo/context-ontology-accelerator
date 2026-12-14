# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""On-prem HTTP entry point for the ontology-engine API proxy Lambda.

Run with ``uvicorn coa_ontology.http_app:app``. It authorizes each request and
forwards it to the ontology-engine service at ``ONTOLOGY_ENGINE_ENDPOINT``,
as API Gateway and ``api_proxy_handler`` do on AWS. Routes come from
``deploy/generated/routes.json`` (``scripts/onprem/gen_routes.py``).
"""

from __future__ import annotations

from coa_common.http_lambda_adapter import build_service_app

app = build_service_app("ontology-engine")
