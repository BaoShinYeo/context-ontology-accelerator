# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Test helper for the packages' on-prem ``http_app`` modules (imported only from tests)."""

from __future__ import annotations

import asyncio
import importlib
import re
import sys
from typing import Any
from unittest.mock import patch

from coa_common.http_lambda_adapter import import_handler, service_routes

ALLOW_POLICY = {
    "principalId": "ada@example.test",
    "policyDocument": {"Statement": [{"Action": "execute-api:Invoke", "Effect": "Allow", "Resource": "*"}]},
    "context": {"userId": "ada@example.test", "email": "ada@example.test", "tokenType": "JWT"},
}


def check_service_app(module_name: str, service: str) -> None:
    """Assert ``module_name.app`` serves every generated route of ``service`` through its Lambda handler.

    Each handler reference must import; every route is then requested with
    the handlers and the authorizer replaced by recorders, and must reach the
    handler named for it with the matching ``resource`` and ``httpMethod``.
    """
    import httpx

    routes = service_routes(service)
    for ref in {r.handler for r in routes if isinstance(r.handler, str)}:
        assert callable(import_handler(ref)), ref

    calls: list[tuple[str, dict[str, Any]]] = []

    def fake_import(ref: str) -> Any:
        def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
            calls.append((ref, event))
            return {"statusCode": 200, "body": ""}

        return handler

    sys.modules.pop(module_name, None)
    with (
        patch("coa_common.http_lambda_adapter.import_handler", side_effect=fake_import),
        patch("coa_common.http_authorizer.onprem_api_authorizer", return_value=lambda event, ctx: ALLOW_POLICY),
    ):
        app = importlib.import_module(module_name).app

        async def run() -> None:
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://svc") as client:
                for route in routes:
                    path = re.sub(r"\{[^}]+\}", "x", route.resource)
                    response = await client.request(route.method, path, headers={"authorization": "Bearer t"})
                    assert response.status_code == 200, (route.method, route.resource, response.text)
                    ref, event = calls[-1]
                    assert (ref, event["resource"], event["httpMethod"]) == (
                        route.handler,
                        route.resource,
                        route.method,
                    )

        asyncio.run(run())
    sys.modules.pop(module_name, None)
