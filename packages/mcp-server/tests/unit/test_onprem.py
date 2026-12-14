# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""On-prem MCP server: plain-HTTP Context Manager, OIDC token checks, no AgentCore headers."""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import pytest
from coa_common.auth import OIDCTokenAuthorizer
from coa_mcp import server
from coa_mcp.auth import claims
from coa_mcp.clients.context_manager import RUNTIME_SESSION_HEADER, ContextManagerClient

from .conftest import _jwk, create_test_token

pytestmark = pytest.mark.unit

KEYCLOAK = "https://keycloak.coa.svc/realms/coa"


@pytest.fixture()
def onprem(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    monkeypatch.setenv("COA_OIDC_ISSUER", KEYCLOAK)
    monkeypatch.setenv("COA_OIDC_AUDIENCE", "coa-mcp")
    monkeypatch.setenv("COA_SERVE_URL", "http://coa-serve.coa.svc:8080/")
    monkeypatch.delenv("JWT_ISSUER_URL", raising=False)
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.setattr(server, "_cm_client", None)
    claims._get_authorizer.cache_clear()
    yield
    claims._get_authorizer.cache_clear()
    monkeypatch.setattr(server, "_cm_client", None)


def test_claims_verify_against_the_onprem_issuer(onprem: None, monkeypatch: pytest.MonkeyPatch) -> None:
    authorizer = claims._get_authorizer()
    assert isinstance(authorizer, OIDCTokenAuthorizer)
    monkeypatch.setattr(authorizer, "_get_jwks", lambda: {"keys": [_jwk()]})
    token = create_test_token(user_id="ada", issuer=KEYCLOAK, audience="coa-mcp")
    assert claims.extract_caller_identity(f"Bearer {token}").user_id == "ada"
    cognito_token = create_test_token(user_id="ada")
    with pytest.raises(claims.ClaimsExtractionError):
        claims.extract_caller_identity(f"Bearer {cognito_token}")


def test_cm_client_targets_serve_url_without_agentcore_headers(onprem: None) -> None:
    client = server._get_cm_client()
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=b'data: {"answer": "42"}\n\n')

    async def run() -> dict[str, Any]:
        client._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        try:
            return await client.invoke({"action": "query"}, "tok", runtime_session_id="coa-mcp-abc")
        finally:
            await client.close()

    assert asyncio.run(run()) == {"answer": "42"}
    (request,) = seen
    assert str(request.url) == "http://coa-serve.coa.svc:8080/invocations"
    assert request.headers["authorization"] == "Bearer tok"
    assert RUNTIME_SESSION_HEADER.lower() not in request.headers


def test_cm_client_requires_serve_url(onprem: None, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("COA_SERVE_URL")
    with pytest.raises(RuntimeError, match="COA_SERVE_URL"):
        server._get_cm_client()


def test_aws_cm_client_still_uses_agentcore() -> None:
    client = ContextManagerClient(runtime_arn="arn:aws:bedrock-agentcore:us-east-1:1:runtime/cm", region="us-east-1")
    assert client._url.startswith("https://bedrock-agentcore.us-east-1.amazonaws.com/runtimes/")
    assert client._agentcore


def test_http_app_rejects_requests_without_a_token(onprem: None) -> None:
    from coa_mcp.http_app import app

    async def run() -> int:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://mcp") as client:
            response = await client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
            return response.status_code

    assert asyncio.run(run()) == 401
