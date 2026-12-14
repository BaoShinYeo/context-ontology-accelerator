# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The authorizer Lambda handler behind the on-prem HTTP adapter, with a Keycloak-issued token."""

from __future__ import annotations

import json
import sys
import time
import types
from typing import Any
from unittest.mock import MagicMock, patch

import jwt
import pytest
from coa_common.dao.base import QueryParams
from coa_common.http_authorizer import onprem_api_authorizer
from coa_common.http_lambda_adapter import Route, RouteTable, dispatch
from cryptography.hazmat.primitives.asymmetric import rsa

pytestmark = pytest.mark.unit

ISSUER = "https://keycloak.coa.svc/realms/coa"
JWKS_URL = f"{ISSUER}/protocol/openid-connect/certs"
_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
_JWK = {**json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(_KEY.public_key())), "kid": "kc-1"}
RESOURCE = "/namespaces/{namespaceId}/sources"


def _token(email: str = "ada@example.test") -> str:
    now = int(time.time())
    claims = {
        "iss": ISSUER,
        "aud": ["coa-api", "account"],
        "azp": "coa-web",
        "sub": "8c1d-uuid",
        "email": email,
        "groups": ["stewards"],
        "iat": now,
        "exp": now + 300,
    }
    return jwt.encode(claims, _KEY, algorithm="RS256", headers={"kid": "kc-1"})


class _FakeDao:
    """The three authorizer tables: role mappings, roles (Cedar text) and the cache counter."""

    def __init__(self, table: str) -> None:
        self.table = table

    def get(self, key: dict[str, str], **_: Any) -> dict[str, Any] | None:
        if self.table == "roles" and key == {"PK": "GLOBAL", "SK": "ROLE#steward"}:
            return {"cedarPolicy": 'permit(principal, action == SCL::Action::"viewSource", resource);'}
        if self.table == "cache":
            return {"version": 0}
        return None

    def query_all(self, params: QueryParams, **_: Any) -> list[dict[str, Any]]:
        if params.expression_values[":pk"] == "Group::stewards":
            return [{"role": "steward", "resourceId": "ns-1"}]
        return []


@pytest.fixture()
def onprem(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    import coa_control_plane.authorization.handler as h

    built: list[str] = []

    def build_dao(table_name: str, *, region: str | None = None) -> _FakeDao:
        built.append(table_name)
        return _FakeDao(table_name)

    monkeypatch.setitem(sys.modules, "coa_common.dao.factory", types.SimpleNamespace(build_dao=build_dao))
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    monkeypatch.setenv("COA_OIDC_ISSUER", ISSUER)
    monkeypatch.setenv("COA_OIDC_AUDIENCE", "coa-api")
    monkeypatch.setenv("COA_OIDC_JWKS_URL", JWKS_URL)
    monkeypatch.setenv("RESOURCE_ROLE_MAPPINGS_TABLE_NAME", "rrm")
    monkeypatch.setenv("ROLES_TABLE_NAME", "roles")
    monkeypatch.setenv("CACHE_INVALIDATION_TABLE_NAME", "cache")
    for name in ("AWS_REGION", "JWKS_ISSUER", "JWKS_URI", "CLIENT_ID"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(h, "_token_authorizer", None)
    monkeypatch.setattr(h, "_cache_invalidation_dao", None)
    monkeypatch.setattr(h, "_namespaces_dao", None)
    h._roles_cache.clear()
    jwks = MagicMock()
    jwks.json.return_value = {"keys": [_JWK]}
    with patch("coa_common.auth.token_authorizer.requests.get", return_value=jwks):
        yield built
    h._roles_cache.clear()


def _request(method: str, token: str | None) -> tuple[Any, list[dict[str, Any]]]:
    seen: list[dict[str, Any]] = []

    def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
        seen.append(event)
        return {"statusCode": 200, "body": "{}"}

    table = RouteTable([Route(RESOURCE, "GET", handler), Route(RESOURCE, "POST", handler)])
    headers = [("authorization", f"Bearer {token}")] if token else []
    result = dispatch(
        table,
        method=method,
        raw_path="/namespaces/ns-1/sources",
        path="/namespaces/ns-1/sources",
        raw_query="",
        headers=headers,
        body=b"",
        source_ip="10.0.0.1",
        authorizer=onprem_api_authorizer(),
    )
    return result, seen


def test_keycloak_token_is_authorized_with_the_lambda_context(onprem: list[str]) -> None:
    result, seen = _request("GET", _token())
    assert result.status == 200
    authorizer = seen[0]["requestContext"]["authorizer"]
    assert {k: v for k, v in authorizer.items() if k != "integrationLatency"} == {
        "principalId": "ada@example.test",
        "userId": "ada@example.test",
        "sub": "8c1d-uuid",
        "email": "ada@example.test",
        "groups": "stewards",
        "groupsJson": '["stewards"]',
        "globalRoles": "",
        "tokenType": "JWT",
    }
    assert set(onprem) == {"rrm", "roles", "cache"}


def test_cedar_deny_is_403(onprem: list[str]) -> None:
    result, seen = _request("POST", _token())
    assert result.status == 403
    assert seen == []


def test_invalid_token_is_403_and_missing_token_401(onprem: list[str]) -> None:
    assert _request("GET", "garbage")[0].status == 403
    assert _request("GET", None)[0].status == 401


def test_aws_profile_still_reads_the_lambda_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    import coa_control_plane.authorization.handler as h

    monkeypatch.delenv("COA_PLATFORM", raising=False)
    monkeypatch.setattr(h, "_token_authorizer", None)
    monkeypatch.setenv("JWKS_ISSUER", ISSUER)
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    with patch.object(h, "build_token_authorizer") as build:
        h._get_token_authorizer()
    assert build.call_args.kwargs["issuer"] == ISSUER
    assert build.call_args.kwargs["region"] == "us-east-1"
