# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""On-prem OIDC verification: Keycloak-shaped tokens, JWKS discovery and the ASGI middleware."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any
from unittest.mock import MagicMock, patch

import jwt
import pytest
from coa_common.auth import OIDCTokenAuthorizer
from coa_common.http_authorizer import (
    JwtVerificationMiddleware,
    OidcSettings,
    build_oidc_token_authorizer,
    onprem_api_authorizer,
)
from cryptography.hazmat.primitives.asymmetric import rsa

pytestmark = pytest.mark.unit

ISSUER = "https://keycloak.coa.svc/realms/coa"
JWKS_URL = f"{ISSUER}/protocol/openid-connect/certs"
_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
_JWK = {**json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(_KEY.public_key())), "kid": "kc-1", "use": "sig"}


def keycloak_token(**overrides: Any) -> str:
    """An access token shaped like Keycloak's (realm issuer, ``aud`` list, ``azp``, group mapper claim)."""
    now = int(time.time())
    claims = {
        "iss": ISSUER,
        "aud": ["coa-api", "account"],
        "azp": "coa-web",
        "sub": "8c1d-uuid",
        "typ": "Bearer",
        "email": "ada@example.test",
        "groups": ["stewards", "analysts"],
        "iat": now,
        "exp": now + 300,
    } | overrides
    return jwt.encode(claims, _KEY, algorithm="RS256", headers={"kid": "kc-1"})


def _http_get(url: str, timeout: int) -> MagicMock:
    response = MagicMock()
    if url == f"{ISSUER}/.well-known/openid-configuration":
        response.json.return_value = {"issuer": ISSUER, "jwks_uri": JWKS_URL}
    elif url == JWKS_URL:
        response.json.return_value = {"keys": [_JWK]}
    else:
        raise AssertionError(f"unexpected GET {url}")
    return response


@pytest.fixture()
def oidc_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COA_OIDC_ISSUER", ISSUER)
    monkeypatch.setenv("COA_OIDC_AUDIENCE", "coa-api, coa-mcp")
    monkeypatch.delenv("COA_OIDC_JWKS_URL", raising=False)
    monkeypatch.delenv("COA_OIDC_GROUPS_CLAIM", raising=False)


def test_settings_from_env(oidc_env: None, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COA_OIDC_GROUPS_CLAIM", "roles")
    assert OidcSettings.from_env() == OidcSettings(
        issuer=ISSUER, audiences=("coa-api", "coa-mcp"), jwks_url=None, groups_claim="roles"
    )


def test_issuer_is_required(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("COA_OIDC_ISSUER", raising=False)
    with pytest.raises(RuntimeError, match="COA_OIDC_ISSUER"):
        OidcSettings.from_env()


def test_keycloak_token_verifies_via_discovery(oidc_env: None) -> None:
    authorizer = build_oidc_token_authorizer()
    assert isinstance(authorizer, OIDCTokenAuthorizer)
    with patch("coa_common.auth.token_authorizer.requests.get", side_effect=_http_get) as get:
        result = authorizer.validate(f"Bearer {keycloak_token()}")
    assert [c.args[0] for c in get.call_args_list] == [f"{ISSUER}/.well-known/openid-configuration", JWKS_URL]
    assert (result.principal_id, result.sub, result.groups) == (
        "ada@example.test",
        "8c1d-uuid",
        ["stewards", "analysts"],
    )


def test_explicit_jwks_url_skips_discovery(oidc_env: None, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COA_OIDC_JWKS_URL", JWKS_URL)
    with patch("coa_common.auth.token_authorizer.requests.get", side_effect=_http_get) as get:
        build_oidc_token_authorizer().validate(f"Bearer {keycloak_token()}")
    assert [c.args[0] for c in get.call_args_list] == [JWKS_URL]


@pytest.mark.parametrize(
    "overrides",
    [{"aud": "account"}, {"iss": "https://other/realms/coa"}, {"exp": int(time.time()) - 3600}],
    ids=["audience", "issuer", "expired"],
)
def test_wrong_token_is_rejected(oidc_env: None, overrides: dict[str, Any]) -> None:
    with (
        patch("coa_common.auth.token_authorizer.requests.get", side_effect=_http_get),
        pytest.raises(ValueError),
    ):
        build_oidc_token_authorizer().validate(f"Bearer {keycloak_token(**overrides)}")


def test_api_authorizer_imports_the_control_plane_handler_lazily() -> None:
    calls: list[Any] = []
    fake = MagicMock(handler=lambda event, ctx: calls.append(event) or {"principalId": "p"})
    with patch("coa_common.http_authorizer.importlib.import_module", return_value=fake) as imported:
        authorize = onprem_api_authorizer()
        imported.assert_not_called()
        assert authorize({"type": "REQUEST"}, None) == {"principalId": "p"}
        authorize({"type": "REQUEST"}, None)
    imported.assert_called_once_with("coa_control_plane.authorization.handler")
    assert len(calls) == 2


def _run(middleware: JwtVerificationMiddleware, path: str, headers: list[tuple[bytes, bytes]]) -> tuple[int, Any]:
    sent: list[dict[str, Any]] = []
    seen: dict[str, Any] = {}

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b""}

    async def send(message: Any) -> None:
        sent.append(message)

    scope: dict[str, Any] = {"type": "http", "path": path, "headers": headers}
    asyncio.run(middleware(scope, receive, send))
    seen.update(scope.get("state", {}))
    return sent[0]["status"], seen


async def _ok_app(scope: Any, receive: Any, send: Any) -> None:
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"ok"})


def test_middleware_admits_a_valid_token(oidc_env: None) -> None:
    middleware = JwtVerificationMiddleware(_ok_app)
    with patch("coa_common.auth.token_authorizer.requests.get", side_effect=_http_get):
        status, state = _run(middleware, "/invocations", [(b"authorization", f"Bearer {keycloak_token()}".encode())])
    assert status == 200
    assert state["oidc_claims"]["email"] == "ada@example.test"


def test_middleware_rejects_missing_and_bad_tokens(oidc_env: None) -> None:
    middleware = JwtVerificationMiddleware(_ok_app)
    with patch("coa_common.auth.token_authorizer.requests.get", side_effect=_http_get):
        assert _run(middleware, "/invocations", [])[0] == 401
        assert _run(middleware, "/mcp", [(b"authorization", b"Bearer not-a-jwt")])[0] == 401


def test_middleware_rejects_when_the_idp_is_unreachable(oidc_env: None) -> None:
    import requests

    middleware = JwtVerificationMiddleware(_ok_app)
    with patch("coa_common.auth.token_authorizer.requests.get", side_effect=requests.ConnectionError("down")):
        assert _run(middleware, "/invocations", [(b"authorization", f"Bearer {keycloak_token()}".encode())])[0] == 401


def test_middleware_exempts_probes() -> None:
    middleware = JwtVerificationMiddleware(_ok_app, token_authorizer=MagicMock(side_effect=AssertionError))
    assert _run(middleware, "/ping", [])[0] == 200
