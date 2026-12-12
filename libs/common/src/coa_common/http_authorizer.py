# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""OIDC bearer-token authorization for the on-prem HTTP services.

Two pieces, both configured from the same environment so any OIDC issuer
(Keycloak in the reference deployment) can replace Cognito:

- :func:`onprem_api_authorizer` is the API Gateway REQUEST authorizer step for
  :func:`coa_common.http_lambda_adapter.build_app`: it runs the existing
  control-plane authorizer Lambda handler (token check, role resolution, Cedar),
  so ``requestContext.authorizer`` is exactly what that handler produces on AWS.
- :class:`JwtVerificationMiddleware` stands in for the AgentCore Runtime inbound
  JWT authorizer in front of the context manager and the MCP server: it verifies
  the token and rejects the request, leaving authorization to the service.

Environment:
    COA_OIDC_ISSUER: Expected ``iss`` (e.g. ``https://keycloak/realms/coa``).
    COA_OIDC_AUDIENCE: Accepted ``aud`` values, comma-separated; unset skips the check.
    COA_OIDC_JWKS_URL: JWKS endpoint; unset uses the issuer's OIDC discovery document.
    COA_OIDC_GROUPS_CLAIM: Claim holding group names (default ``groups``).
"""

from __future__ import annotations

import importlib
import json
import os
from collections.abc import Awaitable, Callable, Iterable, MutableMapping
from dataclasses import dataclass
from typing import Any

import structlog

from coa_common.auth import TokenAuthorizer, build_token_authorizer
from coa_common.http_lambda_adapter import AuthorizerHandler

logger = structlog.get_logger(__name__)

ISSUER_ENV = "COA_OIDC_ISSUER"
AUDIENCE_ENV = "COA_OIDC_AUDIENCE"
JWKS_URL_ENV = "COA_OIDC_JWKS_URL"
GROUPS_CLAIM_ENV = "COA_OIDC_GROUPS_CLAIM"

AUTHORIZER_HANDLER = "coa_control_plane.authorization.handler.handler"

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]
ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]


@dataclass(frozen=True)
class OidcSettings:
    """Issuer, accepted audiences, optional JWKS URL and group claim of the OIDC IdP."""

    issuer: str
    audiences: tuple[str, ...]
    jwks_url: str | None
    groups_claim: str

    @classmethod
    def from_env(cls) -> OidcSettings:
        """Read the ``COA_OIDC_*`` settings; the issuer is required."""
        issuer = os.environ.get(ISSUER_ENV, "").strip()
        if not issuer:
            raise RuntimeError(f"{ISSUER_ENV} must be set to verify bearer tokens on-prem")
        audiences = tuple(a.strip() for a in os.environ.get(AUDIENCE_ENV, "").split(",") if a.strip())
        return cls(
            issuer=issuer,
            audiences=audiences,
            jwks_url=os.environ.get(JWKS_URL_ENV, "").strip() or None,
            groups_claim=os.environ.get(GROUPS_CLAIM_ENV, "").strip() or "groups",
        )


def build_oidc_token_authorizer(settings: OidcSettings | None = None) -> TokenAuthorizer:
    """The shared token authorizer configured for the on-prem OIDC issuer."""
    settings = settings or OidcSettings.from_env()
    return build_token_authorizer(
        issuer=settings.issuer,
        region="",
        client_id=settings.audiences or None,
        jwks_uri=settings.jwks_url,
        group_claim_name=settings.groups_claim,
    )


def onprem_api_authorizer() -> AuthorizerHandler:
    """The control-plane authorizer Lambda handler, imported on first use.

    Imported by name: ``coa-common`` cannot depend on ``coa-control-plane``, and
    the handler reads its configuration (``COA_OIDC_*`` on-prem) when first called.
    """
    module_name, _, attr = AUTHORIZER_HANDLER.rpartition(".")
    loaded: list[AuthorizerHandler] = []

    def authorize(event: dict[str, Any], context: Any) -> dict[str, Any]:
        if not loaded:
            loaded.append(getattr(importlib.import_module(module_name), attr))
        return loaded[0](event, context)

    return authorize


class JwtVerificationMiddleware:
    """ASGI middleware that admits only requests carrying a valid OIDC bearer token.

    Verified claims are put on ``scope["state"]["oidc_claims"]``. Paths in
    ``exempt_paths`` (health and readiness probes) pass through unchecked.
    """

    def __init__(
        self,
        app: ASGIApp,
        *,
        token_authorizer: TokenAuthorizer | None = None,
        exempt_paths: Iterable[str] = ("/ping", "/health"),
    ) -> None:
        """Wrap ``app``; the token authorizer is built from ``COA_OIDC_*`` when not given."""
        self._app = app
        self._token_authorizer = token_authorizer
        self._exempt = frozenset(exempt_paths)

    def _authorizer(self) -> TokenAuthorizer:
        if self._token_authorizer is None:
            self._token_authorizer = build_oidc_token_authorizer()
        return self._token_authorizer

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Verify the bearer token of HTTP and WebSocket requests outside the exempt paths."""
        if scope["type"] not in ("http", "websocket") or scope.get("path") in self._exempt:
            await self._app(scope, receive, send)
            return
        header = next((v.decode("latin-1") for k, v in scope.get("headers", []) if k.lower() == b"authorization"), "")
        try:
            claims = self._authorizer().verify_claims(header)
        except ValueError as exc:
            logger.warning("bearer_token_rejected", path=scope.get("path"), error=str(exc))
            await _reject(scope, send)
            return
        except Exception:
            logger.exception("bearer_token_verification_failed", path=scope.get("path"))
            await _reject(scope, send)
            return
        scope.setdefault("state", {})["oidc_claims"] = claims
        await self._app(scope, receive, send)


async def _reject(scope: Scope, send: Send) -> None:
    if scope["type"] == "websocket":
        await send({"type": "websocket.close", "code": 1008})
        return
    body = json.dumps({"message": "Unauthorized"}).encode()
    await send(
        {
            "type": "http.response.start",
            "status": 401,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
                (b"www-authenticate", b"Bearer"),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})
