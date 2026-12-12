# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""SPARQL 1.1 GraphClient for a self-hosted store (``COA_PLATFORM=onprem``).

The on-prem counterpart of :class:`NeptuneGraphClient`: the same read-only protocol,
write guard, response byte cap and retry policy, sent to the
``COA_SPARQL_QUERY_URL`` endpoint (Apache Jena Fuseki by default) with HTTP basic
auth instead of SigV4. Neptune query hints that the T-Box readers and the SPARQL
firewall add are removed before sending, since any other engine would match them as
triple patterns and return nothing.
"""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
from coa_common.sparql_endpoint import SparqlEndpointConfig, strip_neptune_query_hints

from .neptune import NeptuneGraphClient


class SparqlGraphClient(NeptuneGraphClient):
    """GraphClient over the standard SPARQL 1.1 protocol with basic auth."""

    def __init__(
        self,
        config: SparqlEndpointConfig | None = None,
        *,
        enforce_read_only: bool = True,
        retry_timeouts: bool = True,
        max_body_bytes: int | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        """Configure the endpoint; see :class:`NeptuneGraphClient` for the guard and bound options.

        Raises:
            SparqlEndpointConfigError: If no config is given and ``COA_SPARQL_QUERY_URL`` is unset.
        """
        self._config = config or SparqlEndpointConfig.from_env()
        self._endpoint = self._config.query_url
        self._enforce_read_only = enforce_read_only
        self._retry_timeouts = retry_timeouts
        self._max_body_bytes = max_body_bytes
        self._transport = transport
        self._http: httpx.AsyncClient | None = None
        self._http_lock = asyncio.Lock()
        self._closed = False

    def _query_url(self) -> str:
        return self._config.query_url

    async def _sign_request(self, method: str, url: str, body: str = "") -> dict[str, str]:
        return self._config.auth_headers()

    async def _post_query(self, sparql: str, *, accept: str | None) -> httpx.Response:
        return await super()._post_query(strip_neptune_query_hints(sparql), accept=accept)

    async def health_check(self) -> dict[str, Any]:
        """Probe the endpoint with ``ASK {}``; returns a status dict, never raises."""
        try:
            resp = await self._post_query("ASK {}", accept="application/sparql-results+json")
            return {"status": "ok" if resp.json().get("boolean") is True else "degraded"}
        except Exception as e:
            return {"status": "error", "detail": str(e)}
