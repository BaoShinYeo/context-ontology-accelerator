# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""SPARQL 1.1 protocol client for a self-hosted store (Apache Jena Fuseki).

The on-prem counterpart of the SigV4 transport in ``neptune_db_graph``: SPARQL 1.1
query and update over HTTP basic auth, plus Graph Store Protocol uploads and reads.
Endpoint URLs and credentials come from :class:`coa_common.sparql_endpoint.SparqlEndpointConfig`.

Like the Neptune transport, failures log the status and timing but never the request
text or the server's message: an ontology PATCH puts namespace data into the update,
and a parse error quotes it back.
"""

from __future__ import annotations

import logging
import threading
import time
from functools import cache
from urllib.parse import urlencode

import httpx
from coa_common.sparql_endpoint import SparqlEndpointConfig, strip_neptune_query_hints

log = logging.getLogger(__name__)

DEFAULT_TIMEOUT_S = 30.0
BULK_TIMEOUT_S = 120.0


class SparqlEndpointClient:
    """Synchronous SPARQL 1.1 query/update and Graph Store Protocol client."""

    def __init__(
        self,
        config: SparqlEndpointConfig,
        *,
        timeout_s: float = DEFAULT_TIMEOUT_S,
        transport: httpx.BaseTransport | None = None,
    ):
        """Bind the client to one endpoint configuration.

        Args:
            config: Endpoint URLs and basic-auth credentials.
            timeout_s: Read budget for a query; updates and GSP transfers get at least
                :data:`BULK_TIMEOUT_S`.
            transport: An httpx transport override (tests pass ``httpx.MockTransport``).
        """
        self._config = config
        self._timeout_s = timeout_s
        self._transport = transport
        self._http: httpx.Client | None = None
        self._lock = threading.Lock()

    @property
    def config(self) -> SparqlEndpointConfig:
        """The endpoint configuration this client talks to."""
        return self._config

    def _client(self) -> httpx.Client:
        if self._http is None:
            with self._lock:
                if self._http is None:
                    self._http = httpx.Client(
                        timeout=self._timeout_s, transport=self._transport, headers=self._config.auth_headers()
                    )
        return self._http

    def close(self) -> None:
        """Close the pooled HTTP client, if one was opened."""
        if self._http is not None:
            self._http.close()
            self._http = None

    def _send(self, op: str, method: str, url: str, *, timeout_s: float, **kwargs) -> httpx.Response:
        started = time.perf_counter()
        r = self._client().request(method, url, timeout=timeout_s, **kwargs)
        elapsed_ms = (time.perf_counter() - started) * 1000
        if r.status_code >= 400 and not (op == "gsp get" and r.status_code == 404):
            log.error("SPARQL %s failed (%d) %.0fms", op, r.status_code, elapsed_ms)
            r.raise_for_status()
        log.info("SPARQL %s %.0fms", op, elapsed_ms)
        return r

    def query(self, sparql: str, *, accept: str = "application/sparql-results+json") -> dict:
        """Run a SELECT or ASK query and return the SPARQL 1.1 JSON results document."""
        r = self.query_response(sparql, accept=accept)
        return r.json()

    def query_response(self, sparql: str, *, accept: str) -> httpx.Response:
        """Run any query form and return the raw response (CONSTRUCT/DESCRIBE parse it themselves)."""
        body = urlencode({"query": strip_neptune_query_hints(sparql)})
        return self._send(
            "query",
            "POST",
            self._config.query_url,
            timeout_s=self._timeout_s,
            content=body,
            headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": accept},
        )

    def update(self, sparql: str) -> None:
        """Run a SPARQL 1.1 update."""
        body = urlencode({"update": sparql})
        self._send(
            "update",
            "POST",
            self._config.require_update_url(),
            timeout_s=max(self._timeout_s, BULK_TIMEOUT_S),
            content=body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )

    def gsp_post(self, graph_uri: str, turtle: str) -> dict:
        """Merge a Turtle document into a named graph (GSP ``POST``); ``"default"`` is the default graph."""
        data = turtle.encode("utf-8")
        self._send(
            "gsp post",
            "POST",
            self._config.gsp_graph_url(graph_uri),
            timeout_s=max(self._timeout_s, BULK_TIMEOUT_S),
            content=data,
            headers={"Content-Type": "text/turtle; charset=utf-8"},
        )
        return {"graph_uri": graph_uri, "bytes_loaded": len(data), "status": "ok"}

    def gsp_get(self, graph_uri: str) -> str | None:
        """Read a named graph as Turtle (GSP ``GET``), or ``None`` when the store has no such graph."""
        r = self._send(
            "gsp get",
            "GET",
            self._config.gsp_graph_url(graph_uri),
            timeout_s=max(self._timeout_s, BULK_TIMEOUT_S),
            headers={"Accept": "text/turtle"},
        )
        return None if r.status_code == 404 else r.text

    def ping(self) -> bool:
        """Whether the query endpoint answers a trivial ``ASK``."""
        return bool(self.query("ASK {}").get("boolean", False))


@cache
def default_client() -> SparqlEndpointClient:
    """The process-wide client the ``COA_SPARQL_*`` environment configures."""
    return SparqlEndpointClient(SparqlEndpointConfig.from_env())
