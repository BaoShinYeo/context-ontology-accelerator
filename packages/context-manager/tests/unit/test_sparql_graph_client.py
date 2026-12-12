# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The on-prem GraphClient: Neptune's read protocol over standard SPARQL 1.1 with basic auth."""

from __future__ import annotations

import base64
from urllib.parse import parse_qs

import httpx
import pytest
from coa_common.sparql_endpoint import SparqlEndpointConfig
from coa_serve.clients.neptune import NeptuneGraphClient, SPARQLValidationError
from coa_serve.clients.sparql_graph import SparqlGraphClient
from coa_serve.query_utils import NEPTUNE_HINT_PREFIX, query_timeout_hint

pytestmark = pytest.mark.unit

CONFIG = SparqlEndpointConfig(query_url="http://fuseki:3030/coa/query", username="reader", password="pw")
BASIC = "Basic " + base64.b64encode(b"reader:pw").decode()


def _client(responder, **kwargs) -> tuple[SparqlGraphClient, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return responder(request)

    return SparqlGraphClient(CONFIG, transport=httpx.MockTransport(handle), **kwargs), seen


def _select(*values: str):
    rows = [{"s": {"type": "uri", "value": v}} for v in values]
    return lambda _r: httpx.Response(200, json={"head": {"vars": ["s"]}, "results": {"bindings": rows}})


def _sent_query(request: httpx.Request) -> str:
    return parse_qs(request.content.decode())["query"][0]


async def test_query_uses_basic_auth_and_the_configured_url():
    client, seen = _client(_select("http://ex.org/a"))
    assert await client.query("SELECT ?s WHERE { ?s ?p ?o }") == [{"s": "http://ex.org/a"}]
    req = seen[0]
    assert str(req.url) == CONFIG.query_url
    assert req.headers["Authorization"] == BASIC
    assert not any(h.lower().startswith("x-amz") for h in req.headers)
    assert _sent_query(req).endswith("LIMIT 10000")


async def test_neptune_timeout_hint_is_not_sent():
    client, seen = _client(_select())
    sparql = f"{NEPTUNE_HINT_PREFIX}\nSELECT ?s WHERE {{ {query_timeout_hint(5)} ?s ?p ?o }} LIMIT 5"
    await client.query(sparql)
    sent = _sent_query(seen[0])
    assert "hint" not in sent
    assert "?s ?p ?o" in sent


async def test_write_guard_still_applies():
    client, seen = _client(_select())
    with pytest.raises(SPARQLValidationError):
        await client.query("DELETE WHERE { ?s ?p ?o }")
    assert seen == []


async def test_ask_and_construct():
    client, _ = _client(lambda _r: httpx.Response(200, json={"head": {}, "boolean": True}))
    assert await client.ask("ASK { ?s ?p ?o }") is True
    nt = "<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> .\n"
    client, seen = _client(lambda _r: httpx.Response(200, text=nt))
    assert await client.construct("CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }") == [
        {"subject": "http://ex.org/a", "predicate": "http://ex.org/p", "object": "http://ex.org/b"}
    ]
    assert seen[0].headers["Accept"] == "application/n-triples"


async def test_health_check():
    client, seen = _client(lambda _r: httpx.Response(200, json={"head": {}, "boolean": True}))
    assert await client.health_check() == {"status": "ok"}
    assert _sent_query(seen[0]) == "ASK {}"
    down, _ = _client(lambda _r: httpx.Response(503))
    assert (await down.health_check())["status"] == "error"


async def test_server_error_raises():
    client, _ = _client(lambda _r: httpx.Response(500))
    with pytest.raises(httpx.HTTPStatusError):
        await client.query("SELECT ?s WHERE { ?s ?p ?o }")


def test_reads_the_env_contract(monkeypatch):
    monkeypatch.setenv("COA_SPARQL_QUERY_URL", "http://f/ds/query")
    monkeypatch.delenv("COA_SPARQL_USERNAME", raising=False)
    assert SparqlGraphClient()._query_url() == "http://f/ds/query"


def test_sets_every_attribute_the_shared_read_path_uses():
    neptune_only = {"_region", "_port", "_base_url", "_session"}
    neptune = NeptuneGraphClient(endpoint="db.example", region="us-east-1")
    assert set(vars(neptune)) - neptune_only <= set(vars(SparqlGraphClient(CONFIG)))
