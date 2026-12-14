# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The on-prem SPARQL store: SPARQL 1.1 protocol and GSP over basic auth, no SigV4."""

from __future__ import annotations

import base64
import logging
from urllib.parse import parse_qs

import httpx
import pytest
from coa_common.sparql_endpoint import SparqlEndpointConfig
from coa_ontology.stores import neptune_db_graph as ndb
from coa_ontology.stores import sparql_endpoint
from coa_ontology.stores.fuseki_graph import FusekiGraphStore
from coa_ontology.stores.sparql_endpoint import SparqlEndpointClient

pytestmark = pytest.mark.unit

CONFIG = SparqlEndpointConfig(
    query_url="http://fuseki:3030/coa/query",
    update_url="http://fuseki:3030/coa/update",
    gsp_url="http://fuseki:3030/coa/data",
    username="admin",
    password="s3cret",
)
BASIC = "Basic " + base64.b64encode(b"admin:s3cret").decode()
SELECT_OK = {"head": {"vars": ["x"]}, "results": {"bindings": [{"x": {"type": "literal", "value": "1"}}]}}
EMPTY: dict = {"head": {"vars": []}, "results": {"bindings": []}}


class Recorder:
    """An httpx MockTransport that records requests and answers from a queue."""

    def __init__(self, *responses: httpx.Response):
        self.requests: list[httpx.Request] = []
        self._responses = list(responses)
        self.transport = httpx.MockTransport(self._handle)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self._responses.pop(0) if self._responses else httpx.Response(200, json=EMPTY)

    def form(self, i: int = -1) -> dict[str, list[str]]:
        return parse_qs(self.requests[i].content.decode())


@pytest.fixture
def recorder() -> Recorder:
    return Recorder()


@pytest.fixture
def client(recorder: Recorder) -> SparqlEndpointClient:
    return SparqlEndpointClient(CONFIG, transport=recorder.transport)


class TestSparqlEndpointClient:
    def test_query_posts_form_with_basic_auth(self, client, recorder):
        recorder._responses = [httpx.Response(200, json=SELECT_OK)]
        assert client.query("SELECT ?x WHERE { ?x ?p ?o }") == SELECT_OK
        req = recorder.requests[0]
        assert req.method == "POST"
        assert str(req.url) == CONFIG.query_url
        assert req.headers["Authorization"] == BASIC
        assert req.headers["Accept"] == "application/sparql-results+json"
        assert req.headers["Content-Type"] == "application/x-www-form-urlencoded"
        assert recorder.form()["query"] == ["SELECT ?x WHERE { ?x ?p ?o }"]
        assert "X-Amz-Date" not in req.headers

    def test_query_drops_neptune_timeout_hint(self, client, recorder):
        client.query(
            "PREFIX hint: <http://aws.amazon.com/neptune/vocab/v01/QueryHints#>\n"
            "SELECT ?s WHERE { hint:Query hint:queryTimeout 8000 . ?s ?p ?o }"
        )
        sent = recorder.form()["query"][0]
        assert "hint" not in sent
        assert "?s ?p ?o" in sent

    def test_update_goes_to_update_url(self, client, recorder):
        client.update("DROP SILENT GRAPH <urn:g>")
        assert str(recorder.requests[0].url) == CONFIG.update_url
        assert recorder.form()["update"] == ["DROP SILENT GRAPH <urn:g>"]

    def test_update_without_update_url_is_refused(self, recorder):
        bare = SparqlEndpointClient(SparqlEndpointConfig(query_url=CONFIG.query_url), transport=recorder.transport)
        with pytest.raises(ValueError, match="COA_SPARQL_UPDATE_URL"):
            bare.update("CLEAR DEFAULT")
        assert recorder.requests == []

    def test_gsp_post_targets_the_named_graph(self, client, recorder):
        result = client.gsp_post("https://ex.org/g/a b", "<urn:s> <urn:p> <urn:o> .")
        req = recorder.requests[0]
        assert str(req.url) == "http://fuseki:3030/coa/data?graph=https%3A%2F%2Fex.org%2Fg%2Fa%20b"
        assert req.headers["Content-Type"].startswith("text/turtle")
        assert req.content == b"<urn:s> <urn:p> <urn:o> ."
        assert result == {"graph_uri": "https://ex.org/g/a b", "bytes_loaded": 25, "status": "ok"}

    def test_gsp_default_graph(self, client, recorder):
        client.gsp_post("default", "")
        assert str(recorder.requests[0].url) == "http://fuseki:3030/coa/data?default"

    def test_gsp_get_404_is_none(self, recorder):
        recorder._responses = [httpx.Response(404), httpx.Response(200, text="<a> <b> <c> .")]
        c = SparqlEndpointClient(CONFIG, transport=recorder.transport)
        assert c.gsp_get("urn:missing") is None
        assert c.gsp_get("urn:there") == "<a> <b> <c> ."
        assert recorder.requests[0].method == "GET"
        assert recorder.requests[0].headers["Accept"] == "text/turtle"

    def test_failure_logs_status_not_text(self, recorder, caplog):
        recorder._responses = [httpx.Response(400, text="Parse error near 'Jane Patient'")]
        c = SparqlEndpointClient(CONFIG, transport=recorder.transport)
        with caplog.at_level(logging.ERROR), pytest.raises(httpx.HTTPStatusError):
            c.update('INSERT DATA { <urn:s> <urn:p> "Jane Patient" }')
        assert "400" in caplog.text
        assert "Jane Patient" not in caplog.text

    def test_no_username_sends_no_auth(self, recorder):
        anon = SparqlEndpointClient(SparqlEndpointConfig(query_url=CONFIG.query_url), transport=recorder.transport)
        anon.query("ASK {}")
        assert "Authorization" not in recorder.requests[0].headers


class TestFusekiGraphStore:
    def test_round_trips_turtle_through_gsp(self, client, recorder):
        recorder._responses = [httpx.Response(204), httpx.Response(200, text="<a> <b> <c> .")]
        store = FusekiGraphStore(namespace="sales", client=client)
        loaded = store.load_turtle("https://ex.org/onto", "<a> <b> <c> .")
        assert loaded["status"] == "ok"
        assert store.get_graph_turtle("https://ex.org/onto") == "<a> <b> <c> ."
        post, get = recorder.requests
        assert post.url.params["graph"] == get.url.params["graph"] == loaded["graph_uri"]
        assert "/sales/" in loaded["graph_uri"]

    def test_delete_drops_the_graph_via_update(self, client, recorder):
        store = FusekiGraphStore(namespace="sales", client=client)
        store.delete_ontology("https://ex.org/onto")
        updates = [
            recorder.form(i)["update"][0] for i, r in enumerate(recorder.requests) if str(r.url) == CONFIG.update_url
        ]
        assert any("DROP SILENT GRAPH" in u for u in updates)

    def test_store_class_inserts_through_update(self, client, recorder):
        store = FusekiGraphStore(namespace="sales", client=client)
        store.store_class("https://ex.org/onto", "https://ex.org/onto#Customer", labels=["Customer"])
        updates = [recorder.form(i)["update"][0] for i in range(len(recorder.requests))]
        assert any("INSERT DATA" in u and "https://ex.org/onto#Customer" in u for u in updates)

    def test_health_check(self, recorder):
        recorder._responses = [httpx.Response(200, json={"head": {}, "boolean": True})]
        store = FusekiGraphStore(client=SparqlEndpointClient(CONFIG, transport=recorder.transport))
        assert store.health_check() == {"status": "ok"}
        assert recorder.form()["query"] == ["ASK {}"]

    def test_never_uses_the_neptune_transport(self, client, monkeypatch):
        def _neptune(*_a, **_k):
            raise AssertionError("Neptune transport used")

        monkeypatch.setattr(ndb, "_sparql_query", _neptune)
        monkeypatch.setattr(ndb, "_sparql_update", _neptune)
        store = FusekiGraphStore(namespace="sales", client=client)
        store.count_classes_and_properties("https://ex.org/onto")
        store.delete_ontology("https://ex.org/onto")


class TestModuleTransportOnPrem:
    """Module-level helpers (rules dry-run, metric lookups) follow COA_PLATFORM."""

    def test_onprem_routes_to_the_sparql_endpoint(self, client, recorder, monkeypatch):
        monkeypatch.setenv("COA_PLATFORM", "onprem")
        monkeypatch.setattr(sparql_endpoint, "default_client", lambda: client)
        monkeypatch.setattr(ndb, "NDB_ENDPOINT", "")
        recorder._responses = [httpx.Response(200, json=SELECT_OK)]
        assert ndb._sparql_query("SELECT ?x WHERE { ?x ?p ?o }") == SELECT_OK
        ndb._sparql_update("CLEAR SILENT GRAPH <urn:g>")
        ndb._gsp_post_turtle("urn:g", "<a> <b> <c> .")
        assert [str(r.url).split("?")[0] for r in recorder.requests] == [
            CONFIG.query_url,
            CONFIG.update_url,
            CONFIG.gsp_url,
        ]

    def test_aws_keeps_the_neptune_transport(self, monkeypatch):
        monkeypatch.delenv("COA_PLATFORM", raising=False)

        def _no_onprem():
            raise AssertionError("on-prem client built on AWS")

        monkeypatch.setattr(sparql_endpoint, "default_client", _no_onprem)
        monkeypatch.setattr(ndb, "NDB_ENDPOINT", "")
        with pytest.raises(RuntimeError, match="NDB_ENDPOINT"):
            ndb._sparql_query("ASK {}")
