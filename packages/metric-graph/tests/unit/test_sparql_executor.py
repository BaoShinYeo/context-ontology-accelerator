# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The on-prem SPARQL executor: the guarded text as issued, basic auth, no Neptune hints, no SigV4."""

from __future__ import annotations

import base64
import json
from collections.abc import Mapping
from pathlib import Path
from urllib.parse import parse_qs

import pytest
from coa_common.sparql_endpoint import SparqlEndpointConfig

from coa_metric_graph import deployed
from coa_metric_graph.admission import load_sources
from coa_metric_graph.models import AdmissionError, Source
from coa_metric_graph.neptune_executor import HttpResponse, NeptuneConfigError, NeptuneExecutor
from coa_metric_graph.remote_engine import EngineFailure, guarded
from coa_metric_graph.sparql_executor import SparqlEndpointExecutor

pytestmark = pytest.mark.unit

AFFINITY = Path(__file__).resolve().parents[1] / "fixtures" / "affinity" / "prototype"
GRAPH = "https://example.test/affinity/graph"
SCHEMA = "https://example.test/affinity/schema/"
SELECT = f"SELECT ?member WHERE {{ GRAPH <{GRAPH}> {{ ?member <{SCHEMA}dma> ?d . }} }}"
CONFIG = SparqlEndpointConfig(query_url="http://fuseki:3030/coa/query", username="metrics", password="pw")
RESULTS = json.dumps({"head": {"vars": ["member"]}, "results": {"bindings": []}}).encode()


class FakeHttp:
    def __init__(self, response: HttpResponse | None = None) -> None:
        self.calls: list[tuple[str, bytes, dict[str, str], float]] = []
        self.response = response or HttpResponse(200, RESULTS)

    def __call__(self, url: str, body: bytes, headers: Mapping[str, str], timeout: float) -> HttpResponse:
        self.calls.append((url, body, dict(headers), timeout))
        return self.response


@pytest.fixture
def source() -> Source:
    return load_sources(AFFINITY / "sources.json")["affinity"]


def test_sends_the_guarded_text_without_hints(source: Source) -> None:
    http = FakeHttp()
    executor = SparqlEndpointExecutor(CONFIG, http=http)
    assert executor.select(guarded(SELECT, source), 5.0) == RESULTS
    [(url, body, headers, timeout)] = http.calls
    assert url == CONFIG.query_url
    assert parse_qs(body.decode())["query"] == [SELECT]
    assert headers["Authorization"] == "Basic " + base64.b64encode(b"metrics:pw").decode()
    assert headers["Accept"] == "application/sparql-results+json"
    assert not any(h.lower().startswith("x-amz") for h in headers)
    assert timeout == 5.0


def test_sends_only_a_guarded_query() -> None:
    http = FakeHttp()
    with pytest.raises(AdmissionError):
        SparqlEndpointExecutor(CONFIG, http=http).select(SELECT, 5.0)  # type: ignore[arg-type]
    assert http.calls == []


def test_an_error_status_is_an_engine_failure(source: Source) -> None:
    executor = SparqlEndpointExecutor(CONFIG, http=FakeHttp(HttpResponse(500, b"Server error")))
    with pytest.raises(EngineFailure, match="HTTP 500"):
        executor.select(guarded(SELECT, source), 5.0)


def test_from_env() -> None:
    executor = SparqlEndpointExecutor.from_env({"COA_SPARQL_QUERY_URL": CONFIG.query_url, "COA_GRAPH_ROW_CAP": "50"})
    assert executor.config.query_url == CONFIG.query_url
    assert executor.row_cap == 50
    with pytest.raises(NeptuneConfigError, match="COA_SPARQL_QUERY_URL"):
        SparqlEndpointExecutor.from_env({})


def test_platform_picks_the_executor(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COA_SPARQL_QUERY_URL", CONFIG.query_url)
    monkeypatch.setenv("COA_GRAPH_NEPTUNE_ENDPOINT", "https://db.cluster-x.us-east-1.neptune.amazonaws.com:8182")
    monkeypatch.setenv("COA_GRAPH_NEPTUNE_REGION", "us-east-1")
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    assert isinstance(deployed.configured_executor(), SparqlEndpointExecutor)
    monkeypatch.delenv("COA_PLATFORM")
    assert isinstance(deployed.configured_executor(), NeptuneExecutor)
