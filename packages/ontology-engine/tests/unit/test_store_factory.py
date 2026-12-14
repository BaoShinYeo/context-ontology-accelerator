# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""build_stores picks the backend from WORKBENCH_BACKEND, defaulting by COA_PLATFORM."""

from __future__ import annotations

import pytest
from coa_ontology.stores import factory, sparql_endpoint
from coa_ontology.stores.fuseki_graph import FusekiGraphStore
from coa_ontology.stores.na_graph import NeptuneAnalyticsGraphStore
from coa_ontology.stores.neo4j_graph import Neo4jGraphStore, Neo4jVectorStore
from coa_ontology.stores.neptune_db_graph import NeptuneDBGraphStore
from coa_ontology.stores.opensearch_vector import OpenSearchVectorStore

pytestmark = pytest.mark.unit


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(factory, "_store_cache", {})
    monkeypatch.delenv("WORKBENCH_BACKEND", raising=False)
    monkeypatch.delenv("COA_PLATFORM", raising=False)
    monkeypatch.setattr(sparql_endpoint, "default_client", lambda: object())


def test_aws_default_is_unchanged():
    graph, vector = factory.build_stores("sales")
    assert type(graph) is NeptuneDBGraphStore
    assert isinstance(vector, OpenSearchVectorStore)


def test_onprem_platform_selects_fuseki_and_opensearch(monkeypatch):
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    graph, vector = factory.build_stores("sales")
    assert isinstance(graph, FusekiGraphStore)
    assert isinstance(vector, OpenSearchVectorStore)
    assert graph._namespace == vector._namespace == "sales"


def test_explicit_backend_overrides_the_platform(monkeypatch):
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    monkeypatch.setenv("WORKBENCH_BACKEND", "na_only")
    graph, _ = factory.build_stores("sales")
    assert type(graph) is NeptuneAnalyticsGraphStore


def test_explicit_onprem_on_aws(monkeypatch):
    monkeypatch.setenv("WORKBENCH_BACKEND", " ONPREM ")
    graph, _ = factory.build_stores()
    assert isinstance(graph, FusekiGraphStore)


def test_onprem_neo4j(monkeypatch):
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    monkeypatch.setenv("WORKBENCH_BACKEND", "onprem_neo4j")
    graph, vector = factory.build_stores("sales")
    assert isinstance(graph, Neo4jGraphStore) and isinstance(vector, Neo4jVectorStore)


def test_cached_per_namespace(monkeypatch):
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    assert factory.build_stores("a") is factory.build_stores("a")
    assert factory.build_stores("a") is not factory.build_stores("b")


def test_unknown_backend_lists_the_choices(monkeypatch):
    monkeypatch.setenv("WORKBENCH_BACKEND", "falkordb")
    with pytest.raises(ValueError, match="onprem, onprem_neo4j"):
        factory.build_stores()
