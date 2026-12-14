# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Lexical-graph stores on the self-hosted stack: URIs and Neptune-only openCypher."""

from __future__ import annotations

import pytest
from coa_common import onprem_lexical
from coa_serve.lexical.onprem import onprem_graph_store_uri, onprem_vector_store_uri, portable_node_ids
from coa_serve.tier3.agentic.tools.graph_tool import GraphTraversalTool
from graphrag_toolkit.lexical_graph.storage.graph.graph_store import format_id
from graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores import format_id_for_neptune

pytestmark = pytest.mark.unit


class _Store:
    def __init__(self, node_id):
        self.node_id = node_id
        self.calls: list[str] = []

    def execute_query_with_retry(self, cypher, params, **_kw):
        self.calls.append(cypher)
        return []


NEO4J = _Store(format_id)
NEPTUNE = _Store(format_id_for_neptune)


def test_uris(monkeypatch):
    monkeypatch.setenv("COA_CYPHER_URI", "neo4j://graph:7687")
    monkeypatch.setenv("COA_PGVECTOR_URI", "postgresql://pg:5432/coa")
    monkeypatch.setattr(onprem_lexical, "register_graphrag_factories", lambda: None)
    assert onprem_graph_store_uri() == "onprem+neo4j://graph:7687"
    assert onprem_vector_store_uri() == "onprem+postgresql://pg:5432/coa"


def test_neptune_cypher_is_unchanged():
    q = "MATCH (s) WHERE id(s) = $source_id RETURN id(c) AS chunk"
    assert portable_node_ids(q, NEPTUNE) == q


def test_id_function_reads_the_graphrag_id_property_on_neo4j():
    out = portable_node_ids("MATCH (s) WHERE id(s) = $x RETURN elementId(s), id( c ) AS chunk", NEO4J)
    assert "id(s)" not in out and "elementId(s)" in out
    assert "coalesce(s.entityId, s.chunkId, s.sourceId, s.topicId, s.statementId, s.factId) = $x" in out
    assert "coalesce(c.entityId," in out


async def test_graph_tool_rewrites_only_on_prem(monkeypatch):
    tool = GraphTraversalTool("onprem+neo4j://graph:7687")
    store = _Store(format_id)
    tool._store = store
    monkeypatch.delenv("COA_PLATFORM", raising=False)
    await tool._run_cypher("MATCH (s) WHERE id(s) = $x RETURN s", {})
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    await tool._run_cypher("MATCH (s) WHERE id(s) = $x RETURN s", {})
    assert store.calls[0] == "MATCH (s) WHERE id(s) = $x RETURN s"
    assert store.calls[1].startswith("MATCH (s) WHERE coalesce(s.entityId,")
