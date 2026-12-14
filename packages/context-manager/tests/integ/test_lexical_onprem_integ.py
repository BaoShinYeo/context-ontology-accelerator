# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""graphrag opens the on-prem Neo4j through the ``onprem+`` factory, and rewritten ``id()`` Cypher runs on it.

    docker run -d -p 7687:7687 -e NEO4J_AUTH=neo4j/coa-test-pw neo4j:5-community
    COA_CYPHER_URI=bolt://localhost:7687 COA_CYPHER_USERNAME=neo4j COA_CYPHER_PASSWORD=coa-test-pw \
    pytest -m integ tests/integ
"""

from __future__ import annotations

import os
import uuid

import pytest
from coa_serve.lexical.onprem import onprem_graph_store_uri, portable_node_ids

pytestmark = [
    pytest.mark.integ,
    pytest.mark.skipif(not os.environ.get("COA_CYPHER_URI"), reason="COA_CYPHER_URI not set"),
]


def test_graph_store_and_portable_ids():
    from graphrag_toolkit.lexical_graph.storage import GraphStoreFactory

    store = GraphStoreFactory.for_graph_store(onprem_graph_store_uri(), config={"connect_timeout": 5})
    chunk_id = f"chunk-{uuid.uuid4().hex[:8]}"
    store.execute_query("CREATE (:`__ItChunk__` {chunkId: $id, value: 'text'})", {"id": chunk_id})
    try:
        rows = store.execute_query(
            portable_node_ids("MATCH (c:`__ItChunk__`) WHERE id(c) IN $ids RETURN id(c) AS chunk", store),
            {"ids": [chunk_id]},
        )
        assert rows == [{"chunk": chunk_id}]
    finally:
        store.execute_query("MATCH (c:`__ItChunk__`) DETACH DELETE c")
