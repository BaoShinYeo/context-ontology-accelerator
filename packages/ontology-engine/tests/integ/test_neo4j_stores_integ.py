# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Neo4jGraphStore / Neo4jVectorStore against a live Neo4j Community (5.18+).

    docker run -d -p 7687:7687 -e NEO4J_AUTH=neo4j/coa-test-pw neo4j:5-community
    COA_PLATFORM=onprem COA_CYPHER_URI=bolt://localhost:7687 COA_CYPHER_USERNAME=neo4j \
    COA_CYPHER_PASSWORD=coa-test-pw pytest -m integ tests/integ
"""

from __future__ import annotations

import math
import os
import uuid

import pytest
from coa_ontology.stores import cypher_client
from coa_ontology.stores.neo4j_graph import Neo4jGraphStore, Neo4jVectorStore

pytestmark = [
    pytest.mark.integ,
    pytest.mark.skipif(not os.environ.get("COA_CYPHER_URI"), reason="COA_CYPHER_URI not set"),
]


@pytest.fixture
def namespace(monkeypatch) -> str:
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    cypher_client.default_client.cache_clear()
    return f"it{uuid.uuid4().hex[:8]}"


def _unit(*xs: float) -> list[float]:
    n = math.sqrt(sum(x * x for x in xs))
    return [x / n for x in xs]


def test_graph_and_vectors(namespace: str):
    graph, vectors = Neo4jGraphStore(namespace), Neo4jVectorStore(namespace)
    assert graph.health_check() == {"status": "healthy"}
    onto = f"https://example.test/onto/{namespace}"
    created = graph.create_ontology({"uri": onto, "title": "Sales", "domain_tags": ["retail"]})
    assert created["uri"] == onto and created["domain_tags"] == ["retail"]
    graph.store_class(onto, f"{onto}#Customer", labels=["Customer"])
    graph.store_class(onto, f"{onto}#Order", labels=["Order"])

    common = {"ontology_id": onto, "entity_type": "class", "embedding_type": "label", "model_id": "m"}
    vectors.store_embedding({**common, "entity_uri": f"{onto}#Customer", "vector": _unit(1.0, 0.0, 0.0)})
    vectors.store_embeddings_batch([{**common, "entity_uri": f"{onto}#Order", "vector": _unit(0.0, 1.0, 0.0)}])

    [stored] = vectors.get_embeddings_for_entity(f"{onto}#Customer")
    assert stored["vector"] == pytest.approx(_unit(1.0, 0.0, 0.0))

    hits = vectors.search_nearest(_unit(0.9, 0.1, 0.0), "label", "m", entity_type="class", ontology_id=onto, top_k=2)
    assert [h.entity_uri for h in hits] == [f"{onto}#Customer", f"{onto}#Order"]
    assert hits[0].score == pytest.approx(0.9 / math.sqrt(0.82), abs=1e-4)

    assert vectors.delete_embeddings_for_ontology(onto) == 2
    assert graph.delete_ontology(onto)
    assert graph.get_ontology_by_uri(onto) is None
