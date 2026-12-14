# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The on-prem property graph: na_store's openCypher on Neo4j, without Neptune Analytics extensions."""

from __future__ import annotations

from typing import Any

import pytest
from coa_ontology.catalog import na_store
from coa_ontology.stores import cypher_client
from coa_ontology.stores.cypher_client import CypherClient, translate_neptune_cypher
from coa_ontology.stores.neo4j_graph import Neo4jGraphStore, Neo4jVectorStore

pytestmark = pytest.mark.unit


class _Record:
    def __init__(self, row: dict):
        self._row = row

    def data(self) -> dict:
        return self._row


class FakeDriver:
    """Records statements; answers each with the next queued row list (default: none)."""

    def __init__(self) -> None:
        self.statements: list[tuple[str, dict]] = []
        self.answers: list[list[dict]] = []

    def execute_query(self, query: str, params: dict | None = None, **_kw: Any):
        self.statements.append((query, params or {}))
        if query.startswith("CREATE CONSTRAINT") or query.startswith("CREATE INDEX"):
            return [], None, []
        rows = self.answers.pop(0) if self.answers else []
        return [_Record(r) for r in rows], None, []

    def data_statements(self) -> list[tuple[str, dict]]:
        return [s for s in self.statements if not s[0].startswith(("CREATE CONSTRAINT", "CREATE INDEX"))]


@pytest.fixture
def driver(monkeypatch) -> FakeDriver:
    fake = FakeDriver()
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    client = CypherClient("bolt://neo4j:7687", driver=fake)
    monkeypatch.setattr(cypher_client, "default_client", lambda: client)
    return fake


class TestTranslate:
    @pytest.mark.parametrize(
        ("neptune", "neo4j"),
        [
            ("RETURN id(n) AS uri", "RETURN n.`~id` AS uri"),
            ("MATCH (e) WHERE id(e) = $nid", "MATCH (e) WHERE e.`~id` = $nid"),
            ("RETURN id( t ) AS tag, elementId(t) AS x", "RETURN t.`~id` AS tag, elementId(t) AS x"),
            ("MATCH (n {`~id`: $nid}) RETURN n.nid(x)", "MATCH (n {`~id`: $nid}) RETURN n.nid(x)"),
        ],
    )
    def test_id_function_becomes_the_id_property(self, neptune, neo4j):
        assert translate_neptune_cypher(neptune) == neo4j


class TestNaStoreOnNeo4j:
    def test_schema_is_created_once(self, driver):
        na_store.health_check()
        na_store.health_check()
        constraints = [q for q, _ in driver.statements if q.startswith("CREATE CONSTRAINT")]
        assert len(constraints) == len(cypher_client.ID_LABELS)

    def test_queries_are_translated(self, driver):
        driver.answers = [[], [{"uri": "urn:o", "title": "T"}], [], []]
        na_store.create_ontology({"uri": "urn:o", "title": "T"}, namespace="sales")
        sent = " ".join(q for q, _ in driver.data_statements())
        assert "id(" not in sent
        assert "n.`~id` AS uri" in sent

    def test_embedding_upsert_is_a_property(self, driver):
        na_store.store_embedding(
            {
                "ontology_id": "o",
                "entity_uri": "urn:c",
                "entity_type": "class",
                "embedding_type": "label",
                "model_id": "m",
                "vector": [0.5, 0.5],
            },
            namespace="sales",
        )
        sent = driver.data_statements()
        assert not any("neptune.algo" in q for q, _ in sent)
        upsert = next(p for q, p in sent if "SET e.embedding = $vec" in q)
        assert upsert["vec"][:2] == [0.5, 0.5]
        assert len(upsert["vec"]) == na_store.VSS_DIMENSION

    def test_batch_upsert_uses_parameters(self, driver):
        items = [
            {
                "ontology_id": "o",
                "entity_uri": f"urn:c{i}",
                "entity_type": "property",
                "embedding_type": "label",
                "model_id": "m",
                "vector": [float(i)],
            }
            for i in range(3)
        ]
        na_store.store_embeddings_batch(items, namespace="sales")
        sent = driver.data_statements()
        assert not any("neptune.algo" in q for q, _ in sent)
        rows = next(p["rows"] for q, p in sent if "SET e.embedding = r.embedding" in q)
        assert [r["embedding"][0] for r in rows] == [0.0, 1.0, 2.0]

    def test_vector_read(self, driver):
        driver.answers = [[{"nid": "sales::emb/x", "dimensions": 2}], [{"embedding": [0.1, 0.2, 0.0]}]]
        [hit] = na_store.get_embeddings_for_entity("urn:x", namespace="sales")
        assert hit["vector"] == [0.1, 0.2]
        assert "RETURN e.embedding AS embedding" in driver.data_statements()[-1][0]

    def test_search_nearest_is_a_filtered_cosine_scan(self, driver):
        driver.answers = [[{"entity_uri": "urn:c", "score": 0.9}]]
        rows = na_store.search_nearest([1.0, 0.0], "label", "m", ontology_id="o", top_k=5, namespace="sales")
        assert rows == [{"entity_uri": "urn:c", "score": 0.9}]
        query, params = driver.data_statements()[-1]
        assert "vector.similarity.cosine(e.embedding, $vec)" in query
        assert "(2 * similarity - 1) AS score" in query
        assert "topK" not in query and "neptune" not in query
        assert params["ns"] == "sales" and params["oid"] == "o" and params["k"] == 5


class TestStores:
    def test_refuse_off_prem(self, monkeypatch):
        monkeypatch.delenv("COA_PLATFORM", raising=False)
        with pytest.raises(RuntimeError, match="COA_PLATFORM=onprem"):
            Neo4jGraphStore()
        with pytest.raises(RuntimeError, match="COA_PLATFORM=onprem"):
            Neo4jVectorStore()

    def test_health(self, driver):
        driver.answers = [[{"ok": 1}], [{"ok": 1}]]
        assert Neo4jGraphStore("sales").health_check() == {"status": "healthy"}
        assert Neo4jVectorStore("sales").health_check() == {"status": "healthy"}

    def test_graph_store_writes_through_neo4j(self, driver):
        Neo4jGraphStore("sales").store_class("urn:o", "urn:o#C", labels=["C"], super_classes=["urn:o#B"])
        queries = [q for q, _ in driver.data_statements()]
        assert any("MERGE (c:Class" in q for q in queries)
        assert any("SUBCLASS_OF" in q for q in queries)


def test_aws_keeps_neptune_analytics(monkeypatch):
    monkeypatch.delenv("COA_PLATFORM", raising=False)

    def _no_neo4j():
        raise AssertionError("Neo4j used on AWS")

    class _Payload:
        def read(self):
            return b'{"results": [{"ok": 1}]}'

    class _Boto:
        def execute_query(self, **kwargs):
            assert kwargs["language"] == "OPEN_CYPHER"
            return {"payload": _Payload()}

    monkeypatch.setattr(cypher_client, "default_client", _no_neo4j)
    monkeypatch.setattr(na_store, "_get_client", lambda: _Boto())
    assert na_store.health_check() == {"status": "healthy"}


def test_client_from_env(monkeypatch):
    monkeypatch.setenv("COA_CYPHER_URI", "neo4j://graph:7687")
    monkeypatch.setenv("COA_CYPHER_USERNAME", "neo4j")
    monkeypatch.delenv("COA_CYPHER_PASSWORD", raising=False)
    with pytest.raises(ValueError, match="COA_CYPHER_PASSWORD"):
        CypherClient.from_env()
    monkeypatch.setenv("COA_CYPHER_PASSWORD", "pw")
    client = CypherClient.from_env()
    assert client._uri == "neo4j://graph:7687" and client._auth == ("neo4j", "pw")
