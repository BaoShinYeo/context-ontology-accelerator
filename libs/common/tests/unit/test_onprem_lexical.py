# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import pytest
from coa_common import onprem_lexical

pytestmark = pytest.mark.unit

graphrag = pytest.importorskip("graphrag_toolkit.lexical_graph.storage")


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("COA_CYPHER_URI", "bolt://neo4j:7687")
    monkeypatch.setenv("COA_CYPHER_USERNAME", "neo4j")
    monkeypatch.setenv("COA_CYPHER_PASSWORD", "graph-secret")
    monkeypatch.setenv("COA_PGVECTOR_URI", "postgresql://pg:5432/coa?sslmode=disable")
    monkeypatch.setenv("COA_PGVECTOR_USERNAME", "coa")
    monkeypatch.setenv("COA_PGVECTOR_PASSWORD", "vector-secret")


def test_uris_carry_no_credentials(env):
    assert onprem_lexical.graph_store_uri() == "onprem+bolt://neo4j:7687"
    assert onprem_lexical.vector_store_uri() == "onprem+postgresql://pg:5432/coa?sslmode=disable"


def test_missing_uri(monkeypatch):
    monkeypatch.delenv("COA_CYPHER_URI", raising=False)
    with pytest.raises(ValueError, match="COA_CYPHER_URI"):
        onprem_lexical.graph_store_uri()


def test_graph_factory_opens_neo4j_with_env_credentials(env):
    store = graphrag.GraphStoreFactory.for_graph_store(onprem_lexical.graph_store_uri())
    assert type(store).__name__ == "Neo4jDatabaseClient"
    assert store.connection_string == "bolt://neo4j:7687"
    assert (store.username, store.password) == ("neo4j", "graph-secret")


def test_graph_factory_leaves_other_uris_alone(env):
    onprem_lexical.register_graphrag_factories()
    store = graphrag.GraphStoreFactory.for_graph_store("dummy://")
    assert type(store).__name__ == "DummyGraphStore"


def test_vector_factory_passes_env_credentials(env, monkeypatch):
    from graphrag_toolkit.lexical_graph.storage.vector.pg_vector_index_factory import PGVectorIndexFactory

    seen = {}

    def fake_try_create(self, index_names, info, **kwargs):
        seen.update(info=info, names=index_names, **kwargs)
        return []

    monkeypatch.setattr(PGVectorIndexFactory, "try_create", fake_try_create)
    uri = onprem_lexical.vector_store_uri()
    with pytest.raises(ValueError):  # the fake opens no index
        graphrag.VectorStoreFactory.for_vector_store(uri, index_names=["chunk"])
    assert seen["info"] == "postgresql://pg:5432/coa?sslmode=disable"
    assert (seen["username"], seen["password"]) == ("coa", "vector-secret")


def test_pgvector_dsn_carries_quoted_env_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    from coa_common import onprem_lexical

    monkeypatch.setenv("COA_PGVECTOR_URI", "postgresql://db.svc:5432/coa?sslmode=disable")
    monkeypatch.setenv("COA_PGVECTOR_USERNAME", "coa")
    monkeypatch.setenv("COA_PGVECTOR_PASSWORD", "p@ss/word")
    assert onprem_lexical.pgvector_dsn() == "postgresql://coa:p%40ss%2Fword@db.svc:5432/coa?sslmode=disable"


def test_gateway_llama_index_llm_completes_through_the_gateway(monkeypatch: pytest.MonkeyPatch) -> None:
    import pickle
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from coa_common import llm_gateway

    monkeypatch.setenv("COA_LLM_BASE_URL", "http://gw/v1")
    monkeypatch.setenv("COA_LLM_MODEL", "coa-chat")
    llm = llm_gateway.gateway_llama_index_llm(max_tokens=64)
    pickle.loads(pickle.dumps(llm))
    client = MagicMock()
    client.chat.completions.create.return_value = SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="extracted"))]
    )
    monkeypatch.setattr(llm_gateway, "openai_client", lambda settings, timeout_s=None: client)
    assert llm.complete("prompt").text == "extracted"
    assert client.chat.completions.create.call_args.kwargs["model"] == "coa-chat"
