# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""graphrag-toolkit stores for the on-prem lexical graph (``COA_PLATFORM=onprem``).

Neptune (graph) and OpenSearch Serverless (vectors) are replaced by the two
open-source backends graphrag-lexical-graph 3.21.0 supports natively: Neo4j
(``bolt://`` / ``neo4j://``) and PostgreSQL + pgvector (``postgresql://``).

  COA_CYPHER_URI / COA_CYPHER_USERNAME / COA_CYPHER_PASSWORD     the Neo4j server
  COA_PGVECTOR_URI / COA_PGVECTOR_USERNAME / COA_PGVECTOR_PASSWORD   the pgvector database
      (``postgresql://host:5432/db``; add ``?sslmode=disable`` for a server without TLS)

graphrag reads credentials only from the store URI, and the serve and kg-build
callers log that URI. The URIs here therefore carry no secret: they use an
``onprem+`` scheme that factories registered by :func:`register_graphrag_factories`
recognise, and those factories add the credentials from the environment.
graphrag is imported only by that function.
"""

from __future__ import annotations

import os
from functools import cache
from typing import Any

PREFIX = "onprem+"
CYPHER_URI_ENV = "COA_CYPHER_URI"
CYPHER_USERNAME_ENV = "COA_CYPHER_USERNAME"
CYPHER_PASSWORD_ENV = "COA_CYPHER_PASSWORD"
PGVECTOR_URI_ENV = "COA_PGVECTOR_URI"
PGVECTOR_USERNAME_ENV = "COA_PGVECTOR_USERNAME"
PGVECTOR_PASSWORD_ENV = "COA_PGVECTOR_PASSWORD"


def _required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"{name} is not set")
    return value


def _credentials(username_env: str, password_env: str) -> dict[str, Any]:
    username = os.environ.get(username_env, "").strip()
    if not username:
        return {}
    return {"username": username, "password": os.environ.get(password_env, "")}


def graph_store_uri() -> str:
    """The graphrag graph-store URI of the on-prem Neo4j, with the factory that opens it registered.

    Raises:
        ValueError: If ``COA_CYPHER_URI`` is unset.
    """
    uri = _required(CYPHER_URI_ENV)
    register_graphrag_factories()
    return PREFIX + uri


def vector_store_uri() -> str:
    """The graphrag vector-store URI of the on-prem pgvector database, with its factory registered.

    Raises:
        ValueError: If ``COA_PGVECTOR_URI`` is unset.
    """
    uri = _required(PGVECTOR_URI_ENV)
    register_graphrag_factories()
    return PREFIX + uri


def pgvector_dsn() -> str:
    """A libpq DSN for the pgvector database: ``COA_PGVECTOR_URI`` with the env credentials in it.

    Raises:
        ValueError: If ``COA_PGVECTOR_URI`` is unset.
    """
    from urllib.parse import quote, urlsplit, urlunsplit

    parts = urlsplit(_required(PGVECTOR_URI_ENV))
    creds = _credentials(PGVECTOR_USERNAME_ENV, PGVECTOR_PASSWORD_ENV)
    if not creds:
        return urlunsplit(parts)
    userinfo = f"{quote(creds['username'], safe='')}:{quote(creds['password'], safe='')}"
    return urlunsplit(parts._replace(netloc=f"{userinfo}@{parts.hostname}" + (f":{parts.port}" if parts.port else "")))


@cache
def register_graphrag_factories() -> None:
    """Register the ``onprem+`` graph and vector factories with graphrag (once per process)."""
    from graphrag_toolkit.lexical_graph.storage import GraphStoreFactory, VectorStoreFactory
    from graphrag_toolkit.lexical_graph.storage.graph import GraphStoreFactoryMethod
    from graphrag_toolkit.lexical_graph.storage.graph.neo4j_graph_store_factory import Neo4jGraphStoreFactory
    from graphrag_toolkit.lexical_graph.storage.vector import VectorIndexFactoryMethod
    from graphrag_toolkit.lexical_graph.storage.vector.pg_vector_index_factory import PGVectorIndexFactory

    class OnpremNeo4jGraphStoreFactory(GraphStoreFactoryMethod):
        def try_create(self, graph_info, **kwargs):
            if not isinstance(graph_info, str) or not graph_info.startswith(PREFIX):
                return None
            creds = _credentials(CYPHER_USERNAME_ENV, CYPHER_PASSWORD_ENV)
            return Neo4jGraphStoreFactory().try_create(graph_info.removeprefix(PREFIX), **{**creds, **kwargs})

    class OnpremPGVectorIndexFactory(VectorIndexFactoryMethod):
        def try_create(self, index_names, vector_index_info, **kwargs):
            if not isinstance(vector_index_info, str) or not vector_index_info.startswith(PREFIX):
                return None
            creds = _credentials(PGVECTOR_USERNAME_ENV, PGVECTOR_PASSWORD_ENV)
            return PGVectorIndexFactory().try_create(
                index_names, vector_index_info.removeprefix(PREFIX), **{**creds, **kwargs}
            )

    GraphStoreFactory.register(OnpremNeo4jGraphStoreFactory)
    VectorStoreFactory.register(OnpremPGVectorIndexFactory)
