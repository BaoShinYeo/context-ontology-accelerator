# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Backend factory.

Construct a ``(GraphStore, VectorStore)`` pair based on the
``WORKBENCH_BACKEND`` environment variable.

Valid values:
  - ``opensearch_neptune`` (default) — OpenSearch Serverless vector +
    Neptune DB graph.
  - ``na_only``                      — Neptune Analytics for both.
  - ``onprem``                       — Apache Jena Fuseki graph (``COA_SPARQL_*``) +
    self-hosted OpenSearch vectors. The default when ``COA_PLATFORM=onprem``.
  - ``onprem_neo4j``                 — Neo4j for both (``COA_CYPHER_*``), the
    on-prem counterpart of ``na_only``.

An explicit ``WORKBENCH_BACKEND`` always wins over the platform default.

Callers should prefer :func:`build_stores` and accept whatever they get;
if a caller genuinely needs a specific backend it should not go through
this module.
"""

from __future__ import annotations

import logging
import os

from coa_common.platform import is_onprem

from coa_ontology.stores.base import GraphStore, VectorStore

log = logging.getLogger(__name__)

DEFAULT_BACKEND = "opensearch_neptune"
ONPREM_BACKEND = "onprem"
BACKENDS = ("opensearch_neptune", "na_only", "onprem", "onprem_neo4j")

_store_cache: dict[str | None, tuple[GraphStore, VectorStore]] = {}


def _selected_backend() -> str:
    explicit = os.getenv("WORKBENCH_BACKEND", "").strip().lower()
    if explicit:
        return explicit
    return ONPREM_BACKEND if is_onprem() else DEFAULT_BACKEND


def build_stores(namespace: str | None = None) -> tuple[GraphStore, VectorStore]:
    """Construct the configured backend pair. Cached per namespace."""
    if namespace in _store_cache:
        return _store_cache[namespace]

    backend = _selected_backend()
    log.info("workbench backend = %s", backend)

    pair: tuple[GraphStore, VectorStore]
    if backend == "na_only":
        from coa_ontology.stores.na_graph import NeptuneAnalyticsGraphStore
        from coa_ontology.stores.na_vector import NeptuneAnalyticsVectorStore

        pair = (
            NeptuneAnalyticsGraphStore(namespace=namespace),
            NeptuneAnalyticsVectorStore(namespace=namespace),
        )

    elif backend == "opensearch_neptune":
        from coa_ontology.stores.neptune_db_graph import NeptuneDBGraphStore
        from coa_ontology.stores.opensearch_vector import OpenSearchVectorStore

        pair = (NeptuneDBGraphStore(namespace=namespace), OpenSearchVectorStore(namespace=namespace))

    elif backend == "onprem":
        from coa_ontology.stores.fuseki_graph import FusekiGraphStore
        from coa_ontology.stores.opensearch_vector import OpenSearchVectorStore

        pair = (FusekiGraphStore(namespace=namespace), OpenSearchVectorStore(namespace=namespace))

    elif backend == "onprem_neo4j":
        from coa_ontology.stores.neo4j_graph import Neo4jGraphStore, Neo4jVectorStore

        pair = (Neo4jGraphStore(namespace=namespace), Neo4jVectorStore(namespace=namespace))

    else:
        raise ValueError(f"Unknown WORKBENCH_BACKEND {backend!r}. Expected one of: {', '.join(BACKENDS)}.")

    _store_cache[namespace] = pair
    return pair
