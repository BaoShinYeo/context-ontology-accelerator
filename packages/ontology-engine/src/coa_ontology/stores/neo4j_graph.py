# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Neo4j property-graph stores — the on-prem replacement for Neptune Analytics.

Same graph model and openCypher as the ``na_only`` backend (``catalog.na_store``):
on ``COA_PLATFORM=onprem`` ``na_store`` sends its queries to Neo4j through
:mod:`coa_ontology.stores.cypher_client`, with the ``neptune.algo.vectors.*``
calls replaced by an ``embedding`` node property and an exact cosine scan.
These classes fill the ``na_graph`` / ``na_vector`` roles and refuse to run
anywhere else, since off-prem ``na_store`` would talk to Neptune Analytics.
"""

from __future__ import annotations

from coa_common.platform import is_onprem

from coa_ontology.stores import cypher_client
from coa_ontology.stores.na_graph import NeptuneAnalyticsGraphStore
from coa_ontology.stores.na_vector import NeptuneAnalyticsVectorStore


def _require_onprem() -> None:
    if not is_onprem():
        raise RuntimeError("The Neo4j stores need COA_PLATFORM=onprem")


def _health() -> dict:
    try:
        return {"status": "healthy"} if cypher_client.default_client().health() else {"status": "unhealthy"}
    except Exception as e:  # pragma: no cover - best-effort
        return {"status": "unhealthy", "error": str(e)}


class Neo4jGraphStore(NeptuneAnalyticsGraphStore):
    """Graph CRUD backed by Neo4j (openCypher over bolt)."""

    def __init__(self, namespace: str | None = None):
        """Bind the store to a namespace threaded through every call."""
        _require_onprem()
        super().__init__(namespace=namespace)

    def health_check(self):
        """Probe Neo4j with ``RETURN 1``."""
        return _health()


class Neo4jVectorStore(NeptuneAnalyticsVectorStore):
    """Embedding storage and k-NN search on Neo4j ``Embedding`` nodes."""

    def __init__(self, namespace: str | None = None):
        """Bind the store to a namespace threaded through every call."""
        _require_onprem()
        super().__init__(namespace=namespace)

    def health_check(self):
        """Probe Neo4j with ``RETURN 1``."""
        return _health()
