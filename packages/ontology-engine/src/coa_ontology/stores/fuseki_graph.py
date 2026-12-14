# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Apache Jena Fuseki graph store — the on-prem replacement for Neptune DB.

Same RDF model and SPARQL as :class:`NeptuneDBGraphStore` (one named graph per
ontology), sent over the standard SPARQL 1.1 protocol and Graph Store Protocol with
basic auth instead of SigV4. Any SPARQL 1.1 + GSP store works; Fuseki is the default.

Neptune's default graph is the union of all named graphs. A read with neither ``FROM``
nor ``GRAPH`` sees nothing on Fuseki unless the dataset is TDB2 with
``tdb2:unionDefaultGraph true``, so configure it that way.
"""

from __future__ import annotations

from coa_ontology.stores import sparql_endpoint
from coa_ontology.stores.neptune_db_graph import NeptuneDBGraphStore
from coa_ontology.stores.sparql_endpoint import SparqlEndpointClient


class FusekiGraphStore(NeptuneDBGraphStore):
    """Graph CRUD over a SPARQL 1.1 endpoint with basic auth."""

    def __init__(self, namespace: str | None = None, *, client: SparqlEndpointClient | None = None):
        """Bind the store to a namespace and a SPARQL endpoint client.

        Args:
            namespace: Namespace whose per-ontology named graphs this store reads and writes.
            client: The endpoint client; defaults to the one ``COA_SPARQL_*`` configures.
        """
        super().__init__(namespace=namespace)
        self._client = client or sparql_endpoint.default_client()

    def _query(self, query: str) -> dict:
        return self._client.query(query)

    def _update(self, update: str) -> None:
        self._client.update(update)

    def _gsp_post(self, graph_uri: str, turtle: str) -> dict:
        return self._client.gsp_post(graph_uri, turtle)

    def _gsp_get(self, graph_uri: str) -> str | None:
        return self._client.gsp_get(graph_uri)

    def health_check(self) -> dict:
        """Probe the SPARQL endpoint with ``ASK {}``.

        Returns:
            ``{"status": "ok"}`` on success, or ``{"status": "error", "error": ...}``.
        """
        try:
            self._client.ping()
            return {"status": "ok"}
        except Exception as e:  # pragma: no cover - best-effort
            return {"status": "error", "error": str(e)}
