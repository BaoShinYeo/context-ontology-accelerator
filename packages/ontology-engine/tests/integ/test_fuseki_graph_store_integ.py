# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""FusekiGraphStore against a live SPARQL 1.1 + GSP endpoint.

Run against a local Fuseki whose dataset has ``unionDefaultGraph true``::

    docker run -d -p 3030:3030 -e ADMIN_PASSWORD=pw -e ENABLE_DATA_WRITE=true \
        -e ENABLE_UPDATE=true -e ENABLE_UPLOAD=true secoresearch/fuseki
    COA_SPARQL_QUERY_URL=http://localhost:3030/ds/sparql \
    COA_SPARQL_UPDATE_URL=http://localhost:3030/ds/update \
    COA_SPARQL_GSP_URL=http://localhost:3030/ds/data \
    COA_SPARQL_USERNAME=admin COA_SPARQL_PASSWORD=pw pytest -m integ tests/integ
"""

from __future__ import annotations

import os
import uuid

import pytest
from coa_common.sparql_endpoint import SparqlEndpointConfig
from coa_ontology.stores.fuseki_graph import FusekiGraphStore
from coa_ontology.stores.sparql_endpoint import SparqlEndpointClient

pytestmark = [
    pytest.mark.integ,
    pytest.mark.skipif(not os.environ.get("COA_SPARQL_QUERY_URL"), reason="COA_SPARQL_QUERY_URL not set"),
]


NAMESPACE = f"it{uuid.uuid4().hex[:8]}"


@pytest.fixture
def store():
    client = SparqlEndpointClient(SparqlEndpointConfig.from_env())
    yield FusekiGraphStore(namespace=NAMESPACE, client=client)
    client.close()


def test_ontology_lifecycle(store: FusekiGraphStore):
    onto = f"https://example.test/onto/{uuid.uuid4().hex[:8]}"
    assert store.health_check() == {"status": "ok"}
    store.create_ontology({"uri": onto, "title": "Sales", "description": "d", "ontology_type": "domain"})
    created = store.get_ontology_by_uri(onto)
    assert created is not None and created["title"] == "Sales"

    store.store_class(onto, f"{onto}#Customer", labels=["Customer"], comments=["A buyer"])
    store.store_class(onto, f"{onto}#VIP", labels=["VIP"], super_classes=[f"{onto}#Customer"])
    store.store_property(onto, f"{onto}#name", label="name", domains=[f"{onto}#Customer"])
    owl = "http://www.w3.org/2002/07/owl#"
    turtle = f"<{onto}#Order> a <{owl}Class> . <{onto}#total> a <{owl}DatatypeProperty> ."
    assert store.load_turtle(onto, turtle)["status"] == "ok"
    assert store.count_classes_and_properties(onto) == {"classes": 3, "properties": 1}
    exported = store.get_graph_turtle(onto)
    assert exported is not None and "Order" in exported

    hits = store.search_entities("Customer", namespace=NAMESPACE, ontology_id=onto)
    assert any(h.get("uri") == f"{onto}#Customer" for h in hits)
    assert store.count_entities("Customer", namespace=NAMESPACE, ontology_id=onto) >= 1
    assert store.get_vertex(f"{onto}#Customer", namespace=NAMESPACE) is not None

    hinted = (
        "PREFIX hint: <http://aws.amazon.com/neptune/vocab/v01/QueryHints#>\n"
        f"SELECT ?c WHERE {{ hint:Query hint:queryTimeout 5000 . GRAPH ?g {{ ?c a <{owl}Class> }} "
        f'FILTER(STRSTARTS(STR(?g), "https://ontology-workbench.local/{NAMESPACE}/")) }}'
    )
    assert len(store._query(hinted)["results"]["bindings"]) == 3

    assert store.delete_ontology(onto)
    assert store.get_ontology_by_uri(onto) is None
