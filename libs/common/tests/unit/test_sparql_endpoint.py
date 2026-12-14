# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import base64

import pytest
from coa_common.sparql_endpoint import (
    SparqlEndpointConfig,
    SparqlEndpointConfigError,
    strip_neptune_query_hints,
)

pytestmark = pytest.mark.unit

HINTS = "http://aws.amazon.com/neptune/vocab/v01/QueryHints#"


class TestConfig:
    def test_from_env(self):
        cfg = SparqlEndpointConfig.from_env(
            {
                "COA_SPARQL_QUERY_URL": "http://f:3030/ds/query",
                "COA_SPARQL_UPDATE_URL": "http://f:3030/ds/update",
                "COA_SPARQL_GSP_URL": "http://f:3030/ds/data",
                "COA_SPARQL_USERNAME": "u",
                "COA_SPARQL_PASSWORD": "hunter2",
            }
        )
        assert cfg.update_url == "http://f:3030/ds/update"
        assert cfg.auth_headers() == {"Authorization": "Basic " + base64.b64encode(b"u:hunter2").decode()}
        assert "hunter2" not in repr(cfg)

    def test_query_url_required(self):
        with pytest.raises(SparqlEndpointConfigError, match="COA_SPARQL_QUERY_URL"):
            SparqlEndpointConfig.from_env({})

    def test_username_needs_password(self):
        with pytest.raises(SparqlEndpointConfigError, match="COA_SPARQL_PASSWORD"):
            SparqlEndpointConfig.from_env({"COA_SPARQL_QUERY_URL": "http://f/q", "COA_SPARQL_USERNAME": "u"})

    def test_anonymous(self):
        assert SparqlEndpointConfig(query_url="http://f/q").auth_headers() == {}

    def test_gsp_graph_url(self):
        cfg = SparqlEndpointConfig(query_url="q", gsp_url="http://f/ds/data")
        assert cfg.gsp_graph_url("urn:x:a#b") == "http://f/ds/data?graph=urn%3Ax%3Aa%23b"
        assert cfg.gsp_graph_url("default") == "http://f/ds/data?default"
        with pytest.raises(SparqlEndpointConfigError):
            SparqlEndpointConfig(query_url="q").gsp_graph_url("urn:g")


class TestStripHints:
    def test_prefixed_timeout_hint(self):
        q = f"PREFIX hint: <{HINTS}>\nSELECT ?s WHERE {{ hint:Query hint:queryTimeout 7000 . ?s ?p ?o }}"
        out = strip_neptune_query_hints(q)
        assert "hint" not in out and "?s ?p ?o" in out

    def test_full_iri_hints_with_join_order(self):
        q = (
            f"SELECT * WHERE {{ <{HINTS}Query> <{HINTS}queryTimeout> 500 .  "
            f'<{HINTS}Query> <{HINTS}joinOrder> "Ordered" . ?s ?p ?o }}'
        )
        out = strip_neptune_query_hints(q)
        assert "neptune" not in out and "?s ?p ?o" in out

    def test_custom_prefix_name_and_describe_group(self):
        q = (
            f"PREFIX coastudiohint: <{HINTS}>\n"
            "DESCRIBE <urn:x> FROM <urn:g> WHERE { coastudiohint:Query coastudiohint:queryTimeout 1 . }"
        )
        assert strip_neptune_query_hints(q).split() == ["DESCRIBE", "<urn:x>", "FROM", "<urn:g>", "WHERE", "{", "}"]

    def test_leaves_other_queries_alone(self):
        q = 'SELECT ?s WHERE { ?s <urn:hint:Query> "x" . ?s ex:Query ex:queryTimeout }'
        assert strip_neptune_query_hints(q) == q
