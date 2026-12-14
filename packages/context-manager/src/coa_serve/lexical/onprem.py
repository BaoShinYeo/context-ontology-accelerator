# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Lexical-graph stores on the self-hosted stack (``COA_PLATFORM=onprem``).

The client factory builds the graphrag retriever and the agentic graph tools
from :func:`onprem_graph_store_uri` (Neo4j) and :func:`onprem_vector_store_uri`
(PostgreSQL + pgvector) instead of the Neptune and OpenSearch Serverless URIs.
See :mod:`coa_common.onprem_lexical` for the environment contract.
"""

from __future__ import annotations

import re
from typing import Any

from coa_common import onprem_lexical

# Every id property graphrag keys a lexical-graph node by on a property-keyed store.
NODE_ID_PROPERTIES = ("entityId", "chunkId", "sourceId", "topicId", "statementId", "factId")

_ID_CALL = re.compile(r"(?<![\w.$`])id\(\s*([A-Za-z_]\w*)\s*\)")


def onprem_graph_store_uri() -> str:
    """The graphrag graph-store URI of the on-prem Neo4j (``COA_CYPHER_*``); it carries no credentials."""
    return onprem_lexical.graph_store_uri()


def onprem_vector_store_uri() -> str:
    """The graphrag vector-store URI of the on-prem pgvector database (``COA_PGVECTOR_*``); no credentials."""
    return onprem_lexical.vector_store_uri()


def portable_node_ids(cypher: str, store: Any) -> str:
    """Rewrite Neptune's ``id(v)`` for a graphrag store that keys nodes by property.

    On Neptune ``id(v)`` is the node's graphrag id. graphrag's Neo4j store keeps that id
    in a per-type property instead (``store.node_id`` says which store keys how), so
    ``id(v)`` becomes the first of those properties the node has. Neptune queries are
    returned unchanged.
    """
    if not store.node_id("v.id").is_property_based:
        return cypher
    return _ID_CALL.sub(
        lambda m: "coalesce(" + ", ".join(f"{m.group(1)}.{p}" for p in NODE_ID_PROPERTIES) + ")", cypher
    )
