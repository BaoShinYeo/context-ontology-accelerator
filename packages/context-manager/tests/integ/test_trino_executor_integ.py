# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""TrinoQueryExecutor against a live coordinator.

Needs a Trino with its default ``tpch`` catalog, e.g.
``docker run -d -p 18080:8080 trinodb/trino`` and
``COA_TRINO_HOST=localhost COA_TRINO_PORT=18080``.
"""

from __future__ import annotations

import os
from unittest.mock import AsyncMock, MagicMock

import pytest
from coa_serve.clients.sources_registry import SQLNamespaceScope
from coa_serve.clients.trino import TrinoQueryError, TrinoQueryExecutor
from coa_serve.tier2.sql_firewall import UnsafeSQLError

pytestmark = [
    pytest.mark.integ,
    pytest.mark.skipif(not os.environ.get("COA_TRINO_HOST"), reason="COA_TRINO_HOST is not set"),
]
pytest.importorskip("trino")


def _executor() -> TrinoQueryExecutor:
    registry = MagicMock()
    registry.available = True
    registry.sql_namespace_scope = AsyncMock(return_value=SQLNamespaceScope(frozenset(), frozenset({("tpch", "tiny")})))
    return TrinoQueryExecutor(sources_registry=registry)


async def test_qualified_select_runs_as_the_namespace_user():
    result = await _executor().execute(
        "SELECT n.name, current_user AS who FROM tpch.tiny.nation n ORDER BY n.nationkey",
        namespace="demo",
        max_rows=3,
    )
    assert result.row_count == 3
    assert result.rows[0] == {"name": "ALGERIA", "who": "coa-ns-demo"}
    assert result.column_types["name"] == "varchar"


async def test_foreign_catalog_is_denied_before_submission():
    with pytest.raises(TrinoQueryError, match="outside the requested namespace"):
        await _executor().execute("SELECT * FROM system.runtime.queries", namespace="demo")


async def test_ddl_is_refused():
    with pytest.raises(UnsafeSQLError):
        await _executor().execute("CREATE TABLE memory.default.t (x int)", namespace="demo")


async def test_health_check():
    assert (await _executor().health_check())["status"] == "ok"
