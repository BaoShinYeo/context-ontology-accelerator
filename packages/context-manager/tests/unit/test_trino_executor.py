# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for TrinoQueryExecutor.

``TestSharedFederationSafety`` runs the Athena executor's safety cases against
both executors, so the shared boundary in ``federated_sql`` cannot drift between
engines.
"""

from __future__ import annotations

import asyncio
import re
import threading
from dataclasses import dataclass, field
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from coa_common.trino_config import TrinoSettings
from coa_serve.clients.athena import AthenaQueryError, AthenaQueryExecutor
from coa_serve.clients.base import _TRINO_COLUMN_NOT_FOUND
from coa_serve.clients.sources_registry import SQLNamespaceScope
from coa_serve.clients.trino import TrinoQueryError, TrinoQueryExecutor, TrinoTimeoutError
from coa_serve.tier2.sql_firewall import UnsafeSQLError

from . import test_athena_executor as athena_cases

_SETTINGS = TrinoSettings(host="trino.local", user="coa-svc", password="")


@dataclass
class FakeTrino:
    """Stands in for ``coa_common.trino_config.connect``."""

    rows: list[tuple] = field(default_factory=list)
    description: list[tuple] = field(default_factory=list)
    error: Exception | None = None
    block: threading.Event | None = None
    submitted: list[str] = field(default_factory=list)
    connects: list[dict[str, Any]] = field(default_factory=list)
    cancelled: threading.Event = field(default_factory=threading.Event)

    def __call__(self, settings: TrinoSettings, **kwargs: Any) -> Any:
        self.connects.append(kwargs)
        fake = self

        class Cursor:
            description = fake.description

            def execute(self, sql: str) -> None:
                fake.submitted.append(sql)
                if fake.error is not None:
                    raise fake.error
                if fake.block is not None:
                    fake.block.wait(5)

            def fetchmany(self, n: int) -> list[tuple]:
                return fake.rows[:n]

            def fetchall(self) -> list[tuple]:
                return fake.rows

            def cancel(self) -> None:
                fake.cancelled.set()
                if fake.block is not None:
                    fake.block.set()

        conn = MagicMock()
        conn.cursor.return_value = Cursor()
        return conn


def _registry(sources: list[dict[str, Any]] | None = None, scope: SQLNamespaceScope | None = None) -> MagicMock:
    sources = sources or []
    registry = MagicMock()
    registry.available = True
    registry.admission_source_inventory = AsyncMock(return_value=sources)
    by_id = {s.get("sourceId"): s for s in sources}
    registry.admission_source = AsyncMock(side_effect=lambda ns, sid: by_id.get(sid))
    registry.sql_namespace_scope = AsyncMock(return_value=scope)
    registry.resolve_workgroup = AsyncMock(return_value=None)
    registry.parse_configuration = MagicMock(side_effect=lambda s: s.get("configuration") or {})
    return registry


def _trino(fake: FakeTrino | None = None, registry: MagicMock | None = None) -> tuple[TrinoQueryExecutor, FakeTrino]:
    fake = fake or FakeTrino()
    executor = TrinoQueryExecutor(_SETTINGS, sources_registry=registry or _registry(), connect=fake)
    return executor, fake


_PG_SOURCE = {
    "sourceId": "src-pg",
    "sourceType": "DATABASE",
    "sourceSubType": "JDBC_DATABASE",
    "trinoCatalogName": "coads_abc",
    "athenaDataCatalogName": "coads_abc",
    "discoveredSchemas": ["sales"],
    "queryable": True,
}


@dataclass
class Harness:
    """One executor with its submission log and error type."""

    executor: Any
    submitted: Any
    error: type[Exception]

    def set_registry(self, registry: MagicMock) -> None:
        self.executor._sources = registry


@pytest.fixture(params=["athena", "trino"])
def harness(request) -> Harness:
    if request.param == "trino":
        trino_executor, fake = _trino()
        return Harness(trino_executor, lambda: list(fake.submitted), TrinoQueryError)
    with patch("boto3.client") as mock_boto, patch("boto3.resource"):
        client = MagicMock()
        mock_boto.return_value = client
        client.start_query_execution.return_value = {"QueryExecutionId": "q"}
        client.get_query_execution.return_value = {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}}
        client.get_query_results.return_value = {"ResultSet": {"ResultSetMetadata": {"ColumnInfo": []}, "Rows": []}}
        athena_executor = AthenaQueryExecutor(region="us-east-1", sources_table="t")
    return Harness(
        athena_executor,
        lambda: [c.kwargs["QueryString"] for c in client.start_query_execution.call_args_list],
        AthenaQueryError,
    )


@pytest.mark.unit
class TestSharedFederationSafety:
    """The Athena executor's safety cases, against both engines."""

    async def test_invalid_timeout_raises(self, harness):
        for timeout in (0, 400):
            with pytest.raises(ValueError, match="timeout_seconds must be 1-300"):
                await harness.executor.execute("SELECT 1", namespace="demo", timeout_seconds=timeout)

    async def test_invalid_namespace_raises(self, harness):
        with pytest.raises(ValueError, match="Invalid namespace"):
            await harness.executor.execute("SELECT 1", namespace="bad ns")

    @pytest.mark.parametrize(
        "sql",
        [
            "DROP TABLE users",
            "INSERT INTO t VALUES (1)",
            "CREATE CATALOG x USING postgresql",
            "SELECT 1; DROP TABLE users",
        ],
    )
    async def test_non_select_is_refused_before_submission(self, harness, sql):
        with pytest.raises(UnsafeSQLError):
            await harness.executor.execute(sql, namespace="demo")
        assert harness.submitted() == []

    async def test_table_function_is_refused_before_submission(self, harness):
        with pytest.raises(UnsafeSQLError, match="TableFunction"):
            await harness.executor.execute(
                "SELECT o.id FROM orders o CROSS JOIN TABLE(system.query(query => 'SELECT 1')) t",
                namespace="tenant-a",
            )
        assert harness.submitted() == []

    async def test_foreign_qualified_catalog_is_denied_before_submission(self, harness):
        harness.set_registry(
            _registry(scope=SQLNamespaceScope(frozenset(), frozenset({("cat_a", "sales")}))),
        )
        with pytest.raises(harness.error, match="outside the requested namespace"):
            await harness.executor.execute("SELECT * FROM cat_b.sales.customers", namespace="tenant-a")
        assert harness.submitted() == []

    async def test_qualified_reference_is_denied_when_scope_is_unavailable(self, harness):
        harness.set_registry(_registry(scope=None))
        with pytest.raises(harness.error, match="Unable to verify SQL references"):
            await harness.executor.execute("SELECT * FROM cat_a.sales.customers", namespace="tenant-a")
        assert harness.submitted() == []

    async def test_prepared_statement_is_submitted_byte_for_byte(self, harness):
        prepared = 'SELECT V1_t."amount" AS "v1" FROM "cat"."sales"."orders" AS V1_t ORDER BY V1_t."amount" LIMIT 7'
        harness.set_registry(_registry(scope=SQLNamespaceScope(frozenset(), frozenset({("cat", "sales")}))))
        await harness.executor.execute(prepared, namespace="demo", max_rows=7)
        assert harness.submitted() == [prepared]

    async def test_limit_is_injected_on_its_own_line(self, harness):
        harness.set_registry(_registry([_PG_SOURCE | {"athenaDataCatalogName": "coads_abc"}]))
        await harness.executor.execute("SELECT id FROM orders -- assumption", namespace="demo", max_rows=5)
        (sent,) = harness.submitted()
        assert sent.endswith("\nLIMIT 5")

    async def test_ambiguous_unqualified_sql_is_refused(self, harness):
        other = _PG_SOURCE | {"sourceId": "src-2"}
        harness.set_registry(_registry([_PG_SOURCE, other]))
        with pytest.raises(harness.error, match="ambiguous source"):
            await harness.executor.execute("SELECT id FROM orders", namespace="demo")
        assert harness.submitted() == []

    @pytest.mark.parametrize(
        ("override", "message"),
        [
            ({"queryable": False}, "source is not queryable"),
            ({"status": "DELETING"}, "source is not queryable"),
            ({"sourceId": "other"}, "requested source was not found"),
        ],
    )
    async def test_unadmitted_source_is_refused(self, harness, override, message):
        harness.set_registry(_registry([_PG_SOURCE | override]))
        with pytest.raises(harness.error, match=message):
            await harness.executor.execute("SELECT id FROM orders", namespace="demo", data_source_id="src-pg")
        assert harness.submitted() == []

    async def test_inventory_unavailable_is_refused(self, harness):
        registry = _registry()
        registry.available = False
        harness.set_registry(registry)
        with pytest.raises(harness.error, match="source inventory is unavailable"):
            await harness.executor.execute("SELECT id FROM orders", namespace="demo", data_source_id="src-pg")


@pytest.mark.unit
class TestSharedPreparation:
    """Both engines prepare statements identically."""

    @pytest.mark.parametrize(
        "sql",
        [
            athena_cases.TestTableAliasDisambiguation.ONTOP_SQL,
            'SELECT V1."amount" AS "v0" FROM "orders" AS V1 ORDER BY V1."amount" DESC',
            "SELECT * FROM (SELECT * FROM t LIMIT 2000) x",
            "SELECT a FROM t LIMIT 5000",
            "SELECT a FROM t LIMIT 3",
            "SELECT a FROM t UNION SELECT a FROM u",
            "NOT VALID SQL {{{",
        ],
    )
    def test_prepare_matches_athena(self, sql):
        assert TrinoQueryExecutor.prepare_sql(sql, 100) == AthenaQueryExecutor.prepare_sql(sql, 100)

    def test_prepare_is_idempotent(self):
        once = TrinoQueryExecutor.prepare_sql(athena_cases.TestTableAliasDisambiguation.ONTOP_SQL, 7)
        assert TrinoQueryExecutor.prepare_sql(once, 7) == once


@pytest.mark.unit
class TestTrinoExecution:
    async def test_runs_as_the_namespace_user_in_the_source_catalog(self):
        fake = FakeTrino(
            rows=[(1, "Alice", True, None)],
            description=[("id", "bigint"), ("name", "varchar(20)"), ("ok", "boolean"), ("n", "decimal(10,2)")],
        )
        executor, _ = _trino(fake, _registry([_PG_SOURCE]))

        result = await executor.execute("SELECT id, name, ok, n FROM orders", namespace="demo", timeout_seconds=30)

        (connect,) = fake.connects
        assert connect["user"] == "coa-ns-demo"
        assert connect["catalog"] == "coads_abc" and connect["schema"] == "sales"
        assert "coa-namespace:demo" in connect["client_tags"]
        assert connect["session_properties"] == {"query_max_run_time": "30s"}
        assert result.engine == "trino"
        assert result.rows == [{"id": "1", "name": "Alice", "ok": "true", "n": None}]
        assert result.column_types == {"id": "bigint", "name": "varchar", "ok": "boolean", "n": "decimal"}
        assert result.sql == fake.submitted[0]

    async def test_fully_qualified_sql_runs_without_a_session_catalog(self):
        scope = SQLNamespaceScope(frozenset(), frozenset({("coads_abc", "sales")}))
        executor, fake = _trino(registry=_registry([_PG_SOURCE], scope))
        await executor.execute("SELECT id FROM coads_abc.sales.orders", namespace="demo")
        assert fake.connects[0]["catalog"] is None
        executor._sources.admission_source_inventory.assert_not_called()

    async def test_explicit_database_is_catalog_dot_schema(self):
        executor, fake = _trino()
        await executor.execute("SELECT 1 AS x", namespace="demo", database="iceberg.lake")
        assert (fake.connects[0]["catalog"], fake.connects[0]["schema"]) == ("iceberg", "lake")
        with pytest.raises(TrinoQueryError, match="catalog.schema"):
            await executor.execute("SELECT 1 AS x", namespace="demo", database="lake")

    async def test_a_source_without_a_trino_catalog_is_refused(self):
        source = {k: v for k, v in _PG_SOURCE.items() if k != "trinoCatalogName"}
        executor, fake = _trino(registry=_registry([source]))
        with pytest.raises(TrinoQueryError, match="no Trino catalog"):
            await executor.execute("SELECT id FROM orders", namespace="demo")
        assert fake.submitted == []

    async def test_a_lakehouse_source_falls_back_to_its_database(self):
        source = _PG_SOURCE | {"sourceSubType": "GLUE_DATABASE", "discoveredSchemas": [], "athenaDatabase": "lake"}
        executor, fake = _trino(registry=_registry([source]))
        await executor.execute("SELECT id FROM orders", namespace="demo")
        assert fake.connects[0]["schema"] == "lake"

    async def test_a_jdbc_source_without_discovered_schema_is_refused(self):
        source = _PG_SOURCE | {"discoveredSchemas": [], "configuration": {"databaseName": "postgres"}}
        executor, _ = _trino(registry=_registry([source]))
        with pytest.raises(TrinoQueryError, match="database metadata is unavailable"):
            await executor.execute("SELECT id FROM orders", namespace="demo")

    async def test_truncation_is_flagged(self):
        fake = FakeTrino(rows=[(i,) for i in range(5)], description=[("id", "bigint")])
        executor, _ = _trino(fake, _registry([_PG_SOURCE]))
        result = await executor.execute_prepared(
            "SELECT id FROM orders", namespace="demo", data_source_id="src-pg", max_rows=3
        )
        assert result.row_count == 3 and result.truncated is True
        assert fake.submitted == ["SELECT id FROM orders"]

    async def test_column_not_found_keeps_the_shape_the_repair_loop_reads(self):
        error = type("TrinoUserError", (Exception,), {})("x")
        error.error_name = "COLUMN_NOT_FOUND"
        error.message = "line 1:8: Column 'v1.home_state' cannot be resolved"
        executor, _ = _trino(FakeTrino(error=error), _registry([_PG_SOURCE]))
        with pytest.raises(TrinoQueryError) as info:
            await executor.execute("SELECT home_state FROM orders", namespace="demo")
        match = _TRINO_COLUMN_NOT_FOUND.match(str(info.value))
        assert match and match.group("ref") == "v1.home_state"

    async def test_engine_time_limit_is_a_remote_timeout(self):
        error = Exception("limit")
        error.error_name = "EXCEEDED_TIME_LIMIT"
        error.message = "Query exceeded maximum time limit of 5.00s"
        executor, _ = _trino(FakeTrino(error=error), _registry([_PG_SOURCE]))
        with pytest.raises(TrinoTimeoutError) as info:
            await executor.execute("SELECT id FROM orders", namespace="demo")
        assert info.value.remote_cancelled is True

    async def test_client_timeout_cancels_the_query(self):
        fake = FakeTrino(block=threading.Event())
        executor, _ = _trino(fake, _registry([_PG_SOURCE]))
        with pytest.raises(TrinoTimeoutError) as info:
            await executor.execute("SELECT id FROM orders", namespace="demo", timeout_seconds=1)
        assert info.value.remote_cancelled is False
        assert await asyncio.to_thread(fake.cancelled.wait, 5)

    async def test_health_check(self):
        executor, fake = _trino()
        assert await executor.health_check() == {"status": "ok", "backend": "trino"}
        fake.error = RuntimeError("down")
        assert (await executor.health_check())["status"] == "error"

    def test_credentials_never_reach_repr(self):
        settings = TrinoSettings(host="h", password="s3cret")
        assert "s3cret" not in repr(settings)

    def test_settings_from_env(self, monkeypatch):
        monkeypatch.setenv("COA_TRINO_HOST", "trino.svc")
        monkeypatch.setenv("COA_TRINO_PORT", "8443")
        monkeypatch.setenv("COA_TRINO_HTTP_SCHEME", "HTTPS")
        settings = TrinoSettings.from_env()
        assert (settings.host, settings.port, settings.http_scheme, settings.user) == (
            "trino.svc",
            8443,
            "https",
            "coa",
        )
        monkeypatch.delenv("COA_TRINO_HOST")
        with pytest.raises(ValueError, match="COA_TRINO_HOST"):
            TrinoSettings.from_env()

    def test_namespace_user_rejects_unsafe_names(self):
        from coa_common.trino_config import namespace_user

        assert re.fullmatch(r"coa-ns-[\w-]+", namespace_user("tenant_a-1"))
        with pytest.raises(ValueError):
            namespace_user("a'b")
