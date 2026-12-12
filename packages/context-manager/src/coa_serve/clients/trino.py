# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Trino query executor — the on-prem counterpart of :mod:`.athena`.

Executes SQL on a Trino coordinator against the per-source dynamic catalogs that
source registration creates (``CREATE CATALOG ... USING <connector>``). Same
protocol and the same safety boundary as ``AthenaQueryExecutor`` (shared in
:mod:`.federated_sql`):

- Only SELECT statements (sqlglot AST + serve SQL firewall), re-checked after
  the LIMIT / alias render.
- Qualified references are scoped to the namespace's registered catalogs,
  fail-closed on an unavailable source inventory.
- Sessions run as the namespace user ``coa-ns-{namespace}`` with client tags, so
  Trino's OPA access control and resource groups see the namespace (Athena:
  workgroup ``coa-{namespace}``).
- ``query_max_run_time`` and a client wait both bound a query to ``timeout_seconds``.
"""

from __future__ import annotations

import asyncio
import os
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

import sqlglot
import structlog
from coa_common.constants import DatabaseSubType
from coa_common.trino_config import TRINO_CATALOG_ATTRIBUTE, TrinoSettings, namespace_user
from coa_common.trino_config import connect as trino_connect

from ..query_utils import validate_namespace
from . import federated_sql
from .base import QueryResult, instrumented
from .sent_text import check_sent_text
from .sources_registry import SourcesRegistry, source_id_of

logger = structlog.get_logger(__name__)

_POOL_SIZE = int(os.environ.get("TRINO_THREAD_POOL_SIZE", "3"))
_EXECUTOR = ThreadPoolExecutor(max_workers=_POOL_SIZE, thread_name_prefix="trino")

_DEFAULT_TIMEOUT = 120

# Trino error names for a query its own resource limits stopped.
_ENGINE_TIMEOUT_ERRORS = frozenset({"EXCEEDED_TIME_LIMIT", "EXCEEDED_CPU_LIMIT", "EXCEEDED_SCHEDULING_TIME_LIMIT"})

# Sub-types whose catalog holds the source's database as a schema (iceberg /
# delta_lake), so the configured database is a valid schema fallback. Every JDBC
# connector is keyed by schema, which discovery records.
_DATABASE_IS_SCHEMA_SUB_TYPES = frozenset({DatabaseSubType.GLUE_DATABASE.value})


@dataclass(frozen=True)
class _CatalogContext:
    """Where a query runs."""

    catalog: str
    schema: str


class TrinoQueryError(RuntimeError):
    """Raised when Trino query execution fails."""


class TrinoTimeoutError(TimeoutError):
    """Raised when a Trino query exceeds its timeout."""

    def __init__(self, message: str, *, remote_cancelled: bool = False) -> None:
        """``remote_cancelled`` is True only when Trino itself ended the query."""
        super().__init__(message)
        self.remote_cancelled = remote_cancelled


def _varchar(value: Any) -> str | None:
    """Render a value as Athena's ``VarCharValue`` would, so consumers see one row shape."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _base_type(type_code: Any) -> str:
    """``varchar(10)`` -> ``varchar``, matching the unparameterised names Athena reports."""
    return str(type_code or "").split("(", 1)[0].strip().lower()


class TrinoQueryExecutor:
    """Executes SQL on Trino against registered per-source catalogs.

    Catalog resolution (in priority order):
    1. Explicit ``database`` param, as ``catalog.schema``.
    2. Registered, queryable source lookup (``trinoCatalogName`` + schema).

    Unqualified SQL is refused when its source context cannot be established.
    Fully-qualified SQL runs with no session catalog.
    """

    def __init__(
        self,
        settings: TrinoSettings | None = None,
        *,
        sources_table: str | None = None,
        sources_registry: SourcesRegistry | None = None,
        region: str | None = None,
        connect: Callable[..., Any] = trino_connect,
    ):
        """Configure the coordinator and sources registry.

        Args:
            settings: Coordinator settings; defaults to the ``COA_TRINO_*`` env contract.
            sources_table: Sources table name for source lookups.
            sources_registry: Pre-built registry; created from ``sources_table`` when omitted.
            region: Passed to the registry it builds.
            connect: ``coa_common.trino_config.connect``-compatible factory (tests inject a fake).
        """
        self._settings = settings or TrinoSettings.from_env()
        self._connect = connect
        self._sources = sources_registry or SourcesRegistry(table_name=sources_table, region=region, executor=_EXECUTOR)

    async def close(self) -> None:
        """Nothing pooled: every query opens and closes its own connection."""

    @staticmethod
    def client_tags(namespace: str) -> tuple[str, ...]:
        """Client tags for resource-group selection and audit."""
        return ("coa", f"coa-namespace:{namespace}")

    @instrumented("trino")
    async def execute(
        self,
        sql: str,
        *,
        namespace: str,
        data_source_id: str = "",
        database: str = "",
        max_rows: int = 1000,
        timeout_seconds: int = _DEFAULT_TIMEOUT,
    ) -> QueryResult:
        """Execute SQL via Trino.

        Args:
            sql: The SQL to execute.
            namespace: Namespace (selects the Trino session user).
            data_source_id: Data source identifier (catalog lookup).
            database: Explicit ``catalog.schema`` override; skips the lookup.
            max_rows: Maximum rows to return.
            timeout_seconds: Max time to wait for completion (default 120s).

        Raises:
            TrinoQueryError: On execution failure.
            TrinoTimeoutError: If the query exceeds the timeout.
            UnsafeSQLError: If SQL contains non-SELECT statements.
        """
        start = time.perf_counter()
        federated_sql.validate_timeout(timeout_seconds)
        validate_namespace(namespace)
        sql = federated_sql.validate_and_prepare(sql, max_rows, self.prepare_sql)
        context = await self._authorized_context(sql, namespace, data_source_id, database)

        # The LAST grant and system-catalog decisions, on the exact text Trino receives.
        check_sent_text(sql, dialect="trino", namespace=namespace, route="trino", data_source_id=data_source_id or "")
        return await self._run_query(
            sql,
            namespace=namespace,
            context=context,
            max_rows=max_rows,
            timeout_seconds=timeout_seconds,
            start=start,
            event="trino_query_executed",
        )

    @instrumented("trino")
    async def execute_prepared(
        self,
        sql: str,
        *,
        namespace: str,
        data_source_id: str,
        max_rows: int = 1000,
        timeout_seconds: int = _DEFAULT_TIMEOUT,
    ) -> QueryResult:
        """Submit an already prepared statement without changing its bytes.

        The sealed metric route authorized ``plan.sql`` and must submit exactly
        that text; the checks still run on these bytes.
        """
        start = time.perf_counter()
        federated_sql.validate_timeout(timeout_seconds)
        validate_namespace(namespace)
        federated_sql.firewall.validate(sql)
        context = await self._authorized_context(sql, namespace, data_source_id, "")

        check_sent_text(
            sql, dialect="trino", namespace=namespace, route="trino_prepared", data_source_id=data_source_id or ""
        )
        return await self._run_query(
            sql,
            namespace=namespace,
            context=context,
            max_rows=max_rows,
            timeout_seconds=timeout_seconds,
            start=start,
            event="trino_prepared_query_executed",
        )

    async def health_check(self) -> dict[str, Any]:
        """Probe Trino reachability; returns a status dict, never raises."""

        def probe() -> None:
            conn = self._connect(self._settings, request_timeout=10)
            try:
                cursor = conn.cursor()
                cursor.execute("SELECT 1")
                cursor.fetchall()
            finally:
                conn.close()

        try:
            await asyncio.get_running_loop().run_in_executor(_EXECUTOR, probe)
            return {"status": "ok", "backend": "trino"}
        except Exception:
            return {"status": "error", "detail": "Trino health check failed"}

    @staticmethod
    def prepare_sql(sql: str, max_rows: int) -> str:
        """Return the exact statement Trino will receive (see :func:`federated_sql.prepare_sql`)."""
        return federated_sql.prepare_sql(sql, max_rows)

    async def _authorized_context(
        self, sql: str, namespace: str, data_source_id: str, explicit_database: str
    ) -> _CatalogContext:
        """Resolve the session catalog/schema and run the namespace scope check against it."""
        parsed: sqlglot.exp.Expression | None = federated_sql.try_parse(sql)
        if federated_sql.is_fully_qualified(parsed):
            logger.info("trino_qualified_sql_neutral_context", namespace=namespace)
            context = _CatalogContext(catalog="", schema="")
        else:
            context = await self._resolve_catalog_and_schema(namespace, data_source_id, explicit_database)
        await self._authorize_qualified_references(sql, namespace, context.catalog)
        return context

    async def _authorize_qualified_references(self, sql: str, namespace: str, default_catalog: str) -> None:
        await federated_sql.authorize_qualified_references(
            self._sources, sql, namespace, default_catalog, error=TrinoQueryError
        )

    async def _resolve_catalog_and_schema(
        self, namespace: str, data_source_id: str, explicit_database: str
    ) -> _CatalogContext:
        if explicit_database:
            catalog, _, schema = explicit_database.partition(".")
            if not catalog or not schema:
                raise TrinoQueryError("an explicit database must be given as catalog.schema on Trino")
            return _CatalogContext(catalog=catalog, schema=schema)
        source = await federated_sql.resolve_query_source(
            self._sources, namespace, data_source_id, error=TrinoQueryError
        )
        return self._catalog_context_for_source(namespace, source)

    def _catalog_context_for_source(self, namespace: str, source: dict[str, Any]) -> _CatalogContext:
        """Map an admitted source record to its Trino catalog and schema."""
        catalog = str(source.get(TRINO_CATALOG_ATTRIBUTE) or "")
        if not catalog:
            logger.warning("trino_catalog_missing", namespace=namespace, source_id=source_id_of(source))
            raise TrinoQueryError("source has no Trino catalog")
        discovered = source.get("discoveredSchemas") or []
        schema = str(discovered[0]) if discovered else ""
        if not schema and source.get("sourceSubType") in _DATABASE_IS_SCHEMA_SUB_TYPES:
            schema = source.get("athenaDatabase") or self._sources.parse_configuration(source).get("databaseName", "")
        if not schema:
            logger.warning(
                "catalog_resolution_database_missing",
                namespace=namespace,
                source_id=source_id_of(source),
                catalog=catalog,
            )
            raise TrinoQueryError("source database metadata is unavailable")
        logger.info("catalog_resolution", path="trino", catalog=catalog, schema=schema, namespace=namespace)
        return _CatalogContext(catalog=catalog, schema=schema)

    async def _run_query(
        self,
        sql: str,
        *,
        namespace: str,
        context: _CatalogContext,
        max_rows: int,
        timeout_seconds: int,
        start: float,
        event: str,
    ) -> QueryResult:
        """Submit ``sql`` as the namespace user and fetch up to ``max_rows`` rows."""
        cursors: list[Any] = []

        def run() -> tuple[list[Any], list[Any]]:
            conn = self._connect(
                self._settings,
                user=namespace_user(namespace),
                catalog=context.catalog or None,
                schema=context.schema or None,
                client_tags=self.client_tags(namespace),
                session_properties={"query_max_run_time": f"{timeout_seconds}s"},
                request_timeout=timeout_seconds,
            )
            try:
                cursor = conn.cursor()
                cursors.append(cursor)
                cursor.execute(sql)
                fetched = cursor.fetchmany(max_rows + 1)
                return fetched, list(cursor.description or [])
            finally:
                conn.close()

        future = _EXECUTOR.submit(run)
        try:
            async with asyncio.timeout(timeout_seconds):
                fetched, description = await asyncio.wrap_future(future)
        except TimeoutError:
            self._cancel_in_background(cursors)
            raise TrinoTimeoutError(f"Trino query timed out after {timeout_seconds}s") from None
        except asyncio.CancelledError:
            self._cancel_in_background(cursors)
            raise
        except Exception as exc:
            raise self._engine_error(exc) from exc

        columns = [str(col[0]) for col in description]
        column_types = {str(col[0]): _base_type(col[1] if len(col) > 1 else "") for col in description}
        truncated = len(fetched) > max_rows
        rows = [{columns[i]: _varchar(v) for i, v in enumerate(row) if i < len(columns)} for row in fetched[:max_rows]]
        duration_ms = int((time.perf_counter() - start) * 1000)
        logger.info(
            event,
            namespace=namespace,
            catalog=context.catalog,
            duration_ms=duration_ms,
            row_count=len(rows),
            truncated=truncated,
        )
        return QueryResult(
            rows=rows,
            columns=columns,
            row_count=len(rows),
            truncated=truncated,
            duration_ms=duration_ms,
            engine="trino",
            sql=sql,
            column_types=column_types,
        )

    @staticmethod
    def _engine_error(exc: Exception) -> Exception:
        """Map a ``trino.exceptions`` error onto this module's errors, in Athena's message shape."""
        error_name = getattr(exc, "error_name", None)
        if error_name is None:
            return TrinoQueryError(f"Trino query FAILED: {type(exc).__name__}: {exc}")
        message = getattr(exc, "message", "") or str(exc)
        if error_name in _ENGINE_TIMEOUT_ERRORS:
            return TrinoTimeoutError(f"Trino query FAILED: {error_name}: {message}", remote_cancelled=True)
        return TrinoQueryError(f"Trino query FAILED: {error_name}: {message}")

    @staticmethod
    def _cancel_in_background(cursors: list[Any]) -> None:
        """Cancel an abandoned query so it stops holding cluster resources.

        A dedicated thread, not the pool: the pool may be saturated by the very
        queries being abandoned.
        """

        def cancel() -> None:
            for cursor in cursors:
                try:
                    cursor.cancel()
                except Exception as exc:  # best-effort: the caller already has its timeout
                    logger.warning("trino_cancel_failed", error=type(exc).__name__)
                    continue
                logger.info("trino_query_cancelled")

        threading.Thread(target=cancel, name="trino-cancel", daemon=True).start()
