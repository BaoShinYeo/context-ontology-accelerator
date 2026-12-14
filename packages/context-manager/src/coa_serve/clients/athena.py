# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Athena query executor — cross-source SQL execution via AWS Athena.

Executes SQL via Athena (Trino engine) against data sources registered in
the AWS Glue Data Catalog. Used for cross-source federation when VKG-translated
SQL references tables from multiple catalogs.

Security:
- Only SELECT statements allowed (validated via sqlglot AST).
- SQL comments stripped before validation to prevent bypass.
- Workgroup: coa-{namespace} (isolation per namespace).
- Timeout: 120s max poll.
"""

from __future__ import annotations

import asyncio
import os
import re
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

import boto3
import sqlglot
import structlog
from coa_common import resolve_region, sync_boto_config
from coa_common.constants import CONNECTOR_BACKED_SUB_TYPES, DatabaseSubType

from ..query_utils import validate_namespace
from . import federated_sql
from .base import QueryResult, instrumented
from .sent_text import check_sent_text
from .sources_registry import SourcesRegistry, source_id_of

logger = structlog.get_logger(__name__)


_POOL_SIZE = int(os.environ.get("ATHENA_THREAD_POOL_SIZE", "3"))
_EXECUTOR = ThreadPoolExecutor(max_workers=_POOL_SIZE, thread_name_prefix="athena")

# Observe warm queries sooner, then use the regular backoff for longer queries.
_POLL_EARLY_DELAYS = (0.25, 0.25, 0.25)
_POLL_INITIAL_DELAY = 0.5
_POLL_MAX_DELAY = 5.0
_POLL_BACKOFF = 2.0
_DEFAULT_TIMEOUT = 120


# Sub-type strings as recorded in a source row's ``sourceSubType`` attribute. Derived
# from ``coa_common.constants``, which mirrors the Smithy enum for consumers — serve
# among them — that do not depend on the generated control-plane package.
_CUSTOM_CONNECTOR_SUB_TYPE = DatabaseSubType.CUSTOM_CONNECTOR.value
_DATABRICKS_SUB_TYPE = DatabaseSubType.DATABRICKS_SQL_WAREHOUSE.value
_JDBC_SUB_TYPE = DatabaseSubType.JDBC_DATABASE.value

# Only reached below by a LEGACY row: `POST /sources` used to copy the caller's
# `glueConfiguration.athenaDataCatalogName` into the top-level system attribute and no
# longer does.
_GLUE_SUB_TYPE = DatabaseSubType.GLUE_DATABASE.value

# Sub-types whose recorded database is a real database inside their own catalog, so the
# configured value is the right thing to send as Athena's `Database`. The one exclusion is
# federated JDBC, whose `databaseName` is its database while its federated catalog is keyed
# by SCHEMA — `postgres` would be sent where `public` belongs. A row with no
# `sourceSubType` is a legacy row and keeps the same treatment.
_OWN_DATABASE_SUB_TYPES = CONNECTOR_BACKED_SUB_TYPES | {_GLUE_SUB_TYPE}

# Log label per sub-type for the ``catalog_resolution`` event. A sub-type absent here
# logs as `glue_nested` via the ``.get`` default below with nothing raised, which is
# right ONLY for native Glue in a nested catalog and for a row whose attribute is
# missing — hence the tripwire in ``tests/unit/test_athena_executor.py``.
_CATALOG_PATH_LABELS = {
    _CUSTOM_CONNECTOR_SUB_TYPE: "custom_connector",
    _DATABRICKS_SUB_TYPE: "databricks_sql_warehouse",
    _JDBC_SUB_TYPE: "federated",
}

# Athena's name for the account's root Glue Data Catalog, and the value it assumes
# when QueryExecutionContext.Catalog is omitted. A source recording this as its
# catalog is saying "the root catalog", which is the absence of a nested one.
_ROOT_CATALOG = "AwsDataCatalog"


@dataclass(frozen=True)
class _CatalogContext:
    """Where a query runs."""

    catalog: str
    """Athena ``QueryExecutionContext.Catalog``; empty for the Glue-native path."""
    database: str
    """Athena ``QueryExecutionContext.Database``."""


_TIMED_OUT_ERROR_TYPES = frozenset({206, 210})
"""``AthenaError.ErrorType`` values Athena's error catalog describes as "Query timed out" (206 and 210, the only ones).

https://docs.aws.amazon.com/athena/latest/ug/error-reference.html, "Error type reference".
"""


def _engine_timed_out(athena_error: object) -> bool:
    """Athena stopped the query at its own run-time limit, by its structured error type, never its text."""
    return isinstance(athena_error, dict) and athena_error.get("ErrorType") in _TIMED_OUT_ERROR_TYPES


# A Glue managed connection behind a federated catalog that is still starting
# fails every query with "HIVE_METASTORE_ERROR: The connection status for this
# connection was not found. Please wait until connection is ready". It clears in
# seconds, so the same SQL is submitted again (Athena cannot resume a failed
# query). Athena has no error type for this case (204 is any metastore error, and
# Retryable is not documented for it), so the reason text is read: the error code
# first, then one of the known phrases right after it (optionally behind the Java
# exception class the metastore names). A phrase elsewhere (inside a table name a
# metastore error quotes, or after another error code) does not match.
# scripts/onboard-demo.sh applies the same rule to its warm-up.
_CONNECTION_NOT_READY = re.compile(
    r"\s*HIVE_METASTORE_ERROR:\s*"
    r"([\w.$]+Exception:\s*)?"
    r"(the connection status for this connection was not found"
    r"|please wait until (the )?connection is ready"
    r"|(the )?connection is not ready)",
    re.IGNORECASE,
)
# The waits before each retry: two retries, so three attempts in all. A retry happens
# only when its wait and one more second still fit in timeout_seconds.
_CONNECTION_RETRY_DELAYS_S = (2.0, 4.0)


def _connection_not_ready(reason: str) -> bool:
    """Whether a failed query's reason is a federated connection still starting (transient)."""
    return bool(_CONNECTION_NOT_READY.match(reason or ""))


class AthenaQueryError(RuntimeError):
    """Raised when Athena query execution fails."""


class AthenaConnectionNotReadyError(AthenaQueryError):
    """Raised when a federated catalog's Glue connection is still starting.

    Retried inside ``execute`` by ``_run_with_connection_retry``.
    """


class AthenaTimeoutError(TimeoutError):
    """Raised when Athena query exceeds timeout."""

    def __init__(self, message: str, *, remote_cancelled: bool = False) -> None:
        """``remote_cancelled`` is True only when Athena itself ended the query, so the cancellation is observed."""
        super().__init__(message)
        self.remote_cancelled = remote_cancelled


class AthenaQueryExecutor:
    """Executes SQL via Athena against Glue-cataloged data sources.

    Used for cross-source queries when VKG translation produces SQL
    referencing tables from multiple data sources.

    Database resolution (in priority order):
    1. Explicit ``database`` param passed to execute()
    2. Registered, queryable source lookup

    Unqualified SQL is refused when its source context cannot be established.
    Fully-qualified SQL uses a neutral execution context because every table
    carries its own catalog and schema.
    """

    def __init__(
        self,
        region: str | None = None,
        workgroup_prefix: str | None = None,
        workgroup: str | None = None,
        output_s3: str | None = None,
        sources_table: str | None = None,
        sources_registry: SourcesRegistry | None = None,
        stop_on_timeout: bool = False,
    ):
        """Configure Athena region, workgroup, output location, and sources registry.

        Args:
            region: AWS region. Defaults to the resolved region.
            workgroup_prefix: Prefix for per-namespace workgroups. Defaults to
                ``ATHENA_WORKGROUP_PREFIX`` then ``"coa-"``.
            workgroup: Fixed workgroup that overrides per-namespace resolution.
                Defaults to the ``ATHENA_WORKGROUP`` env var.
            output_s3: Default S3 output location. Defaults to ``ATHENA_OUTPUT_S3``.
            sources_table: DynamoDB sources table name for database lookups.
            sources_registry: Pre-built registry; created from ``sources_table`` when omitted.
            stop_on_timeout: Ask Athena to stop a query the wait gave up on (its deadline passed, or the
                wait was cancelled), best-effort and in the background, so it does not keep scanning.
        """
        self._region = region or resolve_region()
        self._fixed_workgroup = workgroup or os.environ.get("ATHENA_WORKGROUP")
        self._workgroup_prefix = workgroup_prefix or os.environ.get("ATHENA_WORKGROUP_PREFIX", "coa-")
        self._default_output_s3 = output_s3 or os.environ.get("ATHENA_OUTPUT_S3", "")
        self._default_database = os.environ.get("ATHENA_DATABASE", "default")
        self._stop_on_timeout = stop_on_timeout
        self._athena = boto3.client("athena", region_name=self._region, config=sync_boto_config())
        self._sources = sources_registry or SourcesRegistry(
            table_name=sources_table, region=self._region, executor=_EXECUTOR
        )

    async def close(self) -> None:
        """Release boto3 client resources."""
        self._athena.close()

    @instrumented("athena")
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
        """Execute SQL via Athena.

        Args:
            sql: The SQL to execute.
            namespace: Namespace (used for workgroup: coa-{namespace}).
            data_source_id: Data source identifier (used for DDB database lookup).
            database: Glue database name (explicit override; skips DDB lookup).
            max_rows: Maximum rows to return.
            timeout_seconds: Max time to wait for completion (default 120s).

        Returns:
            QueryResult with rows, columns, and metadata.

        Raises:
            AthenaQueryError: On execution failure.
            AthenaTimeoutError: If query exceeds timeout.
            UnsafeSQLError: If SQL contains non-SELECT statements.
        """
        start = time.perf_counter()

        federated_sql.validate_timeout(timeout_seconds)
        validate_namespace(namespace)
        sql = federated_sql.validate_and_prepare(sql, max_rows, self.prepare_sql)
        parsed = self._try_parse(sql)

        # SQL whose every table reference already carries a catalog is
        # self-describing: Athena resolves each name against its own qualifier and
        # ignores the QueryExecutionContext, so none is resolved. Unparseable SQL is
        # treated as unqualified.
        if federated_sql.is_fully_qualified(parsed):
            logger.info("athena_qualified_sql_neutral_context", namespace=namespace)
            resolved_catalog, resolved_db = "", self._default_database
            # Still fail-closed on out-of-namespace references: fully-qualified SQL
            # is exactly what _authorize_qualified_references guards against, so it
            # MUST run here too. No single default catalog applies, so pass "".
            await self._authorize_qualified_references(sql, namespace, resolved_catalog)
        else:
            context = await self._resolve_catalog_and_database(namespace, data_source_id, database)
            resolved_catalog, resolved_db = context.catalog, context.database
            await self._authorize_qualified_references(sql, namespace, resolved_catalog)
        workgroup = self._fixed_workgroup or await self._resolve_workgroup(namespace)
        try:

            async def revalidate_retry() -> None:
                if federated_sql.is_fully_qualified(parsed):
                    await self._authorize_qualified_references(sql, namespace, resolved_catalog)
                    return
                refreshed = await self._resolve_catalog_and_database(namespace, data_source_id, database)
                if refreshed != context:
                    raise AthenaQueryError("Source metadata changed before Athena query submission")

            # The LAST grant and system-catalog decisions, on the exact text Athena
            # receives (``sql`` is the prepared text from here on).
            check_sent_text(
                sql, dialect="trino", namespace=namespace, route="athena", data_source_id=data_source_id or ""
            )
            query_id = await self._run_with_connection_retry(
                sql,
                resolved_db,
                workgroup,
                resolved_catalog,
                timeout_seconds,
                revalidate_retry=revalidate_retry,
            )
        except AthenaQueryError as exc:
            raise self._explain_federation_failure(exc, resolved_catalog) from exc
        rows, columns, has_more, column_types = await self._get_results(query_id, max_rows)

        duration_ms = int((time.perf_counter() - start) * 1000)

        logger.info(
            "athena_query_executed",
            namespace=namespace,
            query_id=query_id,
            duration_ms=duration_ms,
            row_count=len(rows),
            truncated=has_more,
        )

        return QueryResult(
            rows=rows,
            columns=columns,
            row_count=len(rows),
            truncated=has_more,
            duration_ms=duration_ms,
            engine="athena",
            sql=sql,
            column_types=column_types,
        )

    @instrumented("athena")
    async def execute_prepared(
        self,
        sql: str,
        *,
        namespace: str,
        data_source_id: str,
        max_rows: int = 1000,
        timeout_seconds: int = _DEFAULT_TIMEOUT,
    ) -> QueryResult:
        """Submit an already prepared Athena statement without changing its bytes.

        The sealed metric route authorized ``plan.sql`` and must submit exactly
        that text: :meth:`execute` would call :meth:`prepare_sql` again, and a
        second preparation can return a different text, so the bytes submitted
        would not be the bytes the plan's final ``evaluate`` read (the review's
        sent-text requirement). This is the Athena
        counterpart of :meth:`RedshiftDataAPIExecutor.execute_prepared`.

        The checks still run — on these exact bytes, which is the point — but no
        render step sits between them and the submission.
        """
        start = time.perf_counter()
        federated_sql.validate_timeout(timeout_seconds)
        validate_namespace(namespace)
        federated_sql.firewall.validate(sql)

        parsed = self._try_parse(sql)
        context: _CatalogContext | None = None
        if federated_sql.is_fully_qualified(parsed):
            resolved_catalog, resolved_db = "", self._default_database
            await self._authorize_qualified_references(sql, namespace, resolved_catalog)
        else:
            context = await self._resolve_catalog_and_database(namespace, data_source_id, None)
            resolved_catalog, resolved_db = context.catalog, context.database
            await self._authorize_qualified_references(sql, namespace, resolved_catalog)
        workgroup = self._fixed_workgroup or await self._resolve_workgroup(namespace)

        # The last grant and system-catalog decisions, on the bytes submitted below.
        check_sent_text(
            sql, dialect="trino", namespace=namespace, route="athena_prepared", data_source_id=data_source_id or ""
        )

        async def revalidate_retry() -> None:
            """Re-prove the route when a federated connection retry resubmits.

            The sealed route reached Athena through ``execute`` before this method
            existed, so it had this re-check; without it a resubmission could land
            after the source metadata changed.
            """
            if federated_sql.is_fully_qualified(parsed):
                await self._authorize_qualified_references(sql, namespace, resolved_catalog)
                return
            refreshed = await self._resolve_catalog_and_database(namespace, data_source_id, None)
            if refreshed != context:
                raise AthenaQueryError("Source metadata changed before Athena query submission")

        try:
            query_id = await self._run_with_connection_retry(
                sql,
                resolved_db,
                workgroup,
                resolved_catalog,
                timeout_seconds,
                revalidate_retry=revalidate_retry,
            )
        except AthenaQueryError as exc:
            raise self._explain_federation_failure(exc, resolved_catalog) from exc
        rows, columns, has_more, column_types = await self._get_results(query_id, max_rows)
        duration_ms = int((time.perf_counter() - start) * 1000)
        logger.info(
            "athena_prepared_query_executed",
            namespace=namespace,
            query_id=query_id,
            duration_ms=duration_ms,
            row_count=len(rows),
            truncated=has_more,
        )
        return QueryResult(
            rows=rows,
            columns=columns,
            row_count=len(rows),
            truncated=has_more,
            duration_ms=duration_ms,
            engine="athena",
            sql=sql,
            column_types=column_types,
        )

    async def health_check(self) -> dict[str, Any]:
        """Probe Athena reachability; returns a status dict, never raises."""
        try:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(
                _EXECUTOR,
                lambda: self._athena.list_work_groups(MaxResults=1),
            )
            return {"status": "ok", "backend": "athena"}
        except Exception:
            return {"status": "error", "detail": "Athena health check failed"}

    async def _authorize_qualified_references(self, sql: str, namespace: str, default_catalog: str) -> None:
        """Deny qualified references outside ``namespace`` before Athena sees SQL.

        See :func:`federated_sql.authorize_qualified_references`. A common cause of a
        denial is a native Glue source in a non-root catalog whose (catalog, database)
        is not in scope.
        """
        await federated_sql.authorize_qualified_references(
            self._sources, sql, namespace, default_catalog, error=AthenaQueryError
        )

    async def _run_with_connection_retry(
        self,
        sql: str,
        database: str,
        workgroup: str,
        catalog: str,
        timeout_seconds: int,
        *,
        revalidate_retry=None,
    ) -> str:
        """Run the query, submitting it again while its federated connection is still starting.

        The first attempt waits ``timeout_seconds``, as before. Only
        :class:`AthenaConnectionNotReadyError` is retried, once per entry of
        ``_CONNECTION_RETRY_DELAYS_S`` and only while that wait and one more second fit
        in ``timeout_seconds`` counted from the first attempt. Any other failure
        (including a failed submit), or the last not-ready one, is raised. Returns the
        succeeded query id.
        """
        deadline = time.perf_counter() + timeout_seconds
        wait_s = timeout_seconds
        delays = iter(_CONNECTION_RETRY_DELAYS_S)
        attempt = 0
        while True:
            attempt += 1
            if attempt > 1 and revalidate_retry is not None:
                await revalidate_retry()
            query_id = await self._start_query(sql, database, workgroup, catalog=catalog)
            try:
                await self._wait_or_stop(query_id, wait_s)
                return query_id
            except AthenaConnectionNotReadyError:
                delay = next(delays, None)  # None: no retry left
                if delay is None or deadline - time.perf_counter() <= delay + 1:
                    logger.warning("athena_connection_not_ready", query_id=query_id, attempts=attempt, catalog=catalog)
                    raise
                logger.info("athena_connection_not_ready_retry", query_id=query_id, attempt=attempt, delay_s=delay)
                await asyncio.sleep(delay)
                wait_s = max(1, int(deadline - time.perf_counter()))

    async def _start_query(self, sql: str, database: str, workgroup: str, catalog: str = "") -> str:
        context: dict[str, str] = {"Database": database, "Catalog": catalog or _ROOT_CATALOG}
        kwargs: dict[str, Any] = {
            "QueryString": sql,
            "QueryExecutionContext": context,
            "WorkGroup": workgroup,
        }
        if self._default_output_s3:
            kwargs["ResultConfiguration"] = {"OutputLocation": self._default_output_s3}

        submission = _EXECUTOR.submit(self._athena.start_query_execution, **kwargs)
        try:
            response = await asyncio.wrap_future(submission)
        except asyncio.CancelledError:
            if self._stop_on_timeout:
                # The blocking SDK call can outlive even the caller's event loop.
                submission.add_done_callback(self._stop_abandoned_submission)
            raise
        return response["QueryExecutionId"]

    def _stop_abandoned_submission(self, submission: Future[dict[str, Any]]) -> None:
        if not submission.cancelled() and submission.exception() is None:
            self._stop_in_background(submission.result()["QueryExecutionId"])

    async def _wait_or_stop(self, query_id: str, timeout_seconds: int) -> None:
        """Wait for the query; one the wait gives up on is stopped when the executor opted in.

        Our deadline passed, or the caller stopped waiting: a query left running runs on to the DML timeout and
        holds a slot of the account-wide active-query quota that every namespace's queries share.
        """
        try:
            await self._wait_for_completion(query_id, timeout_seconds)
        except AthenaTimeoutError as exc:
            if not exc.remote_cancelled:
                self._stop_in_background(query_id)
            raise
        except asyncio.CancelledError:
            self._stop_in_background(query_id)
            raise

    def _stop_in_background(self, query_id: str) -> None:
        """Ask Athena to stop ``query_id`` without awaiting it, when the executor opted in.

        A plain submit, not an await, so a cancelled caller cannot skip it.
        """
        if self._stop_on_timeout:
            _EXECUTOR.submit(self._stop_quietly, query_id)

    def _stop_quietly(self, query_id: str) -> None:
        try:
            self._athena.stop_query_execution(QueryExecutionId=query_id)
        except Exception as exc:  # best-effort: the caller already has its timeout
            logger.warning("athena_stop_failed", query_id=query_id, error=type(exc).__name__)
            return
        logger.info("athena_query_stopped", query_id=query_id)

    async def _wait_for_completion(self, query_id: str, timeout_seconds: int) -> None:
        deadline = time.perf_counter() + timeout_seconds
        early_delays = iter(_POLL_EARLY_DELAYS)
        delay = _POLL_INITIAL_DELAY

        while True:
            response = await self._poll_before_deadline(query_id, deadline)
            state = response["QueryExecution"]["Status"]["State"]

            if state == "SUCCEEDED":
                return
            if state in ("FAILED", "CANCELLED"):
                status = response["QueryExecution"]["Status"]
                reason = status.get("StateChangeReason", "Unknown error")
                if state == "FAILED" and _engine_timed_out(status.get("AthenaError")):
                    raise AthenaTimeoutError(f"Athena query {query_id} FAILED: {reason}", remote_cancelled=True)
                if state == "FAILED" and _connection_not_ready(reason):
                    raise AthenaConnectionNotReadyError(f"Athena query {state}: {reason}")
                raise AthenaQueryError(f"Athena query {state}: {reason}")

            sleep_delay = next(early_delays, None)
            if sleep_delay is None:
                sleep_delay = delay
                delay = min(delay * _POLL_BACKOFF, _POLL_MAX_DELAY)
            await asyncio.sleep(min(sleep_delay, max(0.0, deadline - time.perf_counter())))

    async def _poll_before_deadline(self, query_id: str, deadline: float) -> dict[str, Any]:
        message = f"Athena query {query_id} timed out before the next status was available"
        remaining = deadline - time.perf_counter()
        if remaining <= 0:
            raise AthenaTimeoutError(message)
        loop = asyncio.get_running_loop()
        try:
            async with asyncio.timeout(remaining) as budget:
                response = await loop.run_in_executor(
                    _EXECUTOR, lambda: self._athena.get_query_execution(QueryExecutionId=query_id)
                )
        except TimeoutError:
            if budget.expired():
                raise AthenaTimeoutError(message) from None
            raise
        if time.perf_counter() >= deadline:
            raise AthenaTimeoutError(message)
        return response

    _ATHENA_PAGE_MAX = 1000
    """Athena GetQueryResults hard limit on rows per call."""

    async def _get_results(
        self, query_id: str, max_rows: int
    ) -> tuple[list[dict[str, Any]], list[str], bool, dict[str, str]]:
        """Fetch up to ``max_rows`` result rows, following NextToken across pages.

        Athena caps GetQueryResults at 1000 rows per call and returns a
        ``NextToken`` for the remainder.

        Note the Athena quirk this loop depends on: the header row is present
        ONLY on the first page. Stripping ``rows[1:]`` unconditionally would eat
        one real data row per subsequent page.
        """
        loop = asyncio.get_running_loop()
        rows: list[dict[str, Any]] = []
        columns: list[str] = []
        column_types: dict[str, str] = {}
        next_token: str | None = None
        first_page = True
        truncated = False

        while True:
            # Request only what is still needed; +1 on the first page for the header.
            want = max_rows - len(rows) + (1 if first_page else 0)
            page_size = max(1, min(want, self._ATHENA_PAGE_MAX))
            kwargs: dict[str, Any] = {"QueryExecutionId": query_id, "MaxResults": page_size}
            if next_token:
                kwargs["NextToken"] = next_token

            response = await loop.run_in_executor(
                _EXECUTOR,
                lambda kw=kwargs: self._athena.get_query_results(**kw),
            )

            result_set = response["ResultSet"]
            page_rows = result_set.get("Rows", [])
            if first_page:
                column_info = result_set["ResultSetMetadata"]["ColumnInfo"]
                columns = [col["Name"] for col in column_info]
                column_types = {col["Name"]: str(col.get("Type", "")).lower() for col in column_info}
                page_rows = page_rows[1:] if page_rows else []
                first_page = False

            for row in page_rows:
                if len(rows) >= max_rows:
                    truncated = True
                    break
                row_dict = {}
                for i, datum in enumerate(row.get("Data", [])):
                    if i < len(columns):
                        row_dict[columns[i]] = datum.get("VarCharValue")
                rows.append(row_dict)

            next_token = response.get("NextToken")
            if not next_token or len(rows) >= max_rows:
                break

        return rows, columns, bool(next_token) or truncated, column_types

    @staticmethod
    def _try_parse(sql: str) -> sqlglot.exp.Expression | None:
        """Parse ``sql`` for the Trino dialect, or None when it will not parse."""
        return federated_sql.try_parse(sql)

    @staticmethod
    def prepare_sql(sql: str, max_rows: int) -> str:
        """Return the exact statement Athena will submit (see :func:`federated_sql.prepare_sql`)."""
        return federated_sql.prepare_sql(sql, max_rows)

    @staticmethod
    def _inject_limit(sql: str, max_rows: int, parsed: sqlglot.exp.Expression | None = None) -> str:
        """Inject/cap the OUTER-query LIMIT (see :func:`federated_sql.inject_limit`)."""
        return federated_sql.inject_limit(sql, max_rows, parsed)

    @staticmethod
    def _explain_federation_failure(exc: AthenaQueryError, catalog: str) -> AthenaQueryError:
        """Append the actionable cause to Athena's opaque federation failures.

        Athena collapses both grants a connector needs into messages that name
        neither the grant nor the principal. A denied ``lambda:InvokeFunction``
        surfaces only as ``Insufficient permissions to execute the query``, and a
        denied spill read as a bare S3 ``403``. Both are customer-side resource
        policies in the connector's own account, so the operator reading this
        message is the only person who can act on it — and without the principal
        ARN they cannot.

        These two failures are invisible until first query: registration probes
        the connector with ``SHOW DATABASES`` as the *discovery* role, so a source
        granted discovery but not serve passes registration, approval and
        induction, then fails here.

        Returns a new error rather than raising so the caller keeps the original
        as ``__cause__``; the untouched Athena text stays in the traceback.
        """
        if not catalog:
            return exc

        message = str(exc)
        hint = ""
        if "Insufficient permissions to execute the query" in message:
            hint = (
                "The connector Lambda most likely does not allow this deployment to invoke it. "
                "Add a lambda:InvokeFunction resource-policy statement on the connector naming "
                "the serve runtime role (see the runtime-role-arn SSM parameter). Also check the "
                "function carries the tag 'coa:connector=true' — the identity policy on this side "
                "is scoped to that tag, so an untagged connector is not invocable."
            )
        elif "Access Denied" in message and "Amazon S3" in message:
            hint = (
                "The connector's spill bucket most likely does not allow this deployment to read it. "
                "The bucket must use SSE-KMS with a customer-managed key tagged "
                "'coa:connector-spill=true', its key policy must grant kms:Decrypt to the serve "
                "runtime role with kms:ViaService, and its bucket policy must grant that role "
                "s3:GetObject. The connector must also spill under "
                "'connectors/<connectorId>/spills/' — the grant is scoped to that key prefix."
            )
        if not hint:
            return exc

        return AthenaQueryError(f"{message} — catalog {catalog!r}. {hint}")

    @staticmethod
    def _disambiguate_table_aliases(sql: str) -> str:
        """Rename table aliases that collide with a projection alias (see :mod:`federated_sql`).

        Not specific to custom connectors: any Athena-backed VKG query that sorts
        on a computed value can hit this.
        """
        return federated_sql.disambiguate_table_aliases(sql)

    async def _resolve_workgroup(self, namespace: str) -> str:
        """Resolve workgroup: DDB namespace record > prefix-based fallback."""
        workgroup = await self._sources.resolve_workgroup(namespace)
        if workgroup:
            return workgroup
        return f"{self._workgroup_prefix}{namespace}"

    async def _resolve_catalog_and_database(
        self, namespace: str, data_source_id: str, explicit_database: str
    ) -> _CatalogContext:
        """Resolve the Athena catalog and database for query execution.

        The catalog is whichever nested catalog under AwsDataCatalog the source
        lives in — a JDBC source's managed federated catalog, a custom connector's
        LAMBDA catalog, or the non-root catalog a native Glue source's database
        sits in — and the database is that catalog's schema. A Glue source in the
        account's root catalog needs no nested catalog, so it resolves to an empty
        one (which :meth:`_start_query` sends as ``AwsDataCatalog``) plus its Glue
        database name.

        Refuses sources where queryable is explicitly False or whose inventory
        cannot establish the requested namespace context.

        ``table_qualifier.catalog_for_source`` / ``schema_for_source`` mirror this
        branching for the cross-source path, which must name the SAME catalog and
        schema per source; keep the three in step.
        """
        if explicit_database:
            return _CatalogContext(catalog="", database=explicit_database)

        source = await self._resolve_query_source(namespace, data_source_id)
        return self._catalog_context_for_source(namespace, source)

    async def _resolve_query_source(self, namespace: str, data_source_id: str) -> dict[str, Any]:
        """Return one queryable source whose namespace context is established."""
        return await federated_sql.resolve_query_source(
            self._sources, namespace, data_source_id, error=AthenaQueryError
        )

    def _catalog_context_for_source(self, namespace: str, source: dict[str, Any]) -> _CatalogContext:
        """Map an admitted source record to Athena's catalog and database."""
        # Which nested catalog under AwsDataCatalog this source lives in, if any.
        # The Glue case is read from `athenaCatalog` rather than
        # `athenaDataCatalogName` deliberately: `athenaDataCatalogName` is the
        # system-managed attribute that DELETE keys its Lake-Formation-admin
        # teardown off (see sources_handler._handle_delete), so a caller-supplied
        # value must not be stored there. `athenaCatalog` carries the same value
        # with none of that authority.
        federated_catalog = source.get("athenaDataCatalogName") or ""
        # Whether the catalog came from the caller's declaration rather than from a
        # catalog this service provisioned.
        caller_declared = False
        if not federated_catalog:
            declared_catalog = source.get("athenaCatalog") or ""
            # Every DATABASE source records `athenaCatalog`, most of them as the
            # root catalog — which means "no nested catalog", not "a catalog named
            # AwsDataCatalog", so it must not be sent as one.
            if declared_catalog and declared_catalog != _ROOT_CATALOG:
                federated_catalog = declared_catalog
                caller_declared = True
        if federated_catalog:
            sub_type = source.get("sourceSubType") or ""
            # Whether this source resolves its own database rather than being keyed
            # by its schema (see `_OWN_DATABASE_SUB_TYPES`); `not sub_type`
            # keeps a legacy row on its historical resolution.
            resolves_own_database = sub_type in _OWN_DATABASE_SUB_TYPES or caller_declared or not sub_type
            discovered = source.get("discoveredSchemas") or []
            if discovered:
                schema = discovered[0]
                schema_source = "discoveredSchemas"
            elif resolves_own_database and (
                configured_database := (
                    source.get("athenaDatabase") or self._sources.parse_configuration(source).get("databaseName", "")
                )
            ):
                # A connector-backed source, and a Glue source in a nested catalog,
                # are each scoped to exactly one database and record it at
                # onboarding, so use that rather than a default that has nothing to
                # do with either. Reachable when a scan discovered zero tables.
                schema = configured_database
                schema_source = "configuredDatabase"
            else:
                logger.warning(
                    "catalog_resolution_database_missing",
                    namespace=namespace,
                    source_id=source_id_of(source),
                    catalog=federated_catalog,
                )
                raise AthenaQueryError("source database metadata is unavailable")
            logger.info(
                "catalog_resolution",
                path=_CATALOG_PATH_LABELS.get(sub_type, "glue_nested"),
                catalog=federated_catalog,
                schema=schema,
                schema_source=schema_source,
                namespace=namespace,
            )
            return _CatalogContext(catalog=federated_catalog, database=schema)

        # Glue-native path: use athenaCatalog/athenaDatabase if available
        athena_db = source.get("athenaDatabase") or source.get("glueDatabaseName") or ""
        if athena_db:
            logger.info("catalog_resolution", path="glue_native", database=athena_db, namespace=namespace)
            return _CatalogContext(catalog="", database=athena_db)

        config = self._sources.parse_configuration(source)
        db = config.get("databaseName", "")
        if not db:
            logger.warning(
                "catalog_resolution_database_missing",
                namespace=namespace,
                source_id=source_id_of(source),
            )
            raise AthenaQueryError("source database metadata is unavailable")
        logger.info("catalog_resolution", path="config_fallback", database=db, namespace=namespace)
        return _CatalogContext(catalog="", database=db)
