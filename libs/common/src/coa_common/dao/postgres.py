# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL implementation of the DatastoreDAO for the on-prem platform.

Each logical DynamoDB table is one PostgreSQL table (see
``deploy/sql/001_coa_schema.sql``) holding the whole item in a JSONB ``item``
column. ``pk``, ``sk`` and ``ttl`` are generated from the item, and GSIs are
expression indexes on ``item``. Expressions are translated by
:mod:`coa_common.dao.ddb_expr`.

Failures surface as botocore ``ClientError`` with DynamoDB error codes
(``ConditionalCheckFailedException``, ``TransactionCanceledException``,
``ValidationException``, ``ResourceNotFoundException``) so existing handlers
keep working.
"""

from __future__ import annotations

import logging
import os
import re
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
from typing import Any, Protocol, cast

from boto3.dynamodb.conditions import ConditionBase
from botocore.exceptions import ClientError

from coa_common.dao.base import DatastoreDAO, PaginatedResult, QueryParams
from coa_common.dao.ddb_expr import (
    ExpressionError,
    SqlParams,
    condition_object_to_expression,
    from_json,
    to_json,
    translate_condition,
    translate_update,
)

logger = logging.getLogger(__name__)

PG_DSN_ENV = "COA_PG_DSN"
DEFAULT_PAGE_SIZE = 1000
_EMPTY_DOC = "'{}'::jsonb"
_ATTRIBUTE_NAME = re.compile(r"[A-Za-z0-9_.-]+")


@dataclass(frozen=True)
class IndexSchema:
    """A global secondary index: its key attributes and whether it projects only keys."""

    partition_key: str
    sort_key: str | None = None
    keys_only: bool = False


@dataclass(frozen=True)
class TableSchema:
    """Key layout of one logical table, mirroring its DynamoDB definition in ``infra/lib/stacks``."""

    sql_name: str
    partition_key: str
    sort_key: str | None = None
    indexes: Mapping[str, IndexSchema] = field(default_factory=dict)
    ttl_attribute: str | None = None

    def __post_init__(self) -> None:
        """Reject names that could not be inlined safely into index expressions."""
        attributes = [self.partition_key, self.sort_key, self.ttl_attribute]
        attributes += [a for index in self.indexes.values() for a in (index.partition_key, index.sort_key)]
        for attribute in filter(None, attributes):
            if not _ATTRIBUTE_NAME.fullmatch(attribute):
                raise ValueError(f"attribute name {attribute!r} cannot be used in an index expression")
        if not re.fullmatch(r"[a-z_][a-z0-9_]*", self.sql_name):
            raise ValueError(f"table name {self.sql_name!r} is not a plain SQL identifier")

    @property
    def key_attributes(self) -> tuple[str, ...]:
        """The primary key attribute names, partition key first."""
        return (self.partition_key, self.sort_key) if self.sort_key else (self.partition_key,)

    @property
    def conflict_target(self) -> str:
        """The ``ON CONFLICT`` column list of the primary key."""
        return "(pk, sk)" if self.sort_key else "(pk)"


TABLE_SCHEMAS: dict[str, TableSchema] = {
    "roles": TableSchema("coa_roles", "PK", "SK"),
    "resource_role_mappings": TableSchema(
        "coa_resource_role_mappings",
        "PK",
        "SK",
        {
            "PrincipalIndex": IndexSchema("principalKey", "resourceRoleKey"),
            "NamespaceGrantsIndex": IndexSchema("namespaceKey", "principalRoleKey"),
        },
    ),
    "cache_invalidation": TableSchema("coa_cache_invalidation", "PK", "SK"),
    "idempotency": TableSchema("coa_idempotency", "PK", ttl_attribute="ttl"),
    "namespaces": TableSchema("coa_namespaces", "PK", "SK", {"NameByIndex": IndexSchema("name")}, ttl_attribute="ttl"),
    "sources": TableSchema(
        "coa_sources",
        "PK",
        "SK",
        {
            "ByNamespace": IndexSchema("namespaceId", "createdAt"),
            "BySourceType": IndexSchema("namespaceId", "sourceTypeCreatedAt"),
            "ByName": IndexSchema("namespaceId", "name", keys_only=True),
        },
    ),
    "source_scan_jobs": TableSchema("coa_source_scan_jobs", "PK", "SK", {"ByNamespace": IndexSchema("namespaceId")}),
    "ontology_engine": TableSchema("coa_ontology_engine", "PK", "SK"),
    "metric_import_jobs": TableSchema("coa_metric_import_jobs", "PK", "SK", ttl_attribute="ttl"),
    "session_metadata": TableSchema(
        "coa_session_metadata",
        "userId",
        "sessionId",
        {
            "userId-lastActiveAt-index": IndexSchema("userId", "lastActiveAt"),
            "userId-nsLastActiveAt-index": IndexSchema("userId", "nsLastActiveAt"),
        },
        ttl_attribute="ttl",
    ),
}


def resolve_table(table_name: str) -> TableSchema:
    """Map a configured table name to its schema.

    Accepts the logical name (``resource-role-mappings``), the SQL name
    (``coa_resource_role_mappings``) or the AWS-style prefixed name
    (``coa-dev-resource-role-mappings``); the longest matching suffix wins.

    Raises:
        ValueError: If the name matches no known table.
    """
    normalized = table_name.strip().lower().replace("-", "_")
    for logical in sorted(TABLE_SCHEMAS, key=len, reverse=True):
        if normalized == logical or normalized.endswith("_" + logical):
            return TABLE_SCHEMAS[logical]
    raise ValueError(f"no PostgreSQL schema for table {table_name!r}; known: {', '.join(sorted(TABLE_SCHEMAS))}")


class _Cursor(Protocol):
    @property
    def rowcount(self) -> int: ...

    def fetchone(self) -> Any: ...

    def fetchall(self) -> list[Any]: ...


class _Connection(Protocol):
    @property
    def closed(self) -> bool: ...

    @property
    def broken(self) -> bool: ...

    def execute(self, query: Any, params: Any = None) -> _Cursor: ...

    def transaction(self) -> AbstractContextManager[Any]: ...


class _ConditionFailed(Exception):
    """A write's condition evaluated false; callers turn it into the matching ``ClientError``."""


def _client_error(code: str, message: str, operation: str, **extra: Any) -> ClientError:
    response: dict[str, Any] = {"Error": {"Code": code, "Message": message}, **extra}
    return ClientError(cast(Any, response), operation)


def _text_key(attribute: str, alias: str = "t") -> str:
    return f"(({alias}.item ->> '{attribute}') COLLATE \"C\")"


def _open_connection(dsn: str | None) -> _Connection:
    import psycopg

    resolved = dsn or os.environ.get(PG_DSN_ENV)
    if not resolved:
        raise RuntimeError(f"{PG_DSN_ENV} is not set; the on-prem DAO needs a PostgreSQL DSN")
    return cast("_Connection", psycopg.connect(resolved, autocommit=True))


_THREAD_CONNECTIONS = threading.local()


def _normalized_condition(
    condition: str | ConditionBase | None,
    names: Mapping[str, str] | None,
    values: Mapping[str, Any] | None,
) -> tuple[str | None, dict[str, str], dict[str, Any]]:
    merged_names, merged_values = dict(names or {}), dict(values or {})
    if not isinstance(condition, ConditionBase):
        return condition or None, merged_names, merged_values
    expression, extra_names, extra_values = condition_object_to_expression(condition)
    if extra_names.keys() & merged_names.keys() or extra_values.keys() & merged_values.keys():
        raise ExpressionError("condition object placeholders collide with the supplied ones")
    return expression, {**merged_names, **extra_names}, {**merged_values, **extra_values}


@dataclass
class _Write:
    """One write or condition check, as a single call or a ``TransactItems`` entry."""

    schema: TableSchema
    key: dict[str, Any]
    condition: str | None = None
    names: dict[str, str] = field(default_factory=dict)
    values: dict[str, Any] = field(default_factory=dict)


class PostgresDAO(DatastoreDAO):
    """Concrete DAO backed by one PostgreSQL table.

    Parameters
    ----------
    table_name:
        The configured table name; see :func:`resolve_table`.
    dsn:
        PostgreSQL connection string. Defaults to ``COA_PG_DSN``, read on first use.
    connect:
        Connection factory, for tests. Connections are cached per thread.
    """

    def __init__(
        self,
        table_name: str,
        *,
        dsn: str | None = None,
        connect: Callable[[], _Connection] | None = None,
    ) -> None:
        """Bind the DAO to the PostgreSQL table for *table_name*."""
        self._table_name = table_name
        self._schema = resolve_table(table_name)
        self._connect: Callable[[], _Connection] = connect or (lambda: _open_connection(dsn))
        self._cache_key: object = connect if connect is not None else ("dsn", dsn)

    # ── Connection and error mapping ────────────────────────────────────────

    def _connection(self) -> _Connection:
        cache: dict[object, _Connection] = _THREAD_CONNECTIONS.__dict__.setdefault("cache", {})
        conn = cache.get(self._cache_key)
        if conn is None or conn.closed or conn.broken:
            conn = cache[self._cache_key] = self._connect()
        return conn

    @contextmanager
    def _transaction(self, operation: str) -> Iterator[_Connection]:
        from psycopg import errors

        conn = self._connection()
        try:
            with conn.transaction():
                yield conn
        except errors.UndefinedTable as exc:
            raise _client_error("ResourceNotFoundException", f"Requested resource not found: {exc}", operation) from exc
        except (errors.DataError, errors.NotNullViolation) as exc:
            raise _client_error("ValidationException", str(exc), operation) from exc
        except (errors.SerializationFailure, errors.DeadlockDetected) as exc:
            raise _client_error("TransactionConflictException", str(exc), operation) from exc

    def _key_sql(self, schema: TableSchema, key: Mapping[str, Any], params: SqlParams, operation: str) -> str:
        if set(key) != set(schema.key_attributes) or not all(isinstance(key[a], str) for a in schema.key_attributes):
            raise _client_error("ValidationException", "The provided key element does not match the schema", operation)
        sql = f"t.pk = {params.bind(key[schema.partition_key])}"
        if schema.sort_key:
            sql += f" AND t.sk = {params.bind(key[schema.sort_key])}"
        return sql

    # ── Reads ───────────────────────────────────────────────────────────────

    def get(
        self,
        key: dict[str, Any],
        *,
        projection: list[str] | None = None,
        consistent_read: bool = False,
        raise_on_missing_table: bool = False,
    ) -> dict[str, Any] | None:
        """Fetch a single item by primary key.

        Args:
            key: Primary key attributes identifying the item.
            projection: Optional top-level attribute names to keep; keeps all when omitted.
            consistent_read: Accepted for interface parity; PostgreSQL reads are always consistent.
            raise_on_missing_table: Raise the ``ResourceNotFoundException`` of a missing
                table, for a caller that acts on an absent item.

        Returns:
            The item as a dict, or None if it does not exist or the table is missing.
        """
        params = SqlParams()
        sql = (
            f'SELECT t.item::text FROM "{self._schema.sql_name}" AS t '
            f"WHERE {self._key_sql(self._schema, key, params, 'GetItem')}"
        )
        try:
            with self._transaction("GetItem") as conn:
                row = conn.execute(sql, params.values).fetchone()
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ResourceNotFoundException" and not raise_on_missing_table:
                logger.warning("PG get failed", extra={"table": self._table_name}, exc_info=True)
                return None
            raise
        if row is None:
            return None
        item: dict[str, Any] = from_json(row[0])
        if projection:
            return {name: item[name] for name in projection if name in item}
        return item

    def get_attribute(self, key: dict[str, Any], attribute: str) -> Any | None:
        """Fetch a single attribute of an item by primary key, or None if absent."""
        item = self.get(key, projection=[attribute])
        return item.get(attribute) if item else None

    def query(self, params: QueryParams) -> PaginatedResult:
        """Run a key-conditioned query against the table or a secondary index."""
        return self.query_filtered(params)

    def query_filtered(
        self,
        params: QueryParams,
        *,
        filter_expression: str | None = None,
        filter_names: Mapping[str, str] | None = None,
        filter_values: Mapping[str, Any] | None = None,
    ) -> PaginatedResult:
        """:meth:`query` with a DynamoDB ``FilterExpression`` applied in SQL.

        Unlike DynamoDB, ``limit`` counts matching items rather than items read.
        """
        schema = self._schema
        index = None
        if params.index_name:
            index = schema.indexes.get(params.index_name)
            if index is None:
                raise _client_error("ValidationException", f"index {params.index_name!r} does not exist", "Query")
        key_columns = self._main_key_columns()
        order_attributes = list(schema.key_attributes)
        where: list[str] = []
        if index is not None:
            index_attributes = [a for a in (index.partition_key, index.sort_key) if a]
            for attribute in index_attributes:
                key_columns[attribute] = _text_key(attribute)
                where.append(f"{_text_key(attribute)} IS NOT NULL")
            order_attributes = index_attributes + [a for a in order_attributes if a not in index_attributes]
        sql_params = SqlParams()
        where.insert(
            0,
            translate_condition(
                params.key_condition,
                params=sql_params,
                names=params.expression_names,
                values=params.expression_values,
                doc="t.item",
                key_columns=key_columns,
            ),
        )
        if filter_expression:
            where.append(
                translate_condition(
                    filter_expression,
                    params=sql_params,
                    names={**(params.expression_names or {}), **(filter_names or {})},
                    values={**params.expression_values, **(filter_values or {})},
                    doc="t.item",
                    key_columns=self._main_key_columns(),
                )
            )
        return self._select_page(
            sql_params,
            where,
            [key_columns[a] for a in order_attributes],
            order_attributes,
            params.limit,
            params.exclusive_start_key,
            forward=params.scan_forward,
            keys_only=index is not None and index.keys_only,
            operation="Query",
        )

    def scan(
        self,
        *,
        filter_expression: str | None = None,
        expression_values: dict[str, Any] | None = None,
        limit: int | None = None,
        exclusive_start_key: dict[str, Any] | None = None,
        expression_names: dict[str, str] | None = None,
    ) -> PaginatedResult:
        """Scan the table in key order, optionally filtered and paginated.

        Unlike DynamoDB, ``limit`` counts matching items rather than items read.
        """
        sql_params = SqlParams()
        where = []
        if filter_expression:
            where.append(
                translate_condition(
                    filter_expression,
                    params=sql_params,
                    names=expression_names,
                    values=expression_values,
                    doc="t.item",
                    key_columns=self._main_key_columns(),
                )
            )
        attributes = list(self._schema.key_attributes)
        columns = ["t.pk", "t.sk"][: len(attributes)]
        return self._select_page(
            sql_params, where, columns, attributes, limit, exclusive_start_key, forward=True, operation="Scan"
        )

    def _main_key_columns(self) -> dict[str, str]:
        columns = {self._schema.partition_key: "t.pk"}
        if self._schema.sort_key:
            columns[self._schema.sort_key] = "t.sk"
        return columns

    def _select_page(
        self,
        params: SqlParams,
        where: list[str],
        order_columns: list[str],
        order_attributes: list[str],
        limit: int | None,
        start_key: Mapping[str, Any] | None,
        *,
        forward: bool,
        operation: str,
        keys_only: bool = False,
    ) -> PaginatedResult:
        if start_key:
            missing = [a for a in order_attributes if not isinstance(start_key.get(a), str)]
            if missing:
                raise _client_error("ValidationException", f"exclusive start key lacks {missing}", operation)
            cursor = ", ".join(params.bind(start_key[a]) for a in order_attributes)
            where.append(f"({', '.join(order_columns)}) {'>' if forward else '<'} ({cursor})")
        page_size = limit or DEFAULT_PAGE_SIZE
        direction = "ASC" if forward else "DESC"
        sql = (
            f'SELECT t.item::text FROM "{self._schema.sql_name}" AS t'
            + (f" WHERE {' AND '.join(where)}" if where else "")
            + f" ORDER BY {', '.join(f'{c} {direction}' for c in order_columns)}"
            + f" LIMIT {params.bind(page_size + 1)}"
        )
        with self._transaction(operation) as conn:
            rows = conn.execute(sql, params.values).fetchall()
        items: list[dict[str, Any]] = [from_json(row[0]) for row in rows[:page_size]]
        last_key = None
        if len(rows) > page_size:
            last_key = {a: items[-1][a] for a in order_attributes}
        if keys_only:
            items = [{a: item[a] for a in (*self._schema.key_attributes, *order_attributes)} for item in items]
        return PaginatedResult(items=items, last_evaluated_key=last_key)

    def batch_get(self, keys: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Fetch multiple items by key in one statement (order not guaranteed)."""
        if not keys:
            return []
        params = SqlParams()
        source, match = self._keys_source(keys, params, "BatchGetItem")
        sql = f'SELECT t.item::text FROM "{self._schema.sql_name}" AS t JOIN {source} ON {match}'
        with self._transaction("BatchGetItem") as conn:
            return [from_json(row[0]) for row in conn.execute(sql, params.values).fetchall()]

    def _keys_source(self, keys: list[dict[str, Any]], params: SqlParams, operation: str) -> tuple[str, str]:
        """Return an ``unnest`` row source of *keys* and the predicate matching it to ``t``."""
        schema = self._schema
        for key in keys:
            self._key_sql(schema, key, SqlParams(), operation)
        pks = params.bind([k[schema.partition_key] for k in keys], cast="::text[]")
        if not schema.sort_key:
            return f"unnest({pks}) AS k(pk)", "t.pk = k.pk"
        sks = params.bind([k[schema.sort_key] for k in keys], cast="::text[]")
        return f"unnest({pks}, {sks}) AS k(pk, sk)", "t.pk = k.pk AND t.sk = k.sk"

    # ── Writes ──────────────────────────────────────────────────────────────

    def put(
        self,
        item: dict[str, Any],
        *,
        condition: str | ConditionBase | None = None,
        auto_timestamp: bool = True,
    ) -> None:
        """Write an item, optionally guarded by a condition expression.

        Args:
            item: The full item to write.
            condition: Optional condition expression (or boto3 condition) that must hold for the write.
            auto_timestamp: When True, set ``createdAt`` (if absent) and ``updatedAt``.

        Raises:
            ClientError: ``ConditionalCheckFailedException`` when the condition is false.
        """
        if auto_timestamp:
            now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            item.setdefault("createdAt", now)
            item["updatedAt"] = now
        expression, names, values = _normalized_condition(condition, None, None)
        write = _Write(self._schema, {}, expression, names, values)
        with self._transaction("PutItem") as conn:
            try:
                self._put(conn, write, item)
            except _ConditionFailed:
                raise _client_error(
                    "ConditionalCheckFailedException", "The conditional request failed", "PutItem"
                ) from None

    def update(
        self,
        key: dict[str, Any],
        update_fields: dict[str, Any],
        *,
        remove_fields: list[str] | None = None,
        add_to_sets: dict[str, set[str]] | None = None,
        delete_from_sets: dict[str, set[str]] | None = None,
        condition: str | None = None,
        condition_values: dict[str, Any] | None = None,
        condition_names: dict[str, str] | None = None,
        auto_timestamp: bool = True,
        raise_on_error: bool = True,
    ) -> bool:
        """Apply SET/REMOVE/ADD/DELETE updates to an item, optionally under a condition.

        Creates the item when it does not exist, as DynamoDB ``UpdateItem`` does.

        Args:
            key: Primary key attributes identifying the item.
            update_fields: Attribute name → new value pairs to SET.
            remove_fields: Attribute names to REMOVE from the item.
            add_to_sets: String-set attribute name → members to ADD.
            delete_from_sets: String-set attribute name → members to DELETE. A
                set left empty is removed, as DynamoDB stores no empty sets.
            condition: Optional condition expression that must hold for the update.
            condition_values: Placeholder → value bindings for ``condition``.
            condition_names: Alias → attribute-name bindings for ``condition``.
            auto_timestamp: When True, set ``updatedAt`` unless already provided.
            raise_on_error: When True, re-raise ClientError; otherwise return False.

        Returns:
            True on success, False when the update failed and ``raise_on_error`` is False.

        Raises:
            ValueError: If a condition alias/placeholder collides with a generated SET one.
            ClientError: If the update fails and ``raise_on_error`` is True.
        """
        if auto_timestamp and "updatedAt" not in update_fields:
            update_fields = {**update_fields, "updatedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        expression, names, values = _update_expression(
            update_fields, remove_fields, add_to_sets, delete_from_sets, condition_names, condition_values
        )
        try:
            self._update_item(key, expression, names, values, condition, "UpdateItem")
            return True
        except ClientError:
            logger.warning(
                "PG update failed",
                extra={"table": self._table_name, "key_attrs": list(key), "attributes": list(update_fields)},
                exc_info=True,
            )
            if raise_on_error:
                raise
            return False

    def delete(self, key: dict[str, Any]) -> None:
        """Delete a single item by primary key."""
        with self._transaction("DeleteItem") as conn:
            self._delete(conn, _Write(self._schema, key), "DeleteItem")

    def atomic_increment(self, key: dict[str, Any], attribute: str, amount: int = 1) -> int:
        """Atomically increment a numeric attribute and return its new value."""
        item = self._update_item(key, "ADD #attr :inc", {"#attr": attribute}, {":inc": amount}, None, "UpdateItem")
        return int(item[attribute])

    def atomic_add(self, key: dict[str, Any], increments: dict[str, Any]) -> None:
        """Atomically ADD one or more numeric attributes in one statement. No-op if empty."""
        if not increments:
            return
        names = {f"#n{i}": attr for i, attr in enumerate(increments)}
        values = {f":v{i}": delta for i, delta in enumerate(increments.values())}
        expression = "ADD " + ", ".join(f"#n{i} :v{i}" for i in range(len(increments)))
        self._update_item(key, expression, names, values, None, "UpdateItem")

    def batch_delete(self, keys: list[dict[str, Any]]) -> None:
        """Delete multiple items by key in one statement. No-ops when *keys* is empty."""
        if not keys:
            return
        params = SqlParams()
        source, match = self._keys_source(keys, params, "BatchWriteItem")
        sql = f'DELETE FROM "{self._schema.sql_name}" AS t USING {source} WHERE {match}'
        with self._transaction("BatchWriteItem") as conn:
            conn.execute(sql, params.values)

    def transact_write(self, items: list[dict[str, Any]]) -> None:
        """Atomically apply ``Put``/``Update``/``Delete``/``ConditionCheck`` entries in one SQL transaction.

        Each entry names its own ``TableName``. Every condition is evaluated; if any
        fails, the transaction rolls back and ``TransactionCanceledException`` lists
        the per-entry ``CancellationReasons``.
        """
        operation = "TransactWriteItems"
        reasons: list[dict[str, str]] = []
        with self._transaction(operation) as conn:
            for entry in items:
                if len(entry) != 1:
                    raise _client_error("ValidationException", "each transact item needs exactly one action", operation)
                ((action, spec),) = entry.items()
                try:
                    self._transact_one(conn, action, spec, operation)
                    reasons.append({"Code": "None"})
                except _ConditionFailed:
                    reasons.append({"Code": "ConditionalCheckFailed", "Message": "The conditional request failed"})
            if any(r["Code"] != "None" for r in reasons):
                codes = ", ".join(r["Code"] for r in reasons)
                raise _client_error(
                    "TransactionCanceledException",
                    f"Transaction cancelled, please refer cancellation reasons for specific reasons [{codes}]",
                    operation,
                    CancellationReasons=reasons,
                )

    def _transact_one(self, conn: _Connection, action: str, spec: Mapping[str, Any], operation: str) -> None:
        expression, names, values = _normalized_condition(
            spec.get("ConditionExpression"), spec.get("ExpressionAttributeNames"), spec.get("ExpressionAttributeValues")
        )
        write = _Write(resolve_table(spec["TableName"]), dict(spec.get("Key") or {}), expression, names, values)
        if action == "Put":
            self._put(conn, write, dict(spec["Item"]))
        elif action == "Update":
            self._update(conn, write, spec["UpdateExpression"], operation)
        elif action == "Delete":
            self._delete(conn, write, operation)
        elif action == "ConditionCheck":
            self._condition_check(conn, write, operation)
        else:
            raise _client_error("ValidationException", f"unsupported transact action {action!r}", operation)

    def _update_item(
        self,
        key: dict[str, Any],
        expression: str,
        names: dict[str, str],
        values: dict[str, Any],
        condition: str | None,
        operation: str,
    ) -> dict[str, Any]:
        write = _Write(self._schema, key, condition, names, values)
        with self._transaction(operation) as conn:
            try:
                return self._update(conn, write, expression, operation)
            except _ConditionFailed:
                raise _client_error(
                    "ConditionalCheckFailedException", "The conditional request failed", operation
                ) from None

    # Statement builders shared by single writes and transactions. Each raises
    # _ConditionFailed instead of ClientError so transact_write can collect reasons.

    def _conditions(self, write: _Write, params: SqlParams) -> tuple[str, str]:
        """Return the condition against the stored row and against an absent item."""
        if not write.condition:
            return "true", "true"
        stored = translate_condition(
            write.condition, params=params, names=write.names, values=write.values, doc="t.item"
        )
        absent = translate_condition(
            write.condition, params=params, names=write.names, values=write.values, doc=_EMPTY_DOC
        )
        return stored, absent

    def _put(self, conn: _Connection, write: _Write, item: dict[str, Any]) -> None:
        schema = write.schema
        self._key_sql(schema, {a: item.get(a) for a in schema.key_attributes}, SqlParams(), "PutItem")
        params = SqlParams()
        doc = params.bind(to_json(item), cast="::jsonb")
        stored, absent = self._conditions(write, params)
        sql = (
            f'INSERT INTO "{schema.sql_name}" AS t (item) VALUES ({doc}) '
            f"ON CONFLICT {schema.conflict_target} DO UPDATE SET item = EXCLUDED.item WHERE {stored} "
            f"RETURNING (t.xmax = 0), {absent}"
        )
        row = conn.execute(sql, params.values).fetchone()
        if row is None or (row[0] and not row[1]):
            raise _ConditionFailed

    def _update(self, conn: _Connection, write: _Write, expression: str, operation: str) -> dict[str, Any]:
        schema = write.schema
        params = SqlParams()
        self._key_sql(schema, write.key, SqlParams(), operation)
        key_doc = params.bind(to_json(write.key), cast="::jsonb")
        fresh = translate_update(expression, params=params, names=write.names, values=write.values, doc=key_doc)
        updated = translate_update(expression, params=params, names=write.names, values=write.values, doc="t.item")
        stored, absent = self._conditions(write, params)
        sql = (
            f'INSERT INTO "{schema.sql_name}" AS t (item) VALUES (coalesce({fresh}, {key_doc})) '
            f"ON CONFLICT {schema.conflict_target} DO UPDATE SET item = {updated} WHERE {stored} "
            f"RETURNING t.item::text, (t.xmax = 0), {absent}, ({fresh}) IS NOT NULL"
        )
        row = conn.execute(sql, params.values).fetchone()
        if row is None:
            raise _ConditionFailed
        item_text, inserted, absent_ok, fresh_valid = row
        if inserted and not absent_ok:
            raise _ConditionFailed
        if inserted and not fresh_valid:
            raise _client_error("ValidationException", "The update expression is invalid for a new item", operation)
        item: dict[str, Any] = from_json(item_text)
        if any(item.get(a) != write.key[a] for a in schema.key_attributes):
            raise _client_error("ValidationException", "An update expression cannot change key attributes", operation)
        return item

    def _delete(self, conn: _Connection, write: _Write, operation: str) -> None:
        schema = write.schema
        params = SqlParams()
        key_sql = self._key_sql(schema, write.key, params, operation)
        stored, absent = self._conditions(write, params)
        sql = f'DELETE FROM "{schema.sql_name}" AS t WHERE {key_sql} AND {stored} RETURNING 1'
        if conn.execute(sql, params.values).fetchone() is not None or not write.condition:
            return
        check = f'SELECT EXISTS (SELECT 1 FROM "{schema.sql_name}" AS t WHERE {key_sql}), {absent}'
        exists, absent_ok = conn.execute(check, params.values).fetchone()
        if exists or not absent_ok:
            raise _ConditionFailed

    def _condition_check(self, conn: _Connection, write: _Write, operation: str) -> None:
        schema = write.schema
        if not write.condition:
            raise _client_error("ValidationException", "ConditionCheck needs a ConditionExpression", operation)
        params = SqlParams()
        key_sql = self._key_sql(schema, write.key, params, operation)
        stored, absent = self._conditions(write, params)
        sql = f'SELECT coalesce((SELECT {stored} FROM "{schema.sql_name}" AS t WHERE {key_sql} FOR UPDATE), {absent})'
        if not conn.execute(sql, params.values).fetchone()[0]:
            raise _ConditionFailed


def _update_expression(
    update_fields: dict[str, Any],
    remove_fields: list[str] | None,
    add_to_sets: dict[str, set[str]] | None,
    delete_from_sets: dict[str, set[str]] | None,
    condition_names: dict[str, str] | None,
    condition_values: dict[str, Any] | None,
) -> tuple[str, dict[str, str], dict[str, Any]]:
    """Build the same ``UpdateExpression`` and placeholder maps as ``DynamoDBDAO.update``."""
    attr_names: dict[str, str] = {}
    attr_values: dict[str, Any] = {}
    parts: list[str] = []
    for i, (field_name, value) in enumerate(update_fields.items()):
        attr_names[f"#a{i}"] = field_name
        attr_values[f":v{i}"] = value
        parts.append(f"#a{i} = :v{i}")
    clauses = [f"SET {', '.join(parts)}"] if parts else []
    if remove_fields:
        for j, field_name in enumerate(remove_fields):
            attr_names[f"#r{j}"] = field_name
        clauses.append("REMOVE " + ", ".join(f"#r{j}" for j in range(len(remove_fields))))
    for clause, prefix, sets in (("ADD", "s", add_to_sets), ("DELETE", "d", delete_from_sets)):
        if not sets:
            continue
        set_parts = []
        for k, (field_name, members) in enumerate(sets.items()):
            if not members:
                raise ValueError(f"{clause} for '{field_name}' needs at least one member")
            attr_names[f"#{prefix}{k}"] = field_name
            attr_values[f":{prefix}{k}"] = set(members)
            set_parts.append(f"#{prefix}{k} :{prefix}{k}")
        clauses.append(f"{clause} {', '.join(set_parts)}")
    for name, value in (condition_names or {}).items():
        if name in attr_names and attr_names[name] != value:
            raise ValueError(f"condition_names alias '{name}' collides with SET alias")
        attr_names[name] = value
    for name, value in (condition_values or {}).items():
        if name in attr_values and attr_values[name] != value:
            raise ValueError(f"condition_values placeholder '{name}' collides with SET placeholder")
        attr_values[name] = value
    return " ".join(clauses), attr_names, attr_values
