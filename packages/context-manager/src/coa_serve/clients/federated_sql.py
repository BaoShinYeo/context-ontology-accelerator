# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Statement safety shared by the Trino-dialect federation executors.

Athena (AWS) and Trino (on-prem) run the same engine dialect against catalogs
registered per source, so they share one boundary in front of submission:

- sqlglot parse in the Trino dialect, then the serve SQL firewall;
- LIMIT injection on the outer query and the Ontop alias repair, re-checked when
  the render changed the text;
- the namespace scope check on qualified references, fail-closed on an
  unavailable source inventory;
- admission of the one queryable source an unqualified statement runs against.

Each function raises the caller's engine error type so callers keep their
existing error contract.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import sqlglot
import structlog
from coa_common.constants import GRAPH_BACKED_SUB_TYPES, is_source_leaving

from ..tier2.sql_firewall import NamespaceSQLScopeError, SQLFirewall
from ..tier2.table_qualifier import is_fully_catalog_qualified_ast
from .sources_registry import SourcesRegistry, source_id_of

logger = structlog.get_logger(__name__)

MAX_TIMEOUT_SECONDS = 300

firewall = SQLFirewall()


def validate_timeout(timeout_seconds: object) -> None:
    """Refuse a timeout outside 1-300 seconds."""
    if not isinstance(timeout_seconds, int) or timeout_seconds <= 0 or timeout_seconds > MAX_TIMEOUT_SECONDS:
        raise ValueError(f"timeout_seconds must be 1-{MAX_TIMEOUT_SECONDS}, got {timeout_seconds}")


def try_parse(sql: str) -> sqlglot.exp.Expression | None:
    """Parse ``sql`` for the Trino dialect, or None when it will not parse."""
    try:
        return sqlglot.parse_one(sql, dialect="trino")
    except Exception:
        return None


def is_fully_qualified(parsed: sqlglot.exp.Expression | None) -> bool:
    """Whether every table reference carries its own catalog (unparseable SQL is not)."""
    return parsed is not None and is_fully_catalog_qualified_ast(parsed)


def append_limit(sql: str, max_rows: int) -> str:
    """Textual-append fallback for :func:`inject_limit`.

    The LIMIT goes on its OWN line: LLM-generated SQL frequently ends with a
    ``-- comment`` line (e.g. a stated assumption), and a same-line append
    would land inside that comment — silently removing the scan cap while the
    query still executes.
    """
    return f"{sql.rstrip().rstrip(';')}\nLIMIT {int(max_rows)}"


def inject_limit(sql: str, max_rows: int, parsed: sqlglot.exp.Expression | None = None) -> str:
    """Inject/cap the OUTER-query LIMIT for the Trino dialect.

    Operates ONLY on the top-level SELECT's own LIMIT (``parsed.args["limit"]``)
    — NEVER a descendant/subquery LIMIT. Mutating an inner LIMIT would change
    results (e.g. capping ``(SELECT * FROM t LIMIT 2000)`` feeding a COUNT),
    and a small inner LIMIT must not be mistaken for an outer cap.

    - Outer query has no LIMIT → append ``LIMIT {max_rows}``.
    - Outer integer LIMIT > max_rows → lower it to the cap.
    - Outer non-integer LIMIT (param/expr) → replace with the cap.
    - Outer integer LIMIT ≤ max_rows → unchanged.
    Falls back to a textual append if parsing fails or the parsed root is
    not a simple SELECT we can reason about (never raises).

    Args:
        sql: Statement to cap.
        max_rows: Row cap for the outer LIMIT.
        parsed: Pre-parsed AST for ``sql``, when the caller already has one.
            Mutated in place, as the internally-parsed tree would be.
    """
    if parsed is None:
        parsed = try_parse(sql)
    if parsed is None:
        return append_limit(sql, max_rows)

    # Set-ops (UNION/EXCEPT) and non-Select roots don't carry an outer
    # .args["limit"] we can safely edit → textual append.
    if not isinstance(parsed, sqlglot.exp.Select):
        return append_limit(sql, max_rows)

    limit_node = parsed.args.get("limit")
    if limit_node is None:
        return append_limit(sql, max_rows)

    existing = limit_node.expression
    non_integer = not existing or not getattr(existing, "is_int", False)
    if non_integer or int(existing.this) > max_rows:
        limit_node.set("expression", sqlglot.exp.Literal.number(max_rows))
    else:
        return sql

    try:
        return parsed.sql(dialect="trino")
    except Exception:
        return append_limit(sql, max_rows)


def disambiguate_table_aliases(sql: str) -> str:
    """Rename table aliases that collide with a projection alias.

    Ontop emits two independent alias families into one query: ``V1``, ``V2``
    for tables and ``v0``, ``v1`` for computed projections. When the numbers
    meet — a table aliased ``V1`` alongside a projection aliased ``v1`` —
    Trino fails the query with::

        TYPE_MISMATCH: Expression V1 is not of type ROW

    because ``ORDER BY`` resolves output aliases *before* FROM-clause aliases,
    so ``V1."total_amount"`` is read as dereferencing the ``v1`` output column
    (a scalar) rather than the table.

    Quoting cannot fix this. Trino folds identifiers to lower case whether or
    not they are quoted, so ``"V1"`` and ``"v1"`` stay the same name. Renaming
    the table alias is the repair that holds, and it is invisible outside the
    query because the alias is local to it. A no-op when nothing collides.
    """
    try:
        parsed = sqlglot.parse_one(sql, dialect="trino")
    except Exception:
        return sql

    from sqlglot.optimizer.scope import traverse_scope

    changed = False
    for scope in traverse_scope(parsed):
        changed = _rename_scope_alias_collisions(scope) or changed

    if not changed:
        return sql

    try:
        return parsed.sql(dialect="trino")
    except Exception:
        return sql


def _rename_scope_alias_collisions(scope: Any) -> bool:
    """Rename colliding table aliases and their qualifiers in one SELECT scope."""
    select = scope.expression
    if not isinstance(select, sqlglot.exp.Select):
        return False
    projection_aliases = {alias.lower() for projection in select.expressions if (alias := projection.alias_or_name)}
    tables = [table for table in scope.tables if table.alias]
    colliding = [table for table in tables if table.alias.lower() in projection_aliases]
    if not colliding:
        return False
    taken = {table.alias.lower() for table in tables} | projection_aliases
    renamed: dict[str, str] = {}
    for table in colliding:
        old = table.alias
        candidate = f"{old}_t"
        suffix = 0
        while candidate.lower() in taken:
            suffix += 1
            candidate = f"{old}_t{suffix}"
        taken.add(candidate.lower())
        renamed[old.lower()] = candidate
        table.set("alias", sqlglot.exp.TableAlias(this=sqlglot.exp.to_identifier(candidate)))
    for column in scope.columns:
        qualifier = column.args.get("table")
        if qualifier is not None and (new_name := renamed.get(qualifier.name.lower())):
            column.set("table", sqlglot.exp.to_identifier(new_name))
    return True


def prepare_sql(sql: str, max_rows: int) -> str:
    """Return the exact statement the engine will receive.

    Idempotent, so a statement prepared before final authorization is submitted
    byte-for-byte when an executor applies this same boundary again.
    """
    limited = inject_limit(sql, max_rows, try_parse(sql))
    return disambiguate_table_aliases(limited)


def validate_and_prepare(sql: str, max_rows: int, prepare: Callable[[str, int], str] = prepare_sql) -> str:
    """Firewall ``sql``, prepare it, and re-check the prepared text when the render changed it."""
    firewall.validate(sql)
    prepared = prepare(sql, max_rows)
    if prepared != sql:
        # The limit and alias steps re-render the statement, and a render can write a
        # string argument back as SQL; check the exact text the engine receives.
        firewall.validate(prepared)
        # The caller's grant was decided on ``sql``: the render may not read more.
        firewall.require_render_within_checked_references(sql, prepared, rendered_dialect="trino")
    return prepared


async def authorize_qualified_references(
    sources: SourcesRegistry,
    sql: str,
    namespace: str,
    default_catalog: str,
    *,
    error: type[Exception],
) -> None:
    """Deny qualified references outside ``namespace`` before the engine sees SQL.

    Bare-table SQL remains on the resolved namespace context and avoids an
    extra source lookup. Any dot-qualified table can override that context, and
    a table function (a pass-through query) names its catalog where no table
    qualifier shows it, so both are fail-closed on an unavailable source
    inventory and the scope check refuses the table function.
    """
    if not firewall.requires_namespace_scope_check(sql):
        return

    scope = await sources.sql_namespace_scope(namespace, fresh=True)
    if scope is None:
        raise error("Unable to verify SQL references for the requested namespace")
    try:
        firewall.validate_namespace_sql_scope(
            sql,
            native_databases=scope.native_databases,
            federated_catalog_schemas=scope.federated_catalog_schemas,
            default_catalog=default_catalog,
        )
    except NamespaceSQLScopeError as exc:
        logger.warning(
            "namespace_scope_denied",
            namespace=namespace,
            reason=str(exc),
            default_catalog=default_catalog,
            native_databases=sorted(scope.native_databases),
            federated_catalog_schemas=sorted(f"{c}.{d}" for c, d in scope.federated_catalog_schemas),
        )
        raise error("Access denied: SQL reference is outside the requested namespace") from exc


async def resolve_query_source(
    sources: SourcesRegistry,
    namespace: str,
    data_source_id: str,
    *,
    error: type[Exception],
) -> dict[str, Any]:
    """Return one queryable source whose namespace context is established."""
    if not sources.available:
        logger.warning("source_inventory_unavailable", namespace=namespace)
        raise error("source inventory is unavailable")

    items = await sources.admission_source_inventory(namespace)
    if items is None:
        logger.warning("source_inventory_incomplete", namespace=namespace)
        raise error("source inventory is unavailable or incomplete")
    database_sources = [
        item
        for item in items
        if item.get("sourceType") == "DATABASE" and item.get("sourceSubType") not in GRAPH_BACKED_SUB_TYPES
    ]

    if not data_source_id or data_source_id == "default":
        # No explicit routing id: pin the SOLE database source, and with two or
        # more refuse rather than let the first-seen one answer for same-named
        # tables of another source. Fully-qualified SQL never reaches here.
        db_count = len(database_sources)
        if db_count >= 2:
            logger.warning(
                "ambiguous_database_source_no_id",
                namespace=namespace,
                database_source_count=db_count,
            )
            raise error(
                f"ambiguous source: the namespace has {db_count} DATABASE sources and no "
                "data_source_id was resolved for an unqualified statement. Qualify each table as "
                '"catalog"."schema"."table" or pass an explicit data_source_id so it does not run '
                "against the wrong source."
            )
        source = database_sources[0] if database_sources else {}
    else:
        # Resolve from the same complete namespace inventory used to prove
        # uniqueness. A point read alone cannot prove that the namespace
        # inventory was complete rather than truncated.
        source = next((item for item in database_sources if source_id_of(item) == data_source_id), {})

    if not source:
        logger.warning("query_source_not_found", namespace=namespace, source_id=data_source_id)
        raise error("requested source was not found")

    source_id = source_id_of(source)
    if source_id:
        source = await sources.admission_source(namespace, source_id)
        if not source or source_id_of(source) != source_id:
            logger.warning("query_source_refresh_failed", namespace=namespace, source_id=source_id)
            raise error("requested source was not found")

    if source.get("queryable") is not True or is_source_leaving(source):
        logger.warning(
            "source_not_queryable",
            namespace=namespace,
            source_id=data_source_id,
            status=source.get("status"),
        )
        raise error("source is not queryable")

    return source
