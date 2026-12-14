# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from collections.abc import Iterator
from contextlib import contextmanager
from decimal import Decimal
from typing import Any

import pytest
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import ClientError

pytest.importorskip("psycopg")
from coa_common.dao.base import QueryParams  # noqa: E402
from coa_common.dao.ddb_expr import ExpressionError  # noqa: E402
from coa_common.dao.postgres import TABLE_SCHEMAS, PostgresDAO, resolve_table  # noqa: E402
from psycopg import errors  # noqa: E402

pytestmark = pytest.mark.unit

K1 = "((t.item ->> 'principalKey') COLLATE \"C\")"
K2 = "((t.item ->> 'resourceRoleKey') COLLATE \"C\")"


class FakeCursor:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows
        self.rowcount = len(rows)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class FakeConnection:
    """Records statements and replays one queued result (rows or an exception) per ``execute``."""

    closed = False
    broken = False

    def __init__(self, *results: list[tuple[Any, ...]] | Exception) -> None:
        self.results = list(results)
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.transactions = 0

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self.transactions += 1
        yield

    def execute(self, query: str, params: dict[str, Any] | None = None) -> FakeCursor:
        self.calls.append((query, dict(params or {})))
        result = self.results.pop(0) if self.results else []
        if isinstance(result, Exception):
            raise result
        return FakeCursor(result)


def _dao(table: str, *results: list[tuple[Any, ...]] | Exception) -> tuple[PostgresDAO, FakeConnection]:
    conn = FakeConnection(*results)
    return PostgresDAO(table, connect=lambda: conn), conn


def _code(exc: pytest.ExceptionInfo[ClientError]) -> str:
    return str(exc.value.response["Error"]["Code"])


@pytest.mark.parametrize(
    ("name", "logical"),
    [
        ("roles", "roles"),
        ("coa-dev-roles", "roles"),
        ("coa-dev-resource-role-mappings", "resource_role_mappings"),
        ("coa_source_scan_jobs", "source_scan_jobs"),
        ("acme-prod-sources", "sources"),
        ("session-metadata", "session_metadata"),
        ("coa-dev-metric-import-jobs", "metric_import_jobs"),
    ],
)
def test_resolve_table(name: str, logical: str) -> None:
    assert resolve_table(name) is TABLE_SCHEMAS[logical]


def test_resolve_unknown_table_raises() -> None:
    with pytest.raises(ValueError, match="no PostgreSQL schema"):
        resolve_table("coa-dev-widgets")


def test_get_decodes_and_projects() -> None:
    dao, conn = _dao("roles", [('{"PK": "R#1", "SK": "META", "n": 2, "tags": {"$SS": ["a"]}}',)])
    assert dao.get({"PK": "R#1", "SK": "META"}, projection=["n", "tags", "missing"]) == {
        "n": Decimal(2),
        "tags": {"a"},
    }
    assert conn.calls == [
        ('SELECT t.item::text FROM "coa_roles" AS t WHERE t.pk = %(p0)s AND t.sk = %(p1)s', {"p0": "R#1", "p1": "META"})
    ]
    assert conn.transactions == 1


def test_get_missing_item_and_missing_table() -> None:
    dao, _ = _dao("idempotency", [])
    assert dao.get({"PK": "x"}) is None
    dao, _ = _dao("idempotency", errors.UndefinedTable("no table"))
    assert dao.get({"PK": "x"}) is None
    dao, _ = _dao("idempotency", errors.UndefinedTable("no table"))
    with pytest.raises(ClientError) as exc:
        dao.get({"PK": "x"}, raise_on_missing_table=True)
    assert _code(exc) == "ResourceNotFoundException"


@pytest.mark.parametrize("key", [{"PK": "x"}, {"PK": "x", "SK": 1}, {"PK": "x", "SK": "y", "Z": "z"}])
def test_key_must_match_schema(key: dict[str, Any]) -> None:
    dao, conn = _dao("roles")
    with pytest.raises(ClientError) as exc:
        dao.get(key)
    assert _code(exc) == "ValidationException"
    assert conn.calls == []


def test_put_unconditional_sql() -> None:
    dao, conn = _dao("roles", [(True, True)])
    item = {"PK": "R#1", "SK": "META", "n": 1}
    dao.put(item, auto_timestamp=False)
    assert conn.calls == [
        (
            'INSERT INTO "coa_roles" AS t (item) VALUES (%(p0)s::jsonb) '
            "ON CONFLICT (pk, sk) DO UPDATE SET item = EXCLUDED.item WHERE true "
            "RETURNING (t.xmax = 0), true",
            {"p0": '{"PK":"R#1","SK":"META","n":1}'},
        )
    ]


def test_put_sets_timestamps() -> None:
    dao, _ = _dao("roles", [(True, True)])
    item: dict[str, Any] = {"PK": "R#1", "SK": "META", "createdAt": "then"}
    dao.put(item)
    assert item["createdAt"] == "then" and item["updatedAt"].endswith("Z")


def test_put_condition_is_checked_on_stored_and_absent_item() -> None:
    dao, conn = _dao("idempotency", [(False, False)])
    dao.put({"PK": "k"}, condition="attribute_not_exists(PK)", auto_timestamp=False)
    sql, params = conn.calls[0]
    assert sql == (
        'INSERT INTO "coa_idempotency" AS t (item) VALUES (%(p0)s::jsonb) '
        "ON CONFLICT (pk) DO UPDATE SET item = EXCLUDED.item WHERE ((t.item #> %(p1)s::text[]) IS NULL) "
        "RETURNING (t.xmax = 0), (('{}'::jsonb #> %(p1)s::text[]) IS NULL)"
    )
    assert params == {"p0": '{"PK":"k"}', "p1": ["PK"]}


@pytest.mark.parametrize("row", [[], [(True, False)]], ids=["stored-row-fails", "absent-item-fails"])
def test_put_condition_failure_raises_conditional_check(row: list[tuple[Any, ...]]) -> None:
    dao, _ = _dao("roles", row)
    with pytest.raises(ClientError) as exc:
        dao.put({"PK": "a", "SK": "b"}, condition="attribute_exists(PK)")
    assert _code(exc) == "ConditionalCheckFailedException"


def test_put_accepts_condition_objects() -> None:
    dao, conn = _dao("roles", [(False, True)])
    dao.put({"PK": "a", "SK": "b"}, condition=Attr("active").size().lt(3), auto_timestamp=False)
    assert "char_length" in conn.calls[0][0]


def test_put_rejects_item_without_string_keys() -> None:
    dao, conn = _dao("roles")
    with pytest.raises(ClientError) as exc:
        dao.put({"PK": "a"})
    assert _code(exc) == "ValidationException"
    assert conn.calls == []


def test_update_builds_expression_and_upserts() -> None:
    dao, conn = _dao("roles", [('{"PK": "a", "SK": "b", "s": "X"}', False, True, True)])
    assert dao.update(
        {"PK": "a", "SK": "b"},
        {"s": "X"},
        remove_fields=["old"],
        add_to_sets={"tags": {"t"}},
        condition="#st = :prev",
        condition_names={"#st": "s"},
        condition_values={":prev": "W"},
        auto_timestamp=False,
    )
    sql, params = conn.calls[0]
    assert sql.startswith('INSERT INTO "coa_roles" AS t (item) VALUES (coalesce(jsonb_set(')
    assert "ON CONFLICT (pk, sk) DO UPDATE SET item = " in sql
    assert " WHERE coalesce((t.item #> " in sql
    assert sql.endswith(" IS NOT NULL")
    assert params["p0"] == '{"PK":"a","SK":"b"}'
    assert {"s", "old", "tags"} <= {p[0] for p in params.values() if isinstance(p, list)}


def test_update_condition_failure_and_raise_on_error() -> None:
    dao, _ = _dao("roles", [])
    with pytest.raises(ClientError) as exc:
        dao.update({"PK": "a", "SK": "b"}, {"s": 1}, condition="attribute_exists(PK)")
    assert _code(exc) == "ConditionalCheckFailedException"
    dao, _ = _dao("roles", [('{"PK": "a", "SK": "b"}', True, False, True)])
    assert dao.update({"PK": "a", "SK": "b"}, {"s": 1}, condition="attribute_exists(PK)", raise_on_error=False) is False


def test_update_invalid_for_new_item_is_validation_error() -> None:
    dao, _ = _dao("roles", [('{"PK": "a", "SK": "b"}', True, True, False)])
    with pytest.raises(ClientError) as exc:
        dao.update({"PK": "a", "SK": "b"}, {"s": 1})
    assert _code(exc) == "ValidationException"


def test_update_rejects_key_change() -> None:
    dao, _ = _dao("roles", [('{"PK": "other", "SK": "b"}', False, True, True)])
    with pytest.raises(ClientError) as exc:
        dao.update({"PK": "a", "SK": "b"}, {"PK": "other"})
    assert _code(exc) == "ValidationException"


def test_update_collision_raises_value_error() -> None:
    dao, _ = _dao("roles")
    with pytest.raises(ValueError, match="collides"):
        dao.update({"PK": "a", "SK": "b"}, {"s": 1}, condition_names={"#a0": "other"}, condition="#a0 = :x")


def test_null_item_maps_to_validation_exception() -> None:
    dao, _ = _dao("roles", errors.NotNullViolation("null item"))
    with pytest.raises(ClientError) as exc:
        dao.atomic_increment({"PK": "a", "SK": "b"}, "n")
    assert _code(exc) == "ValidationException"


def test_atomic_increment_returns_new_value() -> None:
    dao, conn = _dao("roles", [('{"PK": "a", "SK": "b", "n": 6}', False, True, True)])
    assert dao.atomic_increment({"PK": "a", "SK": "b"}, "n", 2) == 6
    assert "+ %(p2)s::numeric" in conn.calls[0][0]


def test_atomic_add_no_op_when_empty() -> None:
    dao, conn = _dao("roles")
    dao.atomic_add({"PK": "a", "SK": "b"}, {})
    assert conn.calls == []


def test_delete_sql() -> None:
    dao, conn = _dao("roles", [])
    dao.delete({"PK": "a", "SK": "b"})
    assert conn.calls == [
        (
            'DELETE FROM "coa_roles" AS t WHERE t.pk = %(p0)s AND t.sk = %(p1)s AND true RETURNING 1',
            {"p0": "a", "p1": "b"},
        )
    ]


def test_query_main_table_paginates() -> None:
    rows = [('{"PK": "N", "SK": "S#1"}',), ('{"PK": "N", "SK": "S#2"}',), ('{"PK": "N", "SK": "S#3"}',)]
    dao, conn = _dao("resource-role-mappings", rows)
    page = dao.query(
        QueryParams("PK = :pk AND begins_with(SK, :p)", {":pk": "N", ":p": "S#"}, limit=2, scan_forward=False)
    )
    assert [i["SK"] for i in page.items] == ["S#1", "S#2"]
    assert page.last_evaluated_key == {"PK": "N", "SK": "S#2"}
    assert conn.calls == [
        (
            'SELECT t.item::text FROM "coa_resource_role_mappings" AS t '
            "WHERE (coalesce(t.pk = %(p0)s, false) AND (t.sk LIKE %(p1)s)) "
            "ORDER BY t.pk DESC, t.sk DESC LIMIT %(p2)s",
            {"p0": "N", "p1": "S#%", "p2": 3},
        )
    ]


def test_query_index_uses_expression_keys_and_seek() -> None:
    dao, conn = _dao(
        "resource-role-mappings", [('{"PK": "a", "SK": "b", "principalKey": "u", "resourceRoleKey": "r"}',)]
    )
    start = {"principalKey": "u", "resourceRoleKey": "q", "PK": "a0", "SK": "b0"}
    page = dao.query(
        QueryParams(
            "principalKey = :pk AND begins_with(resourceRoleKey, :ns)",
            {":pk": "u", ":ns": "NS#"},
            index_name="PrincipalIndex",
            exclusive_start_key=start,
        )
    )
    assert page.last_evaluated_key is None
    assert conn.calls[0] == (
        'SELECT t.item::text FROM "coa_resource_role_mappings" AS t '
        f"WHERE (coalesce({K1} = %(p0)s, false) AND ({K2} LIKE %(p1)s)) AND {K1} IS NOT NULL AND {K2} IS NOT NULL "
        f"AND ({K1}, {K2}, t.pk, t.sk) > (%(p2)s, %(p3)s, %(p4)s, %(p5)s) "
        f"ORDER BY {K1} ASC, {K2} ASC, t.pk ASC, t.sk ASC LIMIT %(p6)s",
        {"p0": "u", "p1": "NS#%", "p2": "u", "p3": "q", "p4": "a0", "p5": "b0", "p6": 1001},
    )


def test_query_keys_only_index_projects_keys() -> None:
    dao, _ = _dao("sources", [('{"PK": "N", "SK": "S", "namespaceId": "n", "name": "x", "big": 1}',)])
    page = dao.query(
        QueryParams("namespaceId = :ns AND #n = :name", {":ns": "n", ":name": "x"}, {"#n": "name"}, "ByName")
    )
    assert page.items == [{"PK": "N", "SK": "S", "namespaceId": "n", "name": "x"}]


def test_query_unknown_index_and_bad_cursor() -> None:
    dao, _ = _dao("sources")
    with pytest.raises(ClientError):
        dao.query(QueryParams("namespaceId = :ns", {":ns": "n"}, index_name="Nope"))
    with pytest.raises(ClientError):
        dao.query(QueryParams("PK = :pk", {":pk": "n"}, exclusive_start_key={"PK": "n"}))


def test_query_unsupported_expression_raises() -> None:
    dao, conn = _dao("sources")
    with pytest.raises(ExpressionError):
        dao.query(QueryParams("PK = :pk AND SK BETWEEN :a AND :b", {":pk": "n", ":a": "a", ":b": "b"}))
    assert conn.calls == []


def test_scan_with_filter() -> None:
    dao, conn = _dao("roles", [])
    dao.scan(filter_expression="SK = :sk", expression_values={":sk": "META"}, limit=10)
    assert conn.calls == [
        (
            'SELECT t.item::text FROM "coa_roles" AS t WHERE coalesce(t.sk = %(p0)s, false) '
            "ORDER BY t.pk ASC, t.sk ASC LIMIT %(p1)s",
            {"p0": "META", "p1": 11},
        )
    ]


def test_batch_get_and_delete() -> None:
    dao, conn = _dao("roles", [('{"PK": "a", "SK": "b"}',)], [])
    keys = [{"PK": "a", "SK": "b"}, {"PK": "c", "SK": "d"}]
    assert dao.batch_get(keys) == [{"PK": "a", "SK": "b"}]
    dao.batch_delete(keys)
    assert conn.calls == [
        (
            'SELECT t.item::text FROM "coa_roles" AS t JOIN unnest(%(p0)s::text[], %(p1)s::text[]) AS k(pk, sk) '
            "ON t.pk = k.pk AND t.sk = k.sk",
            {"p0": ["a", "c"], "p1": ["b", "d"]},
        ),
        (
            'DELETE FROM "coa_roles" AS t USING unnest(%(p0)s::text[], %(p1)s::text[]) AS k(pk, sk) '
            "WHERE t.pk = k.pk AND t.sk = k.sk",
            {"p0": ["a", "c"], "p1": ["b", "d"]},
        ),
    ]


def test_batch_ops_no_op_on_empty_keys() -> None:
    dao, conn = _dao("idempotency")
    assert dao.batch_get([]) == []
    dao.batch_delete([])
    assert conn.calls == []


def test_transact_write_runs_in_one_transaction() -> None:
    dao, conn = _dao(
        "sources", [(True, True)], [('{"PK": "a", "SK": "b", "n": 1}', False, True, True)], [(1,)], [(True,)]
    )
    dao.transact_write(
        [
            {"Put": {"TableName": "coa-dev-roles", "Item": {"PK": "r", "SK": "s"}}},
            {
                "Update": {
                    "TableName": "coa-dev-sources",
                    "Key": {"PK": "a", "SK": "b"},
                    "UpdateExpression": "ADD n :one",
                    "ExpressionAttributeValues": {":one": 1},
                }
            },
            {"Delete": {"TableName": "coa-dev-sources", "Key": {"PK": "c", "SK": "d"}}},
            {
                "ConditionCheck": {
                    "TableName": "coa-dev-namespaces",
                    "Key": {"PK": "NS#1", "SK": "META"},
                    "ConditionExpression": "#s = :active",
                    "ExpressionAttributeNames": {"#s": "status"},
                    "ExpressionAttributeValues": {":active": "ACTIVE"},
                }
            },
        ]
    )
    assert conn.transactions == 1
    tables = [call[0].split('"')[1] for call in conn.calls]
    assert tables == ["coa_roles", "coa_sources", "coa_sources", "coa_namespaces"]
    assert conn.calls[3][0].startswith("SELECT coalesce((SELECT coalesce((t.item #> %(p2)s::text[]) = %(p3)s::jsonb")
    assert "FOR UPDATE)" in conn.calls[3][0]


def test_transact_write_cancellation_reasons() -> None:
    dao, conn = _dao("sources", [(True, True)], [], [(True, True)])
    with pytest.raises(ClientError) as exc:
        dao.transact_write(
            [
                {"Put": {"TableName": "sources", "Item": {"PK": "a", "SK": "b"}}},
                {
                    "Delete": {
                        "TableName": "sources",
                        "Key": {"PK": "c", "SK": "d"},
                        "ConditionExpression": "namespaceId = :ns",
                        "ExpressionAttributeValues": {":ns": "n"},
                    }
                },
            ]
        )
    assert _code(exc) == "TransactionCanceledException"
    assert exc.value.response["CancellationReasons"] == [  # type: ignore[typeddict-item]
        {"Code": "None"},
        {"Code": "ConditionalCheckFailed", "Message": "The conditional request failed"},
    ]
    assert conn.calls[2][0].startswith('SELECT EXISTS (SELECT 1 FROM "coa_sources" AS t WHERE t.pk = %(p0)s')


def test_conditional_delete_of_absent_item_passes_when_condition_allows() -> None:
    dao, _ = _dao("sources", [], [(False, True)])
    dao.transact_write(
        [
            {
                "Delete": {
                    "TableName": "sources",
                    "Key": {"PK": "c", "SK": "d"},
                    "ConditionExpression": "attribute_not_exists(x) OR x = :v",
                    "ExpressionAttributeValues": {":v": 1},
                }
            }
        ]
    )


def test_connection_is_reused_per_thread() -> None:
    opened: list[FakeConnection] = []

    def connect() -> FakeConnection:
        opened.append(FakeConnection())
        return opened[-1]

    dao = PostgresDAO("roles", connect=connect)
    dao.get({"PK": "a", "SK": "b"})
    dao.get({"PK": "a", "SK": "b"})
    assert len(opened) == 1
    opened[0].broken = True
    dao.get({"PK": "a", "SK": "b"})
    assert len(opened) == 2


def test_missing_dsn_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("COA_PG_DSN", raising=False)
    with pytest.raises(RuntimeError, match="COA_PG_DSN"):
        PostgresDAO("roles").get({"PK": "a", "SK": "b"})
