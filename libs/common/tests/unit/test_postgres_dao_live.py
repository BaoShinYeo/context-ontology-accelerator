# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgresDAO against a real database loaded with deploy/sql/001_coa_schema.sql.

Skipped unless ``COA_PG_TEST_DSN`` points at a disposable database; the tests
truncate the tables they touch.
"""

import os
from decimal import Decimal
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

psycopg = pytest.importorskip("psycopg")

from coa_common.dao.base import QueryParams  # noqa: E402
from coa_common.dao.postgres import TABLE_SCHEMAS, PostgresDAO  # noqa: E402

DSN = os.environ.get("COA_PG_TEST_DSN")
pytestmark = [pytest.mark.integ, pytest.mark.skipif(not DSN, reason="COA_PG_TEST_DSN is not set")]
SCHEMA = Path(__file__).resolve().parents[4] / "deploy" / "sql" / "001_coa_schema.sql"


@pytest.fixture(scope="module", autouse=True)
def _schema() -> None:
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(SCHEMA.read_text())


@pytest.fixture(autouse=True)
def _clean() -> None:
    tables = ", ".join(s.sql_name for s in TABLE_SCHEMAS.values())
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(f"TRUNCATE {tables}, coa_cache_invalidation_outbox")


def _code(exc: pytest.ExceptionInfo[ClientError]) -> str:
    return str(exc.value.response["Error"]["Code"])


def test_conditional_put_and_types_round_trip() -> None:
    dao = PostgresDAO("coa-dev-idempotency", dsn=DSN)
    item = {"PK": "k", "n": Decimal("1.5"), "tags": {"a", "b"}, "ttl": 1}
    dao.put(dict(item), condition="attribute_not_exists(PK)", auto_timestamp=False)
    with pytest.raises(ClientError) as exc:
        dao.put(dict(item), condition="attribute_not_exists(PK)", auto_timestamp=False)
    assert _code(exc) == "ConditionalCheckFailedException"
    with pytest.raises(ClientError):
        dao.put({"PK": "new"}, condition="attribute_exists(PK)", auto_timestamp=False)
    assert dao.get({"PK": "new"}) is None
    assert dao.get({"PK": "k"}) == {"PK": "k", "n": Decimal("1.5"), "tags": {"a", "b"}, "ttl": Decimal(1)}


def test_update_upserts_and_applies_every_clause() -> None:
    dao = PostgresDAO("roles", dsn=DSN)
    key = {"PK": "R#1", "SK": "META"}
    assert dao.update(key, {"s": "A", "old": 1}, add_to_sets={"g": {"x", "y"}}, auto_timestamp=False)
    dao.update(
        key,
        {"s": "B"},
        remove_fields=["old"],
        delete_from_sets={"g": {"x"}},
        condition="#s = :prev",
        condition_names={"#s": "s"},
        condition_values={":prev": "A"},
        auto_timestamp=False,
    )
    assert dao.get(key) == {"PK": "R#1", "SK": "META", "s": "B", "g": {"y"}}
    with pytest.raises(ClientError) as exc:
        dao.update(
            key, {"s": "C"}, condition="#s = :prev", condition_names={"#s": "s"}, condition_values={":prev": "A"}
        )
    assert _code(exc) == "ConditionalCheckFailedException"
    assert dao.atomic_increment(key, "count", 5) == 5
    assert dao.atomic_increment(key, "count", -2) == 3
    dao.update(key, {}, delete_from_sets={"g": {"y"}}, auto_timestamp=False)
    assert "g" not in (dao.get(key) or {})


def test_invalid_update_is_validation_error_and_leaves_item() -> None:
    dao = PostgresDAO("roles", dsn=DSN)
    key = {"PK": "R#1", "SK": "META"}
    dao.put({**key, "s": "text"}, auto_timestamp=False)
    with pytest.raises(ClientError) as exc:
        dao.atomic_increment(key, "s")
    assert _code(exc) == "ValidationException"
    assert dao.get_attribute(key, "s") == "text"


def test_gsi_query_orders_by_bytes_and_paginates() -> None:
    dao = PostgresDAO("resource-role-mappings", dsn=DSN)
    for i, suffix in enumerate(["b", "B", "a", "_"]):
        dao.put(
            {"PK": f"M#{i}", "SK": "S", "principalKey": "U#1", "resourceRoleKey": f"NS#{suffix}"},
            auto_timestamp=False,
        )
    dao.put({"PK": "M#9", "SK": "S", "principalKey": "U#1"}, auto_timestamp=False)
    params = QueryParams(
        "principalKey = :pk AND begins_with(resourceRoleKey, :ns)",
        {":pk": "U#1", ":ns": "NS#"},
        index_name="PrincipalIndex",
        limit=3,
    )
    first = dao.query(params)
    assert [i["resourceRoleKey"] for i in first.items] == ["NS#B", "NS#_", "NS#a"]
    assert first.last_evaluated_key is not None
    assert [i["resourceRoleKey"] for i in dao.query_all(params)] == ["NS#B", "NS#_", "NS#a", "NS#b"]
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("SET enable_seqscan = off")
        plan = "\n".join(
            r[0]
            for r in conn.execute(
                "EXPLAIN SELECT t.item FROM coa_resource_role_mappings AS t "
                "WHERE ((t.item ->> 'principalKey') COLLATE \"C\") = 'U#1' "
                "AND ((t.item ->> 'resourceRoleKey') COLLATE \"C\") LIKE 'NS#%'"
            )
        )
    assert "coa_resource_role_mappings_principal_index" in plan


def test_scan_filter_and_batch_operations() -> None:
    dao = PostgresDAO("sources", dsn=DSN)
    keys = [{"PK": "NS#1", "SK": f"SRC#{i}"} for i in range(5)]
    for i, key in enumerate(keys):
        dao.put({**key, "n": i, "domain_tags": ["even" if i % 2 == 0 else "odd"]}, auto_timestamp=False)
    page = dao.scan(
        filter_expression="contains(domain_tags, :t) AND n >= :min", expression_values={":t": "even", ":min": 1}
    )
    assert [i["n"] for i in page.items] == [2, 4]
    assert len(dao.batch_get(keys[:3] + [{"PK": "x", "SK": "y"}])) == 3
    dao.batch_delete(keys[:4])
    assert [i["SK"] for i in dao.scan().items] == ["SRC#4"]


def test_transact_write_is_atomic() -> None:
    sources = PostgresDAO("sources", dsn=DSN)
    sources.put({"PK": "NS#1", "SK": "SRC#1", "status": "ACTIVE"}, auto_timestamp=False)
    put_new = {"Put": {"TableName": "coa-dev-roles", "Item": {"PK": "R#1", "SK": "META"}}}
    guarded = {
        "Update": {
            "TableName": "coa-dev-sources",
            "Key": {"PK": "NS#1", "SK": "SRC#1"},
            "UpdateExpression": "SET #s = :next",
            "ConditionExpression": "#s = :expected",
            "ExpressionAttributeNames": {"#s": "status"},
            "ExpressionAttributeValues": {":next": "DELETING", ":expected": "STOPPED"},
        }
    }
    with pytest.raises(ClientError) as exc:
        sources.transact_write([put_new, guarded])
    assert _code(exc) == "TransactionCanceledException"
    assert [r["Code"] for r in exc.value.response["CancellationReasons"]] == ["None", "ConditionalCheckFailed"]  # type: ignore[typeddict-item]
    assert PostgresDAO("roles", dsn=DSN).get({"PK": "R#1", "SK": "META"}) is None
    guarded["Update"]["ExpressionAttributeValues"][":expected"] = "ACTIVE"  # type: ignore[index]
    check = {
        "ConditionCheck": {
            "TableName": "roles",
            "Key": {"PK": "R#2", "SK": "META"},
            "ConditionExpression": "attribute_not_exists(PK)",
        }
    }
    delete = {
        "Delete": {
            "TableName": "roles",
            "Key": {"PK": "R#3", "SK": "META"},
            "ConditionExpression": "attribute_not_exists(PK) OR #s = :x",
            "ExpressionAttributeNames": {"#s": "s"},
            "ExpressionAttributeValues": {":x": 1},
        }
    }
    sources.transact_write([put_new, guarded, check, delete])
    assert sources.get_attribute({"PK": "NS#1", "SK": "SRC#1"}, "status") == "DELETING"


def test_role_changes_notify_and_fill_the_outbox() -> None:
    with psycopg.connect(DSN, autocommit=True) as listener:
        listener.execute("LISTEN coa_cache_invalidation")
        roles = PostgresDAO("roles", dsn=DSN)
        roles.put({"PK": "R#1", "SK": "META"}, auto_timestamp=False)
        roles.put({"PK": "R#1", "SK": "META"}, auto_timestamp=False)
        roles.delete({"PK": "R#1", "SK": "META"})
        notifies = list(listener.notifies(timeout=2, stop_after=2))
        rows = listener.execute("SELECT operation FROM coa_cache_invalidation_outbox ORDER BY id").fetchall()
    assert [r[0] for r in rows] == ["INSERT", "DELETE"]
    assert len(notifies) == 2 and '"table" : "coa_roles"' in notifies[0].payload


def test_reaper_deletes_expired_items() -> None:
    dao = PostgresDAO("idempotency", dsn=DSN)
    dao.put({"PK": "old", "ttl": 1}, auto_timestamp=False)
    dao.put({"PK": "new", "ttl": 32503680000}, auto_timestamp=False)
    dao.put({"PK": "none"}, auto_timestamp=False)
    with psycopg.connect(DSN, autocommit=True) as conn:
        assert conn.execute("SELECT coa_reap_expired()").fetchone()[0] == 1
    assert dao.get({"PK": "old"}) is None and dao.get({"PK": "new"}) and dao.get({"PK": "none"})
