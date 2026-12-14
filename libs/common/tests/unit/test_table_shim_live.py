# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The boto3 Table look-alike against a real database loaded with deploy/sql/001_coa_schema.sql.

Skipped unless ``COA_PG_TEST_DSN`` points at a disposable database; the tests
truncate the tables they touch.
"""

import os
from pathlib import Path

import pytest
from boto3.dynamodb.conditions import Attr, Key
from botocore.exceptions import ClientError

psycopg = pytest.importorskip("psycopg")

from coa_common.dao.table_shim import PostgresTable, onprem_dynamodb_resource  # noqa: E402

DSN = os.environ.get("COA_PG_TEST_DSN")
pytestmark = [pytest.mark.integ, pytest.mark.skipif(not DSN, reason="COA_PG_TEST_DSN is not set")]
SCHEMA = Path(__file__).resolve().parents[4] / "deploy" / "sql" / "001_coa_schema.sql"


@pytest.fixture(autouse=True)
def _db(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COA_PG_DSN", DSN or "")
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(SCHEMA.read_text())
        conn.execute("TRUNCATE coa_sources, coa_namespaces")


def _code(exc: pytest.ExceptionInfo[ClientError]) -> str:
    return str(exc.value.response["Error"]["Code"])


def test_resource_returns_postgres_tables_on_onprem() -> None:
    assert isinstance(onprem_dynamodb_resource().Table("coa-dev-sources"), PostgresTable)


def test_put_get_update_delete_with_conditions() -> None:
    table = PostgresTable("coa-dev-sources")
    item = {"PK": "NS#a", "SK": "SRC#1", "namespaceId": "a", "createdAt": "1", "name": "one", "status": "NEW"}
    table.put_item(Item=item, ConditionExpression=Attr("PK").not_exists())
    with pytest.raises(ClientError) as exc:
        table.put_item(Item=item, ConditionExpression="attribute_not_exists(PK)")
    assert _code(exc) == "ConditionalCheckFailedException"

    got = table.get_item(
        Key={"PK": "NS#a", "SK": "SRC#1"}, ProjectionExpression="#n", ExpressionAttributeNames={"#n": "name"}
    )
    assert got == {"Item": {"name": "one"}}
    assert table.get_item(Key={"PK": "NS#a", "SK": "missing"}) == {}

    updated = table.update_item(
        Key={"PK": "NS#a", "SK": "SRC#1"},
        UpdateExpression="SET #s = :s",
        ConditionExpression=Attr("status").eq("NEW"),
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":s": "DONE"},
        ReturnValues="ALL_NEW",
    )
    assert updated["Attributes"]["status"] == "DONE"
    with pytest.raises(ClientError) as exc:
        table.delete_item(Key={"PK": "NS#a", "SK": "SRC#1"}, ConditionExpression=Attr("status").eq("NEW"))
    assert _code(exc) == "ConditionalCheckFailedException"
    table.delete_item(Key={"PK": "NS#a", "SK": "SRC#1"}, ConditionExpression=Attr("status").eq("DONE"))
    assert table.get_item(Key={"PK": "NS#a", "SK": "SRC#1"}) == {}


def test_query_with_index_filter_pagination_and_count() -> None:
    table = PostgresTable("coa-dev-sources")
    with table.batch_writer() as batch:
        for i in range(5):
            batch.put_item(
                Item={
                    "PK": "NS#a",
                    "SK": f"SRC#{i}",
                    "namespaceId": "a",
                    "createdAt": str(i),
                    "kind": "db" if i % 2 else "doc",
                }
            )
    page = table.query(KeyConditionExpression=Key("PK").eq("NS#a"), FilterExpression=Attr("kind").eq("db"))
    assert [i["SK"] for i in page["Items"]] == ["SRC#1", "SRC#3"]

    first = table.query(IndexName="ByNamespace", KeyConditionExpression=Key("namespaceId").eq("a"), Limit=2)
    assert len(first["Items"]) == 2 and "LastEvaluatedKey" in first
    rest = table.query(
        IndexName="ByNamespace",
        KeyConditionExpression="namespaceId = :ns",
        ExpressionAttributeValues={":ns": "a"},
        ExclusiveStartKey=first["LastEvaluatedKey"],
    )
    assert len(rest["Items"]) == 3
    assert table.query(KeyConditionExpression=Key("PK").eq("NS#a"), Select="COUNT")["Count"] == 5
    assert len(table.scan(FilterExpression=Attr("kind").eq("doc"))["Items"]) == 3
