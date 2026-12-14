# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import re
from pathlib import Path

import pytest
from coa_common.dao.postgres import TABLE_SCHEMAS, TableSchema, _text_key

pytestmark = pytest.mark.unit

SQL = (Path(__file__).resolve().parents[4] / "deploy" / "sql" / "001_coa_schema.sql").read_text()


def _table_block(sql_name: str) -> str:
    match = re.search(rf"CREATE TABLE IF NOT EXISTS {sql_name} \((.*?)\n\);", SQL, re.S)
    assert match, f"{sql_name} is not created"
    return match.group(1)


@pytest.mark.parametrize("schema", TABLE_SCHEMAS.values(), ids=lambda s: s.sql_name)
def test_table_keys_and_ttl_match_dao_schema(schema: TableSchema) -> None:
    block = _table_block(schema.sql_name)
    assert f"GENERATED ALWAYS AS (item ->> '{schema.partition_key}') STORED NOT NULL" in block
    if schema.sort_key:
        assert f"GENERATED ALWAYS AS (item ->> '{schema.sort_key}') STORED NOT NULL" in block
        assert "PRIMARY KEY (pk, sk)" in block
    else:
        assert "PRIMARY KEY (pk)" in block
    assert ("item -> 'ttl'" in block) == (schema.ttl_attribute == "ttl")


@pytest.mark.parametrize(
    ("schema", "index"),
    [(s, i) for s in TABLE_SCHEMAS.values() for i in s.indexes.values()],
    ids=lambda v: getattr(v, "sql_name", None) or getattr(v, "partition_key", ""),
)
def test_every_gsi_has_a_matching_expression_index(schema: TableSchema, index: object) -> None:
    keys = [k for k in (index.partition_key, index.sort_key) if k]  # type: ignore[attr-defined]
    expressions = ", ".join(_text_key(k).replace("t.item", "item") for k in keys)
    assert re.search(rf"ON {schema.sql_name}\s*\({re.escape(expressions)}\);", SQL), expressions


def test_reaper_covers_exactly_the_ttl_tables() -> None:
    match = re.search(r"FOREACH table_name IN ARRAY ARRAY\[(.*?)\]", SQL)
    assert match
    reaped = set(re.findall(r"'(\w+)'", match.group(1)))
    assert reaped == {s.sql_name for s in TABLE_SCHEMAS.values() if s.ttl_attribute}


def test_cache_invalidation_triggers_on_authz_tables() -> None:
    for table in ("coa_roles", "coa_resource_role_mappings"):
        assert re.search(
            rf"AFTER INSERT OR UPDATE OR DELETE ON {table}\s+"
            r"FOR EACH ROW EXECUTE FUNCTION coa_enqueue_cache_invalidation",
            SQL,
        )
    assert "pg_notify(\n        'coa_cache_invalidation'" in SQL
