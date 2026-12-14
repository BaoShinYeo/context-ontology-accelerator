# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from unittest.mock import patch

import pytest
from botocore.config import Config
from coa_common.dao.factory import build_dao
from coa_common.platform import PLATFORM_ENV

pytestmark = pytest.mark.unit


def test_aws_builds_dynamodb_dao_with_region_and_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(PLATFORM_ENV, raising=False)
    config = Config(retries={"max_attempts": 1})
    with patch("coa_common.dao.dynamodb.DynamoDBDAO") as dynamodb_dao:
        dao = build_dao("coa-dev-roles", region="us-east-1", config=config)
    dynamodb_dao.assert_called_once_with("coa-dev-roles", region="us-east-1", config=config)
    assert dao is dynamodb_dao.return_value


def test_aws_requires_region(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(PLATFORM_ENV, raising=False)
    with pytest.raises(ValueError, match="region"):
        build_dao("coa-dev-roles")


def test_onprem_builds_postgres_dao_without_connecting(monkeypatch: pytest.MonkeyPatch) -> None:
    from coa_common.dao.postgres import TABLE_SCHEMAS, PostgresDAO

    monkeypatch.setenv(PLATFORM_ENV, "onprem")
    monkeypatch.delenv("COA_PG_DSN", raising=False)
    dao = build_dao("coa-dev-resource-role-mappings", region="ignored")
    assert isinstance(dao, PostgresDAO)
    assert dao._schema is TABLE_SCHEMAS["resource_role_mappings"]


def test_onprem_rejects_unknown_table(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(PLATFORM_ENV, "onprem")
    with pytest.raises(ValueError, match="no PostgreSQL schema"):
        build_dao("coa-dev-widgets")
