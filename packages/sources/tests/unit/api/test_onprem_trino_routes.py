# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The on-prem branches of source create and delete (Trino catalogs instead of Glue/Athena/LF)."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from coa_sources.database.connectors.trino_catalog import TrinoCatalogError
from coa_sources.database.pipeline.trino_federation import teardown as _real_teardown

from tests.unit.api.test_sources_handler_extended import (
    _NAMESPACE_ID,
    _PROVISIONED_FED_NAME,
    _SH,
    _SOURCE_ID,
    _current_sh,
    _db_source_item,
    _parse,
    reset_lazy_clients,  # noqa: F401 - autouse: patches the namespace counters and lazy clients
)
from tests.unit.conftest import dao_double


@pytest.fixture(autouse=True)
def _onprem(monkeypatch):
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    monkeypatch.setenv("RESOURCE_PREFIX", "coa-dev-")


def _trino_item(sub_type: str = "JDBC_DATABASE") -> dict:
    item = _db_source_item("APPROVED")
    item["sourceSubType"] = sub_type
    item["trinoCatalogName"] = _PROVISIONED_FED_NAME
    item["athenaDataCatalogName"] = _PROVISIONED_FED_NAME
    return item


def _teardown_with(drop: MagicMock):
    def run(item, **kwargs):
        return _real_teardown(item, drop_catalog=drop, revoke_grant=MagicMock(return_value=True), **kwargs)

    return run


@pytest.mark.unit
class TestOnPremDelete:
    def test_drops_the_trino_catalog_and_no_aws_resource(self):
        dao = dao_double()
        dao.get.return_value = _trino_item()
        drop = MagicMock()
        with (
            patch(f"{_SH}._get_dao", return_value=dao),
            patch(f"{_SH}._FEDERATION_PROVISIONER_ROLE_ARN", "arn:aws:iam::123:role/fed"),
            patch(f"{_SH}.trino_federation.teardown", side_effect=_teardown_with(drop)),
            patch(f"{_SH}.cleanup_federated_resources") as cleanup,
            patch(f"{_SH}.delete_lambda_catalog") as delete_lambda,
            patch(f"{_SH}._revoke_native_lf_grant") as revoke,
            patch(f"{_SH}._delete_source_datazone_assets", return_value=(0, True)),
            patch(f"{_SH}._delete_source_scan_jobs", return_value=0),
        ):
            status, _ = _parse(_current_sh()._handle_delete(_NAMESPACE_ID, _SOURCE_ID))

        assert status == 200
        drop.assert_called_once_with(_PROVISIONED_FED_NAME)
        cleanup.assert_not_called()
        delete_lambda.assert_not_called()
        revoke.assert_not_called()

    def test_a_refused_drop_keeps_the_row(self):
        dao = dao_double()
        dao.get.return_value = _trino_item("GLUE_DATABASE")
        with (
            patch(f"{_SH}._get_dao", return_value=dao),
            patch(
                f"{_SH}.trino_federation.teardown",
                side_effect=_teardown_with(MagicMock(side_effect=TrinoCatalogError("no"))),
            ),
        ):
            status, body = _parse(_current_sh()._handle_delete(_NAMESPACE_ID, _SOURCE_ID))

        assert status == 500 and "Trino catalog" in body["error"]
        dao.delete.assert_not_called()


@pytest.mark.unit
class TestOnPremCreate:
    @pytest.mark.parametrize(
        ("member", "sub_type"),
        [
            ("custom_connector_configuration", "CUSTOM_CONNECTOR"),
            ("databricks_sql_warehouse_configuration", "DATABRICKS_SQL_WAREHOUSE"),
        ],
    )
    def test_lambda_backed_sub_types_are_refused(self, member, sub_type):
        from coa_sources.api import database_routes

        request = SimpleNamespace(
            name="src",
            glue_configuration=None,
            jdbc_configuration=None,
            custom_connector_configuration=None,
            databricks_sql_warehouse_configuration=None,
            sparql_configuration=None,
        )
        setattr(request, member, SimpleNamespace(connector_function_arn="arn:aws:lambda:x"))
        dao = dao_double()
        with patch.object(database_routes, "_get_dao", return_value=dao):
            status, body = _parse(database_routes._create_database_source(request, "ns", namespace_language="en"))

        assert status == 400
        assert sub_type in body["error"] and "on-prem" in body["error"]
        dao.put.assert_not_called()
