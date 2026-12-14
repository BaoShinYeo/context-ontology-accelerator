# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for the on-prem Trino dynamic-catalog registration."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from coa_common.trino_config import TrinoSettings
from coa_sources.database.connectors import trino_catalog
from coa_sources.database.connectors.trino_catalog import (
    CatalogSpec,
    TrinoCatalogError,
    UnsupportedTrinoSourceError,
    catalog_spec,
)
from coa_sources.database.pipeline import trino_federation
from coa_sources.database.secret_binding import BindingVerdict, SecretNamespaceBindingError
from structlog.testing import capture_logs

from tests.unit.conftest import dao_double

_SOURCE_ID = "11111111-2222-4333-8444-555555555555"
_PASSWORD = "p@ss'word-NEVER-LOG"
_SETTINGS = TrinoSettings(host="trino", user="coa-svc")


@pytest.fixture(autouse=True)
def _prefix(monkeypatch):
    monkeypatch.setenv("RESOURCE_PREFIX", "coa-dev-")


class FakeSecrets:
    def __init__(self, value: dict | str):
        self.value = value
        self.read: list[str] = []

    def get_secret_string(self, secret_id: str) -> str:
        self.read.append(secret_id)
        return self.value if isinstance(self.value, str) else json.dumps(self.value)


_CREDENTIAL = FakeSecrets({"username": "reader", "password": _PASSWORD})


class FakeTrino:
    def __init__(self, fail_on: str = "", error: Exception | None = None):
        self.statements: list[str] = []
        self.fail_on = fail_on
        self.error = error or RuntimeError("boom")

    def __call__(self, settings, **kwargs):
        fake = self
        cursor = MagicMock()

        def execute(sql):
            fake.statements.append(sql)
            if fake.fail_on and sql.startswith(fake.fail_on):
                raise fake.error

        cursor.execute.side_effect = execute
        cursor.fetchall.return_value = []
        conn = MagicMock()
        conn.cursor.return_value = cursor
        return conn


def _jdbc_item(engine: str, **config) -> dict:
    cfg = {
        "engine": engine,
        "host": "db.internal",
        "port": 5432,
        "databaseName": "sales",
        "credentialSecretArn": "secret/sales",
        **config,
    }
    return {"sourceType": "DATABASE", "sourceSubType": "JDBC_DATABASE", "configuration": json.dumps(cfg)}


@pytest.mark.unit
class TestCatalogSpec:
    @pytest.mark.parametrize(
        ("engine", "connector", "url"),
        [
            ("POSTGRESQL", "postgresql", "jdbc:postgresql://db.internal:5432/sales"),
            ("MYSQL", "mysql", "jdbc:mysql://db.internal:5432"),
            ("SQLSERVER", "sqlserver", "jdbc:sqlserver://db.internal:5432;databaseName=sales;encrypt=true"),
            ("ORACLE", "oracle", "jdbc:oracle:thin:@//db.internal:5432/sales"),
            ("REDSHIFT", "redshift", "jdbc:redshift://db.internal:5432/sales"),
        ],
    )
    def test_jdbc_engine_maps_to_its_connector(self, engine, connector, url):
        spec = catalog_spec(_jdbc_item(engine), source_id=_SOURCE_ID, secrets=_CREDENTIAL)
        assert spec.connector == connector
        assert spec.properties["connection-url"] == url
        assert spec.properties["connection-user"] == "reader"
        assert spec.name.startswith("coadevds_")

    def test_snowflake_carries_account_database_and_warehouse(self):
        item = _jdbc_item("SNOWFLAKE", host="xy12345.eu-west-1.snowflakecomputing.com", port=443, warehouse="WH")
        spec = catalog_spec(item, source_id=_SOURCE_ID, secrets=_CREDENTIAL)
        assert spec.connector == "snowflake"
        assert spec.properties["snowflake.account"] == "xy12345.eu-west-1"
        assert spec.properties["snowflake.database"] == "sales"
        assert spec.properties["snowflake.warehouse"] == "WH"

    def test_every_discovery_engine_has_a_connector(self):
        from coa_sources.database.connectors.dialects import DISCOVERY_ENGINES

        assert set(DISCOVERY_ENGINES) <= set(trino_catalog.JDBC_CONNECTORS)

    @pytest.mark.parametrize(
        ("table_format", "metastore", "expected"),
        [
            (
                "ICEBERG",
                "http://rest:8181",
                {"iceberg.catalog.type": "rest", "iceberg.rest-catalog.uri": "http://rest:8181"},
            ),
            (
                "ICEBERG",
                "thrift://hms:9083",
                {"iceberg.catalog.type": "hive_metastore", "hive.metastore.uri": "thrift://hms:9083"},
            ),
            ("DELTA_LAKE", "thrift://hms:9083", {"hive.metastore.uri": "thrift://hms:9083"}),
        ],
    )
    def test_lakehouse_source(self, monkeypatch, table_format, metastore, expected):
        monkeypatch.setenv("COA_LAKEHOUSE_METASTORE_URI", metastore)
        monkeypatch.setenv("COA_LAKEHOUSE_S3_ENDPOINT", "http://minio:9000")
        monkeypatch.setenv("COA_LAKEHOUSE_CREDENTIAL_SECRET", "secret/lake")
        item = {
            "sourceSubType": "GLUE_DATABASE",
            "configuration": {"databaseName": "lake", "tableFormat": table_format},
        }
        secrets = FakeSecrets({"accessKeyId": "AK", "secretAccessKey": "SK-NEVER-LOG"})
        spec = catalog_spec(item, source_id=_SOURCE_ID, secrets=secrets)
        assert spec.connector == trino_catalog.LAKEHOUSE_CONNECTORS[table_format]
        assert expected.items() <= spec.properties.items()
        assert spec.properties["s3.endpoint"] == "http://minio:9000"
        assert spec.properties["s3.aws-secret-key"] == "SK-NEVER-LOG"
        assert secrets.read == ["secret/lake"]

    def test_lakehouse_without_a_metastore_fails(self, monkeypatch):
        monkeypatch.delenv("COA_LAKEHOUSE_METASTORE_URI", raising=False)
        with pytest.raises(TrinoCatalogError, match="metastore"):
            catalog_spec({"sourceSubType": "GLUE_DATABASE", "configuration": {}}, source_id=_SOURCE_ID)

    @pytest.mark.parametrize("sub_type", ["DATABRICKS_SQL_WAREHOUSE", "CUSTOM_CONNECTOR"])
    def test_unsupported_sub_types_fail_clearly(self, sub_type):
        with pytest.raises(UnsupportedTrinoSourceError, match=f"{sub_type} sources .*on-prem"):
            catalog_spec({"sourceSubType": sub_type}, source_id=_SOURCE_ID)

    def test_unknown_engine_fails(self):
        with pytest.raises(UnsupportedTrinoSourceError, match="DB2"):
            catalog_spec(_jdbc_item("DB2"), source_id=_SOURCE_ID, secrets=_CREDENTIAL)

    def test_secret_without_password_fails_without_echoing_it(self):
        with pytest.raises(TrinoCatalogError, match="username and password") as info:
            catalog_spec(_jdbc_item("POSTGRESQL"), source_id=_SOURCE_ID, secrets=FakeSecrets({"username": "u"}))
        assert "u" not in str(info.value).split("must")[0]

    def test_unreadable_secret_fails_without_the_value(self):
        with pytest.raises(TrinoCatalogError, match="could not be read"):
            catalog_spec(_jdbc_item("POSTGRESQL"), source_id=_SOURCE_ID, secrets=FakeSecrets("not json " + _PASSWORD))

    def test_statement_quotes_literals_and_repr_hides_credentials(self):
        spec = catalog_spec(_jdbc_item("POSTGRESQL"), source_id=_SOURCE_ID, secrets=_CREDENTIAL)
        statement = spec.create_statement()
        assert statement.startswith(f"CREATE CATALOG {spec.name} USING postgresql WITH (")
        assert "'p@ss''word-NEVER-LOG'" in statement
        assert _PASSWORD not in repr(spec)

    def test_catalog_name_is_validated(self):
        with pytest.raises(ValueError, match="invalid Trino catalog name"):
            CatalogSpec(name="x; DROP", connector="postgresql", properties={}).create_statement()

    def test_secrets_provider_is_resolved_lazily(self):
        provider = FakeSecrets({"username": "reader", "password": "pw"})
        with patch.dict("sys.modules", {"coa_common.secrets": SimpleNamespace(get_secrets_provider=lambda: provider)}):
            catalog_spec(_jdbc_item("POSTGRESQL"), source_id=_SOURCE_ID)
        assert provider.read == ["secret/sales"]


@pytest.mark.unit
class TestCreateAndDrop:
    def _spec(self) -> CatalogSpec:
        return catalog_spec(_jdbc_item("POSTGRESQL"), source_id=_SOURCE_ID, secrets=_CREDENTIAL)

    def test_create_replaces_any_existing_catalog(self):
        fake = FakeTrino()
        spec = self._spec()
        assert trino_catalog.create_catalog(spec, settings=_SETTINGS, connect=fake) == spec.name
        assert fake.statements[0] == f"DROP CATALOG IF EXISTS {spec.name}"
        assert fake.statements[1].startswith("CREATE CATALOG")

    def test_a_refused_create_is_redacted_and_never_logged_with_credentials(self):
        error = RuntimeError("bad property connection-password=" + _PASSWORD)
        fake = FakeTrino(fail_on="CREATE", error=error)
        with capture_logs() as logs, pytest.raises(TrinoCatalogError) as info:
            trino_catalog.create_catalog(self._spec(), settings=_SETTINGS, connect=fake)
        assert _PASSWORD not in str(info.value)
        assert info.value.__cause__ is None and info.value.__suppress_context__
        assert _PASSWORD not in json.dumps(logs, default=str)
        assert "***" in str(info.value)

    def test_success_logs_carry_no_credentials(self):
        with capture_logs() as logs:
            trino_catalog.create_catalog(self._spec(), settings=_SETTINGS, connect=FakeTrino())
        assert logs and _PASSWORD not in json.dumps(logs, default=str)

    def test_drop(self):
        fake = FakeTrino()
        trino_catalog.drop_catalog("coadevds_abc", settings=_SETTINGS, connect=fake)
        assert fake.statements == ["DROP CATALOG IF EXISTS coadevds_abc"]
        with pytest.raises(TrinoCatalogError):
            trino_catalog.drop_catalog("coadevds_abc", settings=_SETTINGS, connect=FakeTrino(fail_on="DROP"))


@pytest.mark.unit
class TestProvision:
    _KEY = {"PK": "NS#ns", "SK": f"SRC#{_SOURCE_ID}"}

    def _provision(self, item, dao, **overrides):
        kwargs = {
            "dao": dao,
            "source_key": self._KEY,
            "source_id": _SOURCE_ID,
            "datasource_id": f"DS#{_SOURCE_ID}",
            "namespace_id": "ns",
            "secrets": _CREDENTIAL,
            "create_catalog": lambda spec: spec.name,
            "drop_catalog": MagicMock(),
            "require_binding": MagicMock(),
            "publish_grant": MagicMock(return_value=True),
        }
        kwargs.update(overrides)
        return trino_federation.provision(item, **kwargs), kwargs

    def test_records_the_catalog_and_marks_queryable(self):
        dao = dao_double()
        result, kwargs = self._provision(_jdbc_item("POSTGRESQL"), dao)
        name = result["trinoCatalogName"]
        fields = dao.update.call_args.kwargs["update_fields"]
        assert fields == {"trinoCatalogName": name, "athenaDataCatalogName": name, "queryable": True}
        kwargs["require_binding"].assert_called_once_with("secret/sales", "ns", f"DS#{_SOURCE_ID}")

    def test_publishes_the_discovered_schemas_to_opa(self):
        item = _jdbc_item("POSTGRESQL") | {"discoveredSchemas": ["public", "Sales"]}
        result, kwargs = self._provision(item, dao_double())
        kwargs["publish_grant"].assert_called_once_with(
            namespace_id="ns", source_id=_SOURCE_ID, catalog=result["trinoCatalogName"], schemas=["public", "Sales"]
        )

    def test_a_lakehouse_source_grants_its_database(self, monkeypatch):
        monkeypatch.setenv("COA_LAKEHOUSE_METASTORE_URI", "http://rest:8181")
        item = {"sourceSubType": "GLUE_DATABASE", "athenaDatabase": "lake", "configuration": {}}
        _, kwargs = self._provision(item, dao_double())
        assert kwargs["publish_grant"].call_args.kwargs["schemas"] == ["lake"]

    def test_an_unpublished_grant_leaves_the_source_not_queryable(self):
        dao = dao_double()
        result, _ = self._provision(_jdbc_item("POSTGRESQL"), dao, publish_grant=MagicMock(return_value=False))
        assert result["queryable"] is False
        assert dao.update.call_args.kwargs["update_fields"]["queryable"] is False

    def test_persist_failure_drops_the_catalog(self):
        dao = dao_double()
        dao.update.side_effect = RuntimeError("ddb")
        drop = MagicMock()
        with pytest.raises(RuntimeError):
            self._provision(_jdbc_item("POSTGRESQL"), dao, drop_catalog=drop)
        drop.assert_called_once()

    @pytest.mark.parametrize("sub_type", ["DATABRICKS_SQL_WAREHOUSE", "CUSTOM_CONNECTOR"])
    def test_unsupported_sub_type_fails_and_stays_not_queryable(self, sub_type):
        dao = dao_double()
        create = MagicMock()
        with pytest.raises(UnsupportedTrinoSourceError, match="on-prem"):
            self._provision({"sourceSubType": sub_type}, dao, create_catalog=create)
        create.assert_not_called()
        assert dao.update.call_args.kwargs["update_fields"] == {"queryable": False}

    def test_unbound_secret_clears_queryable_and_creates_nothing(self):
        dao = dao_double()
        create = MagicMock()
        refusal = SecretNamespaceBindingError("unbound", BindingVerdict(ok=False, reason="tag_missing"))
        with pytest.raises(SecretNamespaceBindingError):
            self._provision(
                _jdbc_item("POSTGRESQL"), dao, create_catalog=create, require_binding=MagicMock(side_effect=refusal)
            )
        create.assert_not_called()
        assert dao.update.call_args.kwargs["update_fields"] == {"queryable": False}

    def test_graph_and_legacy_rows_are_no_ops(self):
        dao = dao_double()
        assert self._provision({"sourceSubType": "RDF_SPARQL"}, dao)[0]["reason"] == "graph-backed"
        assert self._provision({}, dao)[0]["reason"] == "not-jdbc"
        dao.update.assert_not_called()


@pytest.mark.unit
class TestTeardown:
    def _teardown(self, stored: str, drop: MagicMock, revoke: MagicMock | None = None) -> bool:
        return trino_federation.teardown(
            {"trinoCatalogName": stored},
            namespace_id="ns",
            source_id="s",
            expected_name="coadevds_x",
            drop_catalog=drop,
            revoke_grant=revoke or MagicMock(return_value=True),
        )

    def test_revokes_the_grant_and_drops_the_derived_catalog(self):
        drop, revoke = MagicMock(), MagicMock(return_value=True)
        assert self._teardown("coadevds_x", drop, revoke)
        revoke.assert_called_once_with(namespace_id="ns", source_id="s")
        drop.assert_called_once_with("coadevds_x")

    def test_a_failed_revoke_does_not_block_the_drop(self):
        drop = MagicMock()
        assert self._teardown("coadevds_x", drop, MagicMock(return_value=False))
        drop.assert_called_once()

    def test_a_stored_name_that_is_not_derived_is_left_alone(self):
        drop = MagicMock()
        assert self._teardown("other", drop)
        drop.assert_not_called()

    def test_a_refused_drop_keeps_the_row(self):
        assert not self._teardown("coadevds_x", MagicMock(side_effect=TrinoCatalogError("no")))


@pytest.mark.unit
class TestFederationHandlerBranch:
    def test_onprem_dispatches_to_trino(self, monkeypatch):
        monkeypatch.setenv("SOURCES_TABLE", "sources")
        monkeypatch.setenv("COA_PLATFORM", "onprem")
        import coa_sources.database.pipeline.federation_handler as handler

        dao = dao_double()
        dao.get.return_value = _jdbc_item("POSTGRESQL")
        with (
            patch.object(handler, "_get_dao", return_value=dao),
            patch.object(handler.trino_federation, "provision", return_value={"provisioned": True}) as provision,
            patch.object(handler, "provision_federated_catalog") as glue,
        ):
            assert handler.handler({"datasourceId": f"DS#{_SOURCE_ID}", "namespaceId": "ns"}) == {"provisioned": True}
        assert provision.call_args.kwargs["source_id"] == _SOURCE_ID
        glue.assert_not_called()
