# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Trino dynamic catalogs for DATABASE sources on the on-prem profile.

Replaces the managed Glue federated catalog (JDBC sources) and the Athena
LAMBDA catalog (connector-backed sources) when ``COA_PLATFORM=onprem``. Each
source gets one catalog, created with ``CREATE CATALOG ... USING <connector>``
(Trino ``catalog.management=dynamic``) and dropped with the source.

* The name is :func:`~.athena_catalog.derive_catalog_name` — the same
  ``{sanitizedPrefix}ds_*`` name the AWS path uses, so delete derives it from the
  source id and never trusts a stored value.
* Credentials come from the secrets provider and go only into the ``WITH``
  clause. Neither the statement nor a Trino error that might echo it is logged.
* Sub-types with no Trino connector (Lambda-based connectors) raise
  :class:`UnsupportedTrinoSourceError`.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

import structlog
from coa_common.constants import DatabaseSubType
from coa_common.trino_config import TrinoSettings, validate_catalog_name
from coa_common.trino_config import connect as trino_connect

from coa_sources.database.connectors.athena_catalog import derive_catalog_name

logger = structlog.get_logger(__name__)

# JDBC ``engine`` (jdbcConfiguration) -> Trino connector.
JDBC_CONNECTORS: Mapping[str, str] = {
    "POSTGRESQL": "postgresql",
    "MYSQL": "mysql",
    "SQLSERVER": "sqlserver",
    "ORACLE": "oracle",
    "REDSHIFT": "redshift",
    "SNOWFLAKE": "snowflake",
}

# Lakehouse table format -> Trino connector, for GLUE_DATABASE sources (an
# on-prem Hive/Iceberg metastore stands in for the Glue Data Catalog).
LAKEHOUSE_CONNECTORS: Mapping[str, str] = {
    "ICEBERG": "iceberg",
    "DELTA_LAKE": "delta_lake",
}

UNSUPPORTED_SUB_TYPES: Mapping[str, str] = {
    DatabaseSubType.CUSTOM_CONNECTOR.value: (
        "CUSTOM_CONNECTOR sources are Athena Query Federation Lambdas, which do not run on the on-prem "
        "platform; register the database with a JDBC configuration instead"
    ),
    DatabaseSubType.DATABRICKS_SQL_WAREHOUSE.value: (
        "DATABRICKS_SQL_WAREHOUSE sources are not supported on the on-prem platform: Trino has no "
        "Databricks SQL warehouse connector. Expose the tables through a Delta Lake metastore and "
        "register them as a GLUE_DATABASE source with tableFormat DELTA_LAKE"
    ),
}

_SNOWFLAKE_HOST_SUFFIX = ".snowflakecomputing.com"


class TrinoCatalogError(RuntimeError):
    """Creating or dropping a Trino catalog failed."""


class UnsupportedTrinoSourceError(TrinoCatalogError):
    """The source's sub-type has no Trino connector."""


@dataclass(frozen=True)
class CatalogSpec:
    """One ``CREATE CATALOG`` statement's parts."""

    name: str
    connector: str
    properties: dict[str, str] = field(repr=False)
    secret_values: tuple[str, ...] = field(default=(), repr=False)

    def create_statement(self) -> str:
        """``CREATE CATALOG`` with every property as a string literal (no bind parameters exist for DDL)."""
        props = ", ".join(f'"{key}" = {_literal(value)}' for key, value in sorted(self.properties.items()))
        return f"CREATE CATALOG {validate_catalog_name(self.name)} USING {self.connector} WITH ({props})"


def _literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def unsupported_reason(sub_type: str) -> str | None:
    """The refusal message for a sub-type that cannot be registered on Trino, else None."""
    return UNSUPPORTED_SUB_TYPES.get(sub_type)


def source_configuration(item: Mapping[str, Any]) -> dict[str, Any]:
    """The source row's ``configuration`` blob as a dict."""
    raw = item.get("configuration") or {}
    return json.loads(raw) if isinstance(raw, str) else dict(raw)


def _read_secret(secret_id: str, secrets: Any) -> dict[str, Any]:
    if secrets is None:
        from coa_common.secrets import get_secrets_provider

        secrets = get_secrets_provider()
    try:
        value = json.loads(secrets.get_secret_string(secret_id))
    except Exception as exc:
        # The secret id is not a credential; its value never reaches this message.
        raise TrinoCatalogError(f"credential secret could not be read ({type(exc).__name__})") from None
    if not isinstance(value, dict):
        raise TrinoCatalogError("credential secret is not a JSON object")
    return value


def _jdbc_spec(name: str, config: Mapping[str, Any], secrets: Any) -> CatalogSpec:
    engine = str(config.get("engine") or "").upper()
    connector = JDBC_CONNECTORS.get(engine)
    if connector is None:
        raise UnsupportedTrinoSourceError(f"JDBC engine {engine or '<missing>'!r} has no Trino connector")
    host, port, database = config.get("host"), config.get("port"), config.get("databaseName")
    secret_id = config.get("credentialSecretArn")
    if not (host and port and database and secret_id):
        raise TrinoCatalogError("incomplete JDBC configuration (host, port, databaseName, credentialSecretArn)")
    credential = _read_secret(str(secret_id), secrets)
    user, password = credential.get("username"), credential.get("password")
    if not user or not password:
        raise TrinoCatalogError("credential secret must hold username and password")

    props: dict[str, str] = {"connection-user": str(user), "connection-password": str(password)}
    if connector == "postgresql":
        props["connection-url"] = f"jdbc:postgresql://{host}:{port}/{database}"
    elif connector == "redshift":
        props["connection-url"] = f"jdbc:redshift://{host}:{port}/{database}"
    elif connector == "mysql":
        # A MySQL catalog exposes every database as a schema; the URL takes none.
        props["connection-url"] = f"jdbc:mysql://{host}:{port}"
    elif connector == "sqlserver":
        props["connection-url"] = f"jdbc:sqlserver://{host}:{port};databaseName={database};encrypt=true"
    elif connector == "oracle":
        props["connection-url"] = f"jdbc:oracle:thin:@//{host}:{port}/{database}"
    elif connector == "snowflake":
        props["connection-url"] = f"jdbc:snowflake://{host}"
        props["snowflake.account"] = str(host).removesuffix(_SNOWFLAKE_HOST_SUFFIX)
        props["snowflake.database"] = str(database)
        if config.get("warehouse"):
            props["snowflake.warehouse"] = str(config["warehouse"])
        if config.get("role"):
            props["snowflake.role"] = str(config["role"])
    return CatalogSpec(name=name, connector=connector, properties=props, secret_values=(str(password),))


def _lakehouse_spec(name: str, config: Mapping[str, Any], secrets: Any) -> CatalogSpec:
    """An iceberg/delta_lake catalog on the deployment's metastore and S3-compatible store.

    Deployment-wide defaults come from ``COA_LAKEHOUSE_*``; a source's
    ``tableFormat`` / ``metastoreUri`` override them.
    """
    table_format = str(config.get("tableFormat") or os.environ.get("COA_LAKEHOUSE_TABLE_FORMAT", "ICEBERG")).upper()
    connector = LAKEHOUSE_CONNECTORS.get(table_format)
    if connector is None:
        raise UnsupportedTrinoSourceError(f"table format {table_format!r} has no Trino connector")
    metastore = str(config.get("metastoreUri") or os.environ.get("COA_LAKEHOUSE_METASTORE_URI", ""))
    if not metastore:
        raise TrinoCatalogError("no lakehouse metastore configured (COA_LAKEHOUSE_METASTORE_URI)")

    props: dict[str, str] = {}
    if connector == "iceberg" and metastore.startswith(("http://", "https://")):
        props["iceberg.catalog.type"] = "rest"
        props["iceberg.rest-catalog.uri"] = metastore
    else:
        if connector == "iceberg":
            props["iceberg.catalog.type"] = "hive_metastore"
        props["hive.metastore.uri"] = metastore

    secret_values: tuple[str, ...] = ()
    endpoint = os.environ.get("COA_LAKEHOUSE_S3_ENDPOINT", "")
    if endpoint:
        props["fs.native-s3.enabled"] = "true"
        props["s3.endpoint"] = endpoint
        props["s3.region"] = os.environ.get("COA_LAKEHOUSE_S3_REGION", "us-east-1")
        props["s3.path-style-access"] = "true"
        secret_id = config.get("credentialSecretArn") or os.environ.get("COA_LAKEHOUSE_CREDENTIAL_SECRET", "")
        if secret_id:
            credential = _read_secret(str(secret_id), secrets)
            access_key, secret_key = credential.get("accessKeyId"), credential.get("secretAccessKey")
            if not access_key or not secret_key:
                raise TrinoCatalogError("lakehouse credential secret must hold accessKeyId and secretAccessKey")
            props["s3.aws-access-key"] = str(access_key)
            props["s3.aws-secret-key"] = str(secret_key)
            secret_values = (str(secret_key),)
    return CatalogSpec(name=name, connector=connector, properties=props, secret_values=secret_values)


def catalog_spec(item: Mapping[str, Any], *, source_id: str, secrets: Any = None) -> CatalogSpec:
    """Build the catalog for a source row.

    Raises:
        UnsupportedTrinoSourceError: The sub-type or engine has no Trino connector.
        TrinoCatalogError: The configuration or credential is incomplete.
    """
    sub_type = str(item.get("sourceSubType") or "")
    if reason := unsupported_reason(sub_type):
        raise UnsupportedTrinoSourceError(reason)
    name = derive_catalog_name(source_id)
    config = source_configuration(item)
    if sub_type == DatabaseSubType.JDBC_DATABASE.value:
        return _jdbc_spec(name, config, secrets)
    if sub_type == DatabaseSubType.GLUE_DATABASE.value:
        return _lakehouse_spec(name, config, secrets)
    raise UnsupportedTrinoSourceError(f"sourceSubType {sub_type or '<missing>'!r} has no Trino catalog")


def _redact(message: str, secret_values: tuple[str, ...]) -> str:
    for value in secret_values:
        if value:
            message = message.replace(value, "***")
    return message


def _run(statement: str, *, settings: TrinoSettings | None, connect: Callable[..., Any]) -> None:
    conn = connect(settings or TrinoSettings.from_env(), source="coa-sources")
    try:
        cursor = conn.cursor()
        cursor.execute(statement)
        cursor.fetchall()
    finally:
        conn.close()


def create_catalog(
    spec: CatalogSpec,
    *,
    settings: TrinoSettings | None = None,
    connect: Callable[..., Any] = trino_connect,
) -> str:
    """Create (or recreate, picking up rotated credentials) the catalog; returns its name.

    Raises:
        TrinoCatalogError: Trino refused the statement; the message is redacted.
    """
    name = validate_catalog_name(spec.name)
    try:
        _run(f"DROP CATALOG IF EXISTS {name}", settings=settings, connect=connect)
        _run(spec.create_statement(), settings=settings, connect=connect)
    except Exception as exc:
        reason = _redact(f"{type(exc).__name__}: {getattr(exc, 'message', None) or exc}", spec.secret_values)
        logger.warning("trino_catalog_create_failed", catalog_name=name, connector=spec.connector, reason=reason)
        raise TrinoCatalogError(f"Trino refused catalog {name!r}: {reason}") from None
    logger.info("trino_catalog_created", catalog_name=name, connector=spec.connector)
    return name


def drop_catalog(
    catalog_name: str,
    *,
    settings: TrinoSettings | None = None,
    connect: Callable[..., Any] = trino_connect,
) -> None:
    """Drop the catalog; a missing one is success.

    Raises:
        TrinoCatalogError: Trino refused the drop.
    """
    name = validate_catalog_name(catalog_name)
    try:
        _run(f"DROP CATALOG IF EXISTS {name}", settings=settings, connect=connect)
    except Exception as exc:
        logger.warning("trino_catalog_drop_failed", catalog_name=name, error=type(exc).__name__)
        raise TrinoCatalogError(f"Trino refused to drop catalog {name!r}") from exc
    logger.info("trino_catalog_dropped", catalog_name=name)
