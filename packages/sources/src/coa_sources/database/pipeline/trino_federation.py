# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""On-prem federation step: a Trino dynamic catalog per DATABASE source.

The ``COA_PLATFORM=onprem`` branch of ``federation_handler.handler`` and of the
source delete. Where the AWS path provisions a Glue federated catalog and Lake
Formation grants, this creates ``CREATE CATALOG ... USING <connector>`` with the
source's credential and records the name in ``trinoCatalogName`` (delete's
handle) and ``athenaDataCatalogName`` (what serve's namespace scope and
cross-source qualifier read as the source's catalog).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import structlog
from coa_common.constants import GRAPH_BACKED_SUB_TYPES, DatabaseSubType
from coa_common.trino_config import TRINO_CATALOG_ATTRIBUTE

from coa_sources.database import opa_grants
from coa_sources.database.connectors import trino_catalog
from coa_sources.database.connectors.trino_catalog import TrinoCatalogError, UnsupportedTrinoSourceError
from coa_sources.database.secret_binding import SecretNamespaceBindingError, require_secret_namespace_binding

logger = structlog.get_logger(__name__)


def _clear_queryable(dao: Any, source_key: dict[str, str], datasource_id: str) -> None:
    try:
        written = dao.update(
            key=source_key,
            update_fields={"queryable": False},
            condition="attribute_exists(PK)",
            raise_on_error=False,
        )
    except Exception:
        written = False
    if not written:
        logger.warning("trino_federation_queryable_clear_failed", datasource_id=datasource_id)


def provision(
    item: dict[str, Any],
    *,
    dao: Any,
    source_key: dict[str, str],
    source_id: str,
    datasource_id: str,
    namespace_id: str,
    secrets: Any = None,
    create_catalog: Callable[..., str] = trino_catalog.create_catalog,
    drop_catalog: Callable[..., None] = trino_catalog.drop_catalog,
    require_binding: Callable[[str, str, str], None] = require_secret_namespace_binding,
    publish_grant: Callable[..., bool] = opa_grants.publish_source_grant,
) -> dict[str, Any]:
    """Make a scanned source queryable through Trino.

    ``queryable`` is gated on the namespace's OPA read grant, as the AWS path gates
    it on the Lake Formation consumer grant.

    Raises:
        UnsupportedTrinoSourceError: The sub-type has no Trino connector; the source
            is left not-queryable and the scan fails with the reason.
        TrinoCatalogError: The catalog could not be built or created.
        SecretNamespaceBindingError: The credential secret is not bound to the namespace.
    """
    sub_type = item.get("sourceSubType") or ""
    if not sub_type:
        logger.info("trino_federation_skipped", datasource_id=datasource_id, reason="no-sub-type")
        return {"provisioned": False, "reason": "not-jdbc"}
    if sub_type in GRAPH_BACKED_SUB_TYPES:
        logger.warning("graph_backed_source_in_scan_pipeline", datasource_id=datasource_id, sub_type=sub_type)
        return {"provisioned": False, "reason": "graph-backed"}
    if reason := trino_catalog.unsupported_reason(sub_type):
        logger.warning("trino_federation_unsupported_sub_type", datasource_id=datasource_id, sub_type=sub_type)
        _clear_queryable(dao, source_key, datasource_id)
        raise UnsupportedTrinoSourceError(reason)

    config = trino_catalog.source_configuration(item)
    secret_id = config.get("credentialSecretArn")
    if sub_type == DatabaseSubType.JDBC_DATABASE.value and secret_id:
        try:
            require_binding(secret_id, namespace_id, datasource_id)
        except SecretNamespaceBindingError as exc:
            if not exc.verdict.retryable:
                _clear_queryable(dao, source_key, datasource_id)
            raise

    spec = trino_catalog.catalog_spec(item, source_id=source_id, secrets=secrets)
    catalog_name = create_catalog(spec)
    granted = publish_grant(
        namespace_id=namespace_id,
        source_id=source_id,
        catalog=catalog_name,
        schemas=_granted_schemas(item, config),
    )
    try:
        dao.update(
            key=source_key,
            update_fields={
                TRINO_CATALOG_ATTRIBUTE: catalog_name,
                "athenaDataCatalogName": catalog_name,
                "queryable": granted,
            },
            condition="attribute_exists(PK)",
        )
    except Exception:
        logger.exception("trino_federation_persist_failed", datasource_id=datasource_id, catalog_name=catalog_name)
        try:
            drop_catalog(catalog_name)
        except TrinoCatalogError:
            logger.exception("trino_federation_rollback_failed", catalog_name=catalog_name)
        raise
    logger.info(
        "trino_federation_provisioned",
        datasource_id=datasource_id,
        catalog_name=catalog_name,
        connector=spec.connector,
        granted=granted,
    )
    return {
        "provisioned": True,
        "queryable": granted,
        TRINO_CATALOG_ATTRIBUTE: catalog_name,
        "connector": spec.connector,
    }


def _granted_schemas(item: dict[str, Any], config: dict[str, Any]) -> list[str]:
    """Discovered schemas; a lakehouse source with none falls back to its database (the schema in its catalog)."""
    schemas = [str(s) for s in item.get("discoveredSchemas") or [] if s]
    if not schemas and item.get("sourceSubType") == DatabaseSubType.GLUE_DATABASE.value:
        database = item.get("athenaDatabase") or config.get("databaseName")
        schemas = [str(database)] if database else []
    return schemas


def teardown(
    item: dict[str, Any],
    *,
    namespace_id: str,
    source_id: str,
    expected_name: str,
    drop_catalog: Callable[..., None] = trino_catalog.drop_catalog,
    revoke_grant: Callable[..., bool] = opa_grants.revoke_source_grant,
) -> bool:
    """Revoke the source's OPA grant and drop its catalog on delete; False when Trino refused (the row must stay).

    The catalog is keyed off the name derived from the source id: a stored name that
    differs is logged and left alone, so a seeded value cannot drop another source's
    catalog. A failed revoke is logged, not raised, as the Lake Formation revoke is:
    the grant names a catalog that is dropped next, so it can no longer read anything.
    """
    if not revoke_grant(namespace_id=namespace_id, source_id=source_id):
        logger.warning("opa_grant_left_on_delete", namespace_id=namespace_id, source_id=source_id)
    stored = item.get(TRINO_CATALOG_ATTRIBUTE) or ""
    if not stored:
        return True
    if stored != expected_name:
        logger.warning(
            "trino_catalog_teardown_skipped_name_not_derived",
            source_id=source_id,
            expected_name=expected_name,
            stored_name=stored,
        )
        return True
    try:
        drop_catalog(expected_name)
    except TrinoCatalogError:
        logger.exception("trino_catalog_teardown_failed", source_id=source_id, catalog_name=expected_name)
        return False
    return True
