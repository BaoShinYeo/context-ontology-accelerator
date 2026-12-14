# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Namespace grants enforced by Trino's OPA access control, end to end.

Needs Trino (``catalog.management=dynamic``, ``access-control.name=opa`` pointing
at ``deploy/opa/trino``), OPA with ``data.coa.trino.config`` =
``{"service_users": ["coa"], "catalog_prefix": "coaitds_"}``, and a PostgreSQL
``sales`` database holding ``public.orders``. Env: ``COA_TRINO_HOST``,
``COA_TRINO_PORT``, ``COA_OPA_URL``, ``COA_IT_PG_HOST``, ``COA_IT_PG_PASSWORD``.
"""

from __future__ import annotations

import json
import os

import pytest
from coa_common.trino_config import TrinoSettings, connect, namespace_user
from coa_sources.database import opa_grants
from coa_sources.database.connectors import trino_catalog

pytestmark = [
    pytest.mark.integ,
    pytest.mark.skipif(
        not all(os.environ.get(v) for v in ("COA_TRINO_HOST", "COA_OPA_URL", "COA_IT_PG_HOST")),
        reason="COA_TRINO_HOST / COA_OPA_URL / COA_IT_PG_HOST are not set",
    ),
]
trino = pytest.importorskip("trino")


class _Secrets:
    def get_secret_string(self, secret_id: str) -> str:
        return json.dumps({"username": "postgres", "password": os.environ["COA_IT_PG_PASSWORD"]})


def _select(settings: TrinoSettings, user: str, sql: str) -> list:
    conn = connect(settings, user=user, session_properties={"query_max_run_time": "30s"})
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        return cursor.fetchall()
    finally:
        conn.close()


def test_only_the_granted_namespace_reads_the_source(monkeypatch):
    monkeypatch.setenv("RESOURCE_PREFIX", "coa-it-")
    settings = TrinoSettings.from_env()
    item = {
        "sourceSubType": "JDBC_DATABASE",
        "configuration": {
            "engine": "POSTGRESQL",
            "host": os.environ["COA_IT_PG_HOST"],
            "port": 5432,
            "databaseName": "sales",
            "credentialSecretArn": "it/pg",
        },
    }
    name = trino_catalog.create_catalog(
        trino_catalog.catalog_spec(item, source_id="opa-source", secrets=_Secrets()), settings=settings
    )
    sql = f"SELECT id FROM {name}.public.orders"
    try:
        assert opa_grants.publish_source_grant(
            namespace_id="tenant-a", source_id="opa-source", catalog=name, schemas=["public"]
        )
        assert _select(settings, namespace_user("tenant-a"), sql) == [[1]]

        with pytest.raises(trino.exceptions.TrinoUserError, match="Access Denied"):
            _select(settings, namespace_user("tenant-b"), sql)
        with pytest.raises(trino.exceptions.TrinoUserError, match="Access Denied"):
            _select(settings, namespace_user("tenant-a"), "SELECT * FROM system.runtime.queries")

        assert opa_grants.revoke_source_grant(namespace_id="tenant-a", source_id="opa-source")
        with pytest.raises(trino.exceptions.TrinoUserError, match="Access Denied"):
            _select(settings, namespace_user("tenant-a"), sql)
    finally:
        opa_grants.revoke_source_grant(namespace_id="tenant-a", source_id="opa-source")
        trino_catalog.drop_catalog(name, settings=settings)
