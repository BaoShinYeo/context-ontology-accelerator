# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Trino dynamic-catalog lifecycle against a live coordinator and PostgreSQL.

Needs Trino with ``catalog.management=dynamic`` and a PostgreSQL it can reach:
``COA_TRINO_HOST``/``COA_TRINO_PORT`` for Trino, ``COA_IT_PG_HOST`` (as Trino
resolves it) and ``COA_IT_PG_PASSWORD`` for the ``postgres`` user and ``sales``
database.
"""

from __future__ import annotations

import json
import os

import pytest
from coa_common.trino_config import TrinoSettings, connect
from coa_sources.database.connectors import trino_catalog

pytestmark = [
    pytest.mark.integ,
    pytest.mark.skipif(
        not (os.environ.get("COA_TRINO_HOST") and os.environ.get("COA_IT_PG_HOST")),
        reason="COA_TRINO_HOST / COA_IT_PG_HOST are not set",
    ),
]
pytest.importorskip("trino")


class _Secrets:
    def get_secret_string(self, secret_id: str) -> str:
        return json.dumps({"username": "postgres", "password": os.environ["COA_IT_PG_PASSWORD"]})


def _catalogs(settings: TrinoSettings) -> set[str]:
    conn = connect(settings)
    try:
        cursor = conn.cursor()
        cursor.execute("SHOW CATALOGS")
        return {row[0] for row in cursor.fetchall()}
    finally:
        conn.close()


def test_create_query_and_drop(monkeypatch):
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
    spec = trino_catalog.catalog_spec(item, source_id="integ-source", secrets=_Secrets())
    name = trino_catalog.create_catalog(spec, settings=settings)
    try:
        assert name in _catalogs(settings)
        # Recreate is idempotent (re-scan / credential rotation).
        trino_catalog.create_catalog(spec, settings=settings)
        conn = connect(settings, catalog=name, schema="information_schema")
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT count(*) FROM tables")
            assert cursor.fetchone()[0] > 0
        finally:
            conn.close()
    finally:
        trino_catalog.drop_catalog(name, settings=settings)
    assert name not in _catalogs(settings)
    trino_catalog.drop_catalog(name, settings=settings)
