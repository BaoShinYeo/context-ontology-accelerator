# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""openCypher client for a self-hosted Neo4j (``COA_PLATFORM=onprem``).

Stands in for the Neptune Analytics ``execute_query`` transport behind
``catalog.na_store``. Configured by ``COA_CYPHER_URI`` (``bolt://`` or
``neo4j://``), ``COA_CYPHER_USERNAME`` and ``COA_CYPHER_PASSWORD``; the ``neo4j``
driver is the ``onprem`` extra and is imported on first use.

Neptune Analytics keys a vertex by its user-supplied ``~id`` and returns it from
``id(n)``. Neo4j has no user-settable id, so ``~id`` is an ordinary property here,
made unique per label by the constraints :meth:`CypherClient.ensure_schema`
creates, and :func:`translate_neptune_cypher` reads it wherever ``id(n)`` was used.
"""

from __future__ import annotations

import os
import re
import threading
from functools import cache
from typing import Any

URI_ENV = "COA_CYPHER_URI"
USERNAME_ENV = "COA_CYPHER_USERNAME"
PASSWORD_ENV = "COA_CYPHER_PASSWORD"
DATABASE_ENV = "COA_CYPHER_DATABASE"

# The labels na_store creates with a ``~id``.
ID_LABELS = ("Ontology", "Class", "Property", "Embedding", "Tag")

_ID_CALL = re.compile(r"(?<![\w.$`])id\(\s*([A-Za-z_]\w*)\s*\)")


def translate_neptune_cypher(query: str) -> str:
    """Rewrite Neptune Analytics' ``id(n)`` (the user-supplied vertex id) as the ``n.`~id``` property."""
    return _ID_CALL.sub(lambda m: f"{m.group(1)}.`~id`", query)


class CypherClient:
    """Runs openCypher on Neo4j and answers in Neptune Analytics' ``{"results": [row, ...]}`` shape."""

    def __init__(
        self,
        uri: str,
        username: str = "",
        password: str = "",
        *,
        database: str | None = None,
        driver: Any = None,
    ):
        """Bind the client to one Neo4j database.

        Args:
            uri: ``bolt://`` / ``neo4j://`` (``+s`` / ``+ssc``) connection URI.
            username: Basic-auth user; empty for an unauthenticated server.
            password: Basic-auth password.
            database: Database name; the server default when ``None``.
            driver: A pre-built driver (tests pass a fake).
        """
        self._uri = uri
        self._auth = (username, password) if username else None
        self._database = database
        self._driver = driver
        self._lock = threading.Lock()
        self._schema_ready = False

    @classmethod
    def from_env(cls) -> CypherClient:
        """The client the ``COA_CYPHER_*`` environment configures.

        Raises:
            ValueError: If ``COA_CYPHER_URI`` is unset, or a username is set without a password.
        """
        uri = os.environ.get(URI_ENV, "").strip()
        if not uri:
            raise ValueError(f"{URI_ENV} is not set")
        username = os.environ.get(USERNAME_ENV, "").strip()
        password = os.environ.get(PASSWORD_ENV, "")
        if username and not password:
            raise ValueError(f"{PASSWORD_ENV} is required when {USERNAME_ENV} is set")
        return cls(uri, username, password, database=os.environ.get(DATABASE_ENV) or None)

    def _get_driver(self) -> Any:
        if self._driver is None:
            with self._lock:
                if self._driver is None:
                    from neo4j import GraphDatabase

                    self._driver = GraphDatabase.driver(self._uri, auth=self._auth)
        return self._driver

    def ensure_schema(self) -> None:
        """Create the per-label ``~id`` uniqueness constraints and the Embedding lookup index (idempotent)."""
        if self._schema_ready:
            return
        driver = self._get_driver()
        for label in ID_LABELS:
            driver.execute_query(
                f"CREATE CONSTRAINT coa_{label.lower()}_id IF NOT EXISTS FOR (n:{label}) REQUIRE n.`~id` IS UNIQUE",
                database_=self._database,
            )
        driver.execute_query(
            "CREATE INDEX coa_embedding_scope IF NOT EXISTS FOR (e:Embedding) "
            "ON (e.namespace, e.ontology_id, e.entity_type)",
            database_=self._database,
        )
        self._schema_ready = True

    def query(self, query: str, params: dict | None = None) -> dict:
        """Run one Neptune-flavoured openCypher statement and return ``{"results": [row, ...]}``."""
        self.ensure_schema()
        records, _, _ = self._get_driver().execute_query(
            translate_neptune_cypher(query), params or {}, database_=self._database
        )
        return {"results": [record.data() for record in records]}

    def health(self) -> bool:
        """Whether the server answers a trivial query."""
        records, _, _ = self._get_driver().execute_query("RETURN 1 AS ok", database_=self._database)
        return bool(records)

    def close(self) -> None:
        """Close the driver, if one was opened."""
        if self._driver is not None:
            self._driver.close()
            self._driver = None


@cache
def default_client() -> CypherClient:
    """The process-wide client the ``COA_CYPHER_*`` environment configures."""
    return CypherClient.from_env()
