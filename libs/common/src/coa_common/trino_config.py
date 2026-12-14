# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Trino connection settings for the on-prem profile.

Trino replaces Athena on ``COA_PLATFORM=onprem``. The serve executor, source
registration (dynamic catalogs) and the OPA grants publisher all address the
same coordinator, so the env contract and the namespace identity live here:

- ``COA_TRINO_HOST``, ``COA_TRINO_PORT`` (8080), ``COA_TRINO_USER``,
  ``COA_TRINO_HTTP_SCHEME`` (http), ``COA_TRINO_PASSWORD`` (optional).
- Queries run as the namespace user ``coa-ns-{namespace}``; with password
  authentication ``COA_TRINO_USER`` is the authenticated principal and Trino's
  OPA access control must allow it to impersonate ``coa-ns-*``.

The ``trino`` client is imported lazily by :func:`connect`; it ships in the
``onprem`` extra of the packages that call it.
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from coa_common.constants import validate_namespace_name

NAMESPACE_USER_PREFIX = "coa-ns-"
"""Session-user prefix the OPA policy (``deploy/opa/trino``) maps back to a namespace."""

TRINO_CATALOG_ATTRIBUTE = "trinoCatalogName"
"""Source-row attribute naming the dynamic catalog registration created; DROP CATALOG keys off it.

Registration also records the name in ``athenaDataCatalogName``, the attribute
serve's namespace scope and cross-source qualifier read as "the source's catalog".
"""

_CATALOG_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,127}$")


@dataclass(frozen=True)
class TrinoSettings:
    """Coordinator address and service credentials."""

    host: str
    port: int = 8080
    user: str = "coa"
    http_scheme: str = "http"
    password: str = field(default="", repr=False)

    @classmethod
    def from_env(cls) -> TrinoSettings:
        """Read the ``COA_TRINO_*`` env contract.

        Raises:
            ValueError: ``COA_TRINO_HOST`` is unset, or the scheme is not http/https.
        """
        host = os.environ.get("COA_TRINO_HOST", "").strip()
        if not host:
            raise ValueError("COA_TRINO_HOST is required when COA_PLATFORM=onprem")
        scheme = os.environ.get("COA_TRINO_HTTP_SCHEME", "http").strip().lower() or "http"
        if scheme not in ("http", "https"):
            raise ValueError(f"COA_TRINO_HTTP_SCHEME must be http or https, got {scheme!r}")
        return cls(
            host=host,
            port=int(os.environ.get("COA_TRINO_PORT", "8080")),
            user=os.environ.get("COA_TRINO_USER", "coa").strip() or "coa",
            http_scheme=scheme,
            password=os.environ.get("COA_TRINO_PASSWORD", ""),
        )


def namespace_user(namespace: str) -> str:
    """Return the Trino session user a namespace's queries run as."""
    validate_namespace_name(namespace)
    return f"{NAMESPACE_USER_PREFIX}{namespace}"


def validate_catalog_name(name: str) -> str:
    """Return ``name`` when it is a safe unquoted Trino catalog identifier.

    Catalog names are interpolated into ``CREATE CATALOG`` / ``DROP CATALOG``,
    which take no bind parameters.
    """
    if not _CATALOG_NAME_RE.fullmatch(name):
        raise ValueError(f"invalid Trino catalog name: {name!r}")
    return name


def connect(
    settings: TrinoSettings,
    *,
    user: str | None = None,
    catalog: str | None = None,
    schema: str | None = None,
    client_tags: Iterable[str] = (),
    session_properties: Mapping[str, str] | None = None,
    request_timeout: float | None = None,
    source: str = "coa",
) -> Any:
    """Open a ``trino.dbapi`` connection; the session user defaults to the service principal."""
    from trino.auth import BasicAuthentication
    from trino.dbapi import connect as trino_connect

    kwargs: dict[str, Any] = {
        "host": settings.host,
        "port": settings.port,
        "user": user or settings.user,
        "http_scheme": settings.http_scheme,
        "source": source,
        "client_tags": list(client_tags),
        "session_properties": dict(session_properties or {}),
    }
    if settings.password:
        kwargs["auth"] = BasicAuthentication(settings.user, settings.password)
    if catalog:
        kwargs["catalog"] = catalog
    if schema:
        kwargs["schema"] = schema
    if request_timeout is not None:
        kwargs["request_timeout"] = request_timeout
    return trino_connect(**kwargs)
