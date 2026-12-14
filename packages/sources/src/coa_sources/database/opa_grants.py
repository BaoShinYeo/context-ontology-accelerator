# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Publish per-namespace Trino read grants to OPA (on-prem Lake Formation replacement).

The AWS path grants the serve role Lake Formation DESCRIBE on each discovered
schema of a source's catalog and SELECT/DESCRIBE on all its tables
(``glue_connection_provisioner.grant_consumer_select`` /
``grant_consumer_select_native``), and revokes on delete. On-prem the same
grant is a document in OPA's data API, read by ``deploy/opa/trino/trino.rego``:

    PUT    {COA_OPA_URL}/v1/data/coa/trino/grants/{namespace}/{source id}
           {"catalog": "<catalog>", "schemas": ["<schema>", ...]}
    DELETE (same path) on source delete

Like the LF calls, publish and revoke are best-effort and return False rather
than raise, so ``queryable`` can be gated on the grant and a re-scan re-applies it.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable
from typing import Any

import structlog

logger = structlog.get_logger(__name__)

_GRANTS_PATH = "v1/data/coa/trino/grants"
_TIMEOUT_S = 10

Opener = Callable[..., Any]


def _grant_url(namespace_id: str, source_id: str, opa_url: str | None) -> str:
    base = (opa_url or os.environ.get("COA_OPA_URL") or "").rstrip("/")
    if not base:
        raise ValueError("COA_OPA_URL is required when COA_PLATFORM=onprem")
    ns = urllib.parse.quote(namespace_id, safe="")
    sid = urllib.parse.quote(source_id, safe="")
    return f"{base}/{_GRANTS_PATH}/{ns}/{sid}"


def _send(method: str, url: str, body: bytes | None, opener: Opener) -> int:
    request = urllib.request.Request(url, data=body, method=method, headers={"Content-Type": "application/json"})
    try:
        with opener(request, timeout=_TIMEOUT_S) as response:
            return int(response.status)
    except urllib.error.HTTPError as exc:
        return int(exc.code)


def publish_source_grant(
    *,
    namespace_id: str,
    source_id: str,
    catalog: str,
    schemas: Iterable[str],
    opa_url: str | None = None,
    opener: Opener = urllib.request.urlopen,
) -> bool:
    """Grant ``namespace_id`` SELECT/DESCRIBE on ``catalog``'s ``schemas``; True when OPA stored it."""
    names = sorted({s.lower() for s in schemas if s})
    if not catalog or not names:
        logger.info("opa_grant_skipped", namespace_id=namespace_id, source_id=source_id, has_catalog=bool(catalog))
        return False
    try:
        url = _grant_url(namespace_id, source_id, opa_url)
        status = _send("PUT", url, json.dumps({"catalog": catalog.lower(), "schemas": names}).encode(), opener)
    except Exception as exc:
        logger.warning("opa_grant_failed", namespace_id=namespace_id, source_id=source_id, error=type(exc).__name__)
        return False
    if status not in (200, 204):
        logger.warning("opa_grant_failed", namespace_id=namespace_id, source_id=source_id, status=status)
        return False
    logger.info("opa_grant_published", namespace_id=namespace_id, source_id=source_id, catalog=catalog, schemas=names)
    return True


def revoke_source_grant(
    *,
    namespace_id: str,
    source_id: str,
    opa_url: str | None = None,
    opener: Opener = urllib.request.urlopen,
) -> bool:
    """Remove the source's grant; a grant OPA does not hold counts as revoked."""
    try:
        status = _send("DELETE", _grant_url(namespace_id, source_id, opa_url), None, opener)
    except Exception as exc:
        logger.warning("opa_revoke_failed", namespace_id=namespace_id, source_id=source_id, error=type(exc).__name__)
        return False
    if status not in (200, 204, 404):
        logger.warning("opa_revoke_failed", namespace_id=namespace_id, source_id=source_id, status=status)
        return False
    logger.info("opa_grant_revoked", namespace_id=namespace_id, source_id=source_id)
    return True
