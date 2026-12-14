# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Seed the built-in roles and the IdP group mappings (on-prem bootstrap step).

    python -m coa_control_plane.authorization.seed

On AWS the authnz stack writes these rows with deploy-time custom resources
(infra/lib/stacks/foundation/authnz-stack.ts). On-prem the app chart's
bootstrap Job runs this module instead. It writes the same items:

- one row per built-in role in ``ROLES_TABLE_NAME`` with its Cedar policy from
  ``coa_authorization/seed``;
- one platform-scoped grant per ``CLAIMS_MAPPINGS`` entry (``[{"groupValue":
  "Admin", "mappedRoles": ["platform-admin"]}]``) in
  ``RESOURCE_ROLE_MAPPINGS_TABLE_NAME``.

Every write is a put, so re-running it is safe and refreshes the policies.
"""

from __future__ import annotations

import json
import os
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib import resources
from typing import Any

import structlog
from coa_common.authnz_types import PrincipalType, ResourceType
from coa_common.dao.base import DatastoreDAO
from coa_common.dao.factory import build_dao
from coa_common.principal_keys import sanitize_principal_key

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class BuiltInRole:
    """A role the platform defines, with the Cedar file holding its policy."""

    role_id: str
    name: str
    scope: str
    description: str
    file: str


BUILT_IN_ROLES: tuple[BuiltInRole, ...] = (
    BuiltInRole(
        "platform-admin",
        "Platform Admin",
        "GLOBAL",
        "Full access to all resources across all namespaces",
        "global_admin.cedar",
    ),
    BuiltInRole(
        "platform-viewer", "Platform Viewer", "GLOBAL", "Read-only access across all namespaces", "global_viewer.cedar"
    ),
    BuiltInRole(
        "namespace-owner", "Namespace Owner", "NAMESPACE", "Full control within a namespace", "namespace_owner.cedar"
    ),
    BuiltInRole(
        "data-steward",
        "Data Steward",
        "NAMESPACE",
        "Manage data sources, ontologies, metrics, and documents within a namespace",
        "namespace_data_steward.cedar",
    ),
    BuiltInRole(
        "data-analyst",
        "Data Analyst",
        "NAMESPACE",
        "Query and read access within a namespace",
        "namespace_data_analyst.cedar",
    ),
    BuiltInRole(
        "namespace-maintainer",
        "Namespace Maintainer",
        "NAMESPACE",
        "Full control within a namespace",
        "namespace_maintainer.cedar",
    ),
    BuiltInRole("default", "Default", "GLOBAL", "Default policy applied to all authenticated users", "default.cedar"),
)


def role_item(role: BuiltInRole, cedar_policy: str, now: str) -> dict[str, Any]:
    """The Roles-table item for a built-in role."""
    return {
        "PK": "GLOBAL" if role.scope == "GLOBAL" else "NAMESPACE_TEMPLATE",
        "SK": f"ROLE#{role.role_id}",
        "name": role.name,
        "description": role.description,
        "isBuiltIn": True,
        "cedarPolicy": cedar_policy,
        "scope": role.scope,
        "createdAt": now,
        "updatedAt": now,
    }


def group_mapping_item(group: str, role_id: str, now: str) -> dict[str, Any]:
    """The platform-wide grant of ``role_id`` to IdP group ``group``."""
    platform = ResourceType.PLATFORM.value
    group_type = PrincipalType.GROUP.value
    group_key = sanitize_principal_key(group)
    return {
        "PK": f"{platform}::GLOBAL#{group_type}::{group_key}",
        "SK": f"ROLE#{role_id}",
        "resourceType": platform,
        "resourceId": "GLOBAL",
        "principalType": group_type,
        "principalId": group,
        "role": role_id,
        "principalKey": f"{group_type}::{group_key}",
        "resourceRoleKey": f"{platform}::GLOBAL#ROLE#{role_id}",
        "namespaceKey": "NS#GLOBAL",
        "principalRoleKey": f"{group_type}::{group_key}#ROLE#{role_id}",
        "grantedBy": "system",
        "grantedAt": now,
    }


def claims_mappings(raw: str) -> list[tuple[str, str]]:
    """``(group, role)`` pairs from the ``CLAIMS_MAPPINGS`` JSON list."""
    pairs = []
    for mapping in json.loads(raw or "[]"):
        for role_id in mapping.get("mappedRoles", []):
            pairs.append((str(mapping["groupValue"]), str(role_id)))
    return pairs


def seed(roles_dao: DatastoreDAO, mappings_dao: DatastoreDAO, mappings: list[tuple[str, str]]) -> None:
    """Write every built-in role and group mapping."""
    now = datetime.now(UTC).isoformat()
    seed_dir = resources.files("coa_authorization") / "seed"
    for role in BUILT_IN_ROLES:
        roles_dao.put(role_item(role, (seed_dir / role.file).read_text(), now), auto_timestamp=False)
    for group, role_id in mappings:
        mappings_dao.put(group_mapping_item(group, role_id, now), auto_timestamp=False)
    logger.info("authorization_seeded", roles=len(BUILT_IN_ROLES), group_mappings=len(mappings))


def main() -> int:
    """Seed from the env contract (table names, ``CLAIMS_MAPPINGS``)."""
    from coa_common.logging import setup_logging

    setup_logging(os.environ.get("LOG_LEVEL", "INFO"))
    region = os.environ.get("AWS_REGION")
    seed(
        build_dao(os.environ["ROLES_TABLE_NAME"], region=region),
        build_dao(os.environ["RESOURCE_ROLE_MAPPINGS_TABLE_NAME"], region=region),
        claims_mappings(os.environ.get("CLAIMS_MAPPINGS", "")),
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
