# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The on-prem built-in role and group-mapping seeder."""

from __future__ import annotations

from typing import Any

import pytest
from coa_control_plane.authorization import seed

pytestmark = pytest.mark.unit


class _Dao:
    def __init__(self) -> None:
        self.items: list[dict[str, Any]] = []

    def put(self, item: dict[str, Any], *, auto_timestamp: bool = True) -> None:
        self.items.append(item)


def test_claims_mappings_expand_every_role() -> None:
    raw = '[{"groupValue": "Admin", "mappedRoles": ["platform-admin"]}, {"groupValue": "V", "mappedRoles": ["a", "b"]}]'
    assert seed.claims_mappings(raw) == [("Admin", "platform-admin"), ("V", "a"), ("V", "b")]
    assert seed.claims_mappings("") == []


def test_seed_writes_roles_with_policies_and_group_grants() -> None:
    roles, mappings = _Dao(), _Dao()
    seed.seed(roles, mappings, [("Admin", "platform-admin")])

    by_sk = {item["SK"]: item for item in roles.items}
    assert set(by_sk) == {f"ROLE#{r.role_id}" for r in seed.BUILT_IN_ROLES}
    assert by_sk["ROLE#platform-admin"]["PK"] == "GLOBAL"
    assert by_sk["ROLE#data-steward"]["PK"] == "NAMESPACE_TEMPLATE"
    assert all(item["cedarPolicy"].strip() for item in roles.items)

    (grant,) = mappings.items
    assert grant["PK"] == "Platform::GLOBAL#Group::Admin"
    assert grant["SK"] == "ROLE#platform-admin"
    assert grant["principalKey"] == "Group::Admin"
    assert grant["resourceRoleKey"] == "Platform::GLOBAL#ROLE#platform-admin"
