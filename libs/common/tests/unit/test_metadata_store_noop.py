# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The on-prem no-op metadata store."""

from __future__ import annotations

import pytest
from coa_common.metadata_store.noop import NoopMetadataStoreClient, onprem_metadata_store

pytestmark = pytest.mark.unit


def test_aws_gets_no_store(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("COA_PLATFORM", raising=False)
    assert onprem_metadata_store() is None


def test_onprem_gets_the_noop_store_even_with_openmetadata_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    monkeypatch.setenv("COA_OPENMETADATA_URL", "http://openmetadata:8585/api")
    assert isinstance(onprem_metadata_store(), NoopMetadataStoreClient)


def test_writes_succeed_and_reads_find_nothing() -> None:
    store = NoopMetadataStoreClient()
    project = store.create_project(name="ns")
    asset = store.create_asset(project_id=project.project_id, name="t", type_identifier="x")
    assert asset.project_id == project.project_id
    assert store.create_asset_revision(asset_id=asset.asset_id, name="t").asset_id == asset.asset_id
    assert store.search_assets(project_id=project.project_id, search_text="t").items == []
    assert store.get_asset_forms(asset_id=asset.asset_id)["formsOutput"] == []
    store.create_project_membership(project_id=project.project_id, user_identifier="u")
    store.delete_asset(asset_id=asset.asset_id)
    store.delete_project(project_id=project.project_id)
