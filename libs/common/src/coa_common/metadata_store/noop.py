# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A metadata store that keeps nothing, for on-prem deployments without a catalog.

On ``COA_PLATFORM=onprem`` there is no DataZone / SMUS, and the OpenMetadata
backend is not implemented yet. :func:`build_metadata_store` returns this
client there: writes succeed without storing anything (each logs once), and
reads find nothing, so features that only mirror metadata into the catalog
keep working and catalog-backed lookups fall back to their empty-catalog path.
"""

from __future__ import annotations

import os
import uuid
from typing import Any

import structlog

from coa_common.platform import is_onprem

from .base import AssetResult, MetadataStoreClient, ProjectResult, SearchResult

logger = structlog.get_logger(__name__)

OPENMETADATA_URL_ENV = "COA_OPENMETADATA_URL"

_logged: set[str] = set()


def _log_once(operation: str) -> None:
    if operation not in _logged:
        _logged.add(operation)
        logger.info("metadata_store_disabled", operation=operation, reason="no metadata catalog on onprem")


class NoopMetadataStoreClient(MetadataStoreClient):
    """Accepts every write and finds nothing."""

    def create_project(self, *, name: str, description: str = "", project_profile_id: str = "") -> ProjectResult:
        """Return a project with a fresh ID; nothing is stored."""
        _log_once("create_project")
        return ProjectResult(project_id=f"noop-{uuid.uuid4().hex[:12]}", name=name)

    def delete_project(self, *, project_id: str) -> None:
        """Nothing to delete."""
        _log_once("delete_project")

    def create_asset(
        self,
        *,
        project_id: str,
        name: str,
        type_identifier: str,
        description: str = "",
        forms_input: list[dict[str, str]] | None = None,
    ) -> AssetResult:
        """Return an asset with a fresh ID; nothing is stored."""
        _log_once("create_asset")
        return AssetResult(asset_id=f"noop-{uuid.uuid4().hex[:12]}", name=name, project_id=project_id)

    def create_asset_revision(
        self,
        *,
        asset_id: str,
        name: str,
        description: str = "",
        forms_input: list[dict[str, str]] | None = None,
    ) -> AssetResult:
        """Return the asset unchanged; nothing is stored."""
        _log_once("create_asset_revision")
        return AssetResult(asset_id=asset_id, name=name, project_id="")

    def delete_asset(self, *, asset_id: str) -> None:
        """Nothing to delete."""
        _log_once("delete_asset")

    def search_assets(
        self,
        *,
        project_id: str,
        search_text: str,
        max_results: int = 50,
        next_token: str | None = None,
        include_forms: bool = False,
        search_in_attributes: list[str] | None = None,
    ) -> SearchResult:
        """Find nothing."""
        _log_once("search_assets")
        return SearchResult(items=[])

    def get_asset_forms(self, *, asset_id: str) -> dict[str, Any]:
        """An asset with no forms."""
        _log_once("get_asset_forms")
        return {"id": asset_id, "formsOutput": []}

    def create_project_membership(
        self, *, project_id: str, user_identifier: str, designation: str = "PROJECT_CONTRIBUTOR"
    ) -> None:
        """Nothing to record."""
        _log_once("create_project_membership")


def onprem_metadata_store() -> MetadataStoreClient | None:
    """The metadata store on onprem (the no-op client), or None on AWS.

    Call sites build their SMUS client when this returns None.
    """
    if not is_onprem():
        return None
    if os.environ.get(OPENMETADATA_URL_ENV, "").strip():
        logger.warning(
            "openmetadata_not_implemented",
            reason=f"{OPENMETADATA_URL_ENV} is set but the OpenMetadata client is not implemented; using no-op",
        )
    return NoopMetadataStoreClient()
