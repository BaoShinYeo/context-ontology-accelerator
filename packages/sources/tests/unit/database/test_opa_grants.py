# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for the OPA grants publisher (on-prem Lake Formation replacement)."""

from __future__ import annotations

import io
import json
import urllib.error
from unittest.mock import MagicMock

import pytest
from coa_sources.database import opa_grants

_OPA = "http://opa:8181/"


class FakeOpener:
    def __init__(self, status: int = 204, error: Exception | None = None):
        self.status = status
        self.error = error
        self.requests: list = []

    def __call__(self, request, timeout):
        self.requests.append(request)
        if self.error is not None:
            raise self.error
        response = MagicMock(status=self.status)
        response.__enter__.return_value = response
        return response


@pytest.mark.unit
class TestPublish:
    def test_puts_the_grant_document_under_the_namespace_and_source(self):
        opener = FakeOpener()
        assert opa_grants.publish_source_grant(
            namespace_id="tenant-a",
            source_id="src-1",
            catalog="CoaDevDs_A",
            schemas=["Sales", "public", "sales", ""],
            opa_url=_OPA,
            opener=opener,
        )
        (request,) = opener.requests
        assert request.get_method() == "PUT"
        assert request.full_url == "http://opa:8181/v1/data/coa/trino/grants/tenant-a/src-1"
        assert json.loads(request.data) == {"catalog": "coadevds_a", "schemas": ["public", "sales"]}

    def test_path_segments_are_escaped(self):
        opener = FakeOpener()
        opa_grants.publish_source_grant(
            namespace_id="ns", source_id="../x", catalog="c", schemas=["s"], opa_url=_OPA, opener=opener
        )
        assert opener.requests[0].full_url.endswith("/grants/ns/..%2Fx")

    def test_nothing_to_grant_is_not_a_grant(self):
        opener = FakeOpener()
        assert not opa_grants.publish_source_grant(
            namespace_id="ns", source_id="s", catalog="c", schemas=[], opa_url=_OPA, opener=opener
        )
        assert opener.requests == []

    @pytest.mark.parametrize(
        "opener",
        [
            FakeOpener(status=500),
            FakeOpener(error=urllib.error.HTTPError("u", 400, "bad", {}, io.BytesIO())),
            FakeOpener(error=urllib.error.URLError("refused")),
        ],
    )
    def test_failures_return_false(self, opener):
        assert not opa_grants.publish_source_grant(
            namespace_id="ns", source_id="s", catalog="c", schemas=["x"], opa_url=_OPA, opener=opener
        )

    def test_missing_opa_url_returns_false(self, monkeypatch):
        monkeypatch.delenv("COA_OPA_URL", raising=False)
        assert not opa_grants.publish_source_grant(
            namespace_id="ns", source_id="s", catalog="c", schemas=["x"], opener=FakeOpener()
        )

    def test_reads_coa_opa_url(self, monkeypatch):
        monkeypatch.setenv("COA_OPA_URL", "https://opa.svc:8181")
        opener = FakeOpener(status=200)
        assert opa_grants.publish_source_grant(
            namespace_id="ns", source_id="s", catalog="c", schemas=["x"], opener=opener
        )
        assert opener.requests[0].full_url.startswith("https://opa.svc:8181/v1/data/")


@pytest.mark.unit
class TestRevoke:
    @pytest.mark.parametrize("status", [204, 200])
    def test_deletes_the_grant(self, status):
        opener = FakeOpener(status=status)
        assert opa_grants.revoke_source_grant(namespace_id="ns", source_id="s", opa_url=_OPA, opener=opener)
        assert opener.requests[0].get_method() == "DELETE"

    def test_an_absent_grant_counts_as_revoked(self):
        opener = FakeOpener(error=urllib.error.HTTPError("u", 404, "missing", {}, io.BytesIO()))
        assert opa_grants.revoke_source_grant(namespace_id="ns", source_id="s", opa_url=_OPA, opener=opener)

    def test_a_server_error_is_reported(self):
        assert not opa_grants.revoke_source_grant(
            namespace_id="ns", source_id="s", opa_url=_OPA, opener=FakeOpener(status=503)
        )
