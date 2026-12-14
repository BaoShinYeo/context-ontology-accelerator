# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for coa_common.secrets and the on-prem secret-binding path."""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import boto3
import hvac.exceptions as hvac_exc
import pytest
import requests
from coa_common import secret_binding
from coa_common.secrets import (
    AwsSecretsManagerProvider,
    OpenBaoProvider,
    SecretsProviderError,
    get_secrets_provider,
    openbao_path,
)
from moto import mock_aws

pytestmark = pytest.mark.unit

NS = "3f2b8c1e-4d5a-4e6f-8a7b-9c0d1e2f3a4b"
OTHER_NS = "7a6b5c4d-3e2f-4a1b-9c8d-7e6f5a4b3c2d"


@pytest.fixture
def onprem(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COA_PLATFORM", "onprem")
    monkeypatch.setenv("COA_OPENBAO_ADDR", "http://openbao:8200")
    monkeypatch.setenv("COA_OPENBAO_TOKEN", "root")


def _bao(data: dict[str, str] | None = None, custom: dict[str, str] | None = None) -> MagicMock:
    client = MagicMock()
    client.secrets.kv.v2.read_secret_version.return_value = {"data": {"data": data or {}}}
    client.secrets.kv.v2.read_secret_metadata.return_value = {"data": {"custom_metadata": custom}}
    return client


class TestAwsProvider:
    @mock_aws
    def test_reads_value_and_tags(self) -> None:
        sm = boto3.client("secretsmanager", region_name="us-east-1")
        arn = sm.create_secret(
            Name="db",
            SecretString=json.dumps({"username": "u", "password": "p"}),
            Tags=[{"Key": "coa:namespace", "Value": NS}],
        )["ARN"]
        provider = AwsSecretsManagerProvider(region="us-east-1")
        assert json.loads(provider.get_secret_string(arn)) == {"username": "u", "password": "p"}
        assert provider.get_binding_metadata(arn) == {"coa:namespace": NS}

    def test_binary_secret_rejected(self) -> None:
        client = MagicMock()
        client.get_secret_value.return_value = {"SecretBinary": b"x"}
        with pytest.raises(ValueError, match="binary"):
            AwsSecretsManagerProvider(client=client).get_secret_string("s")

    def test_default_factory_is_aws(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("COA_PLATFORM", raising=False)
        assert isinstance(get_secrets_provider(region="eu-west-1"), AwsSecretsManagerProvider)


class TestOpenBaoProvider:
    @pytest.mark.parametrize(
        ("secret_id", "path"),
        [
            ("coa/sources/pg", "coa/sources/pg"),
            ("/coa/pg/", "coa/pg"),
            ("arn:aws:secretsmanager:local:000000000000:secret:coa/sources/pg", "coa/sources/pg"),
        ],
    )
    def test_path_mapping(self, secret_id: str, path: str) -> None:
        assert openbao_path(secret_id) == path

    def test_reads_kv2_value_and_custom_metadata(self) -> None:
        client = _bao({"username": "u", "password": "p"}, {"coa:namespace": NS})
        provider = OpenBaoProvider(client, mount="kv")
        assert json.loads(provider.get_secret_string("a/b")) == {"username": "u", "password": "p"}
        assert provider.get_binding_metadata("a/b") == {"coa:namespace": NS}
        client.secrets.kv.v2.read_secret_version.assert_called_once_with(
            path="a/b", mount_point="kv", raise_on_deleted_version=True
        )
        client.secrets.kv.v2.read_secret_metadata.assert_called_once_with(path="a/b", mount_point="kv")

    def test_missing_custom_metadata_is_empty(self) -> None:
        assert OpenBaoProvider(_bao()).get_binding_metadata("a") == {}

    @pytest.mark.parametrize(
        ("exc", "reason", "retryable"),
        [
            (hvac_exc.InvalidPath(), "not-found", False),
            (hvac_exc.Forbidden(), "access-denied", False),
            (hvac_exc.Unauthorized(), "access-denied", False),
            (hvac_exc.InternalServerError(), "unavailable", True),
            (hvac_exc.VaultDown(), "unavailable", True),
            (requests.ConnectionError(), "unavailable", True),
        ],
    )
    def test_error_mapping(self, exc: Exception, reason: str, retryable: bool) -> None:
        client = MagicMock()
        client.secrets.kv.v2.read_secret_metadata.side_effect = exc
        with pytest.raises(SecretsProviderError) as info:
            OpenBaoProvider(client).get_binding_metadata("a")
        assert info.value.reason == reason
        assert info.value.retryable is retryable

    def test_from_env_token(self, onprem: None, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("COA_OPENBAO_MOUNT", "kv")
        with patch("hvac.Client") as cls:
            provider = get_secrets_provider()
        assert isinstance(provider, OpenBaoProvider)
        cls.assert_called_once_with(url="http://openbao:8200")
        assert cls.return_value.token == "root"
        assert provider._mount == "kv"

    def test_from_env_kubernetes(self, onprem: None, monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
        monkeypatch.delenv("COA_OPENBAO_TOKEN")
        monkeypatch.setenv("COA_OPENBAO_K8S_ROLE", "coa-serve")
        sa = tmp_path / "token"
        sa.write_text("jwt-value\n")
        monkeypatch.setattr("coa_common.secrets.K8S_SA_TOKEN_PATH", str(sa))
        with patch("hvac.Client") as cls:
            provider = OpenBaoProvider.from_env()
        cls.return_value.auth.kubernetes.login.assert_called_once_with(role="coa-serve", jwt="jwt-value")
        assert provider._mount == "secret"

    def test_from_env_requires_auth(self, onprem: None, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("COA_OPENBAO_TOKEN")
        with pytest.raises(ValueError, match="COA_OPENBAO_TOKEN"):
            OpenBaoProvider.from_env()

    def test_from_env_requires_addr(self, onprem: None, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("COA_OPENBAO_ADDR")
        with pytest.raises(ValueError, match="COA_OPENBAO_ADDR"):
            OpenBaoProvider.from_env()


class TestOnpremBinding:
    def _check(self, provider: object, secret_id: str = "coa/pg") -> secret_binding.BindingVerdict:
        with patch("coa_common.secret_binding.get_secrets_provider", return_value=provider):
            return secret_binding.check_secret_namespace_binding(secret_id, NS)

    def test_bound_without_sts(self, onprem: None) -> None:
        provider = OpenBaoProvider(_bao(custom={secret_binding.NAMESPACE_TAG_KEY: f"{OTHER_NS} {NS}"}))
        with patch("coa_common.secret_binding.deployment_account_id") as sts:
            verdict = self._check(provider)
        assert verdict.ok and verdict.reason == "bound"
        sts.assert_not_called()

    def test_arn_shaped_id_is_not_cross_account(self, onprem: None) -> None:
        verdict = self._check(OpenBaoProvider(_bao(custom={})), "arn:aws:secretsmanager:x:123456789012:secret:coa/pg")
        assert not verdict.ok and verdict.reason == "tag-absent"

    def test_not_listed(self, onprem: None) -> None:
        verdict = self._check(OpenBaoProvider(_bao(custom={secret_binding.NAMESPACE_TAG_KEY: OTHER_NS})))
        assert not verdict.ok and verdict.reason == "not-listed"

    @pytest.mark.parametrize(("exc", "retryable"), [(hvac_exc.Forbidden(), False), (hvac_exc.VaultDown(), True)])
    def test_unverifiable(self, onprem: None, exc: Exception, retryable: bool) -> None:
        client = MagicMock()
        client.secrets.kv.v2.read_secret_metadata.side_effect = exc
        verdict = self._check(OpenBaoProvider(client))
        assert not verdict.ok and verdict.reason == "unverifiable"
        assert verdict.retryable is retryable
