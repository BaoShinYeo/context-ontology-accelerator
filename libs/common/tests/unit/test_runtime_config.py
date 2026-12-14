# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for coa_common.runtime_config."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import boto3
import pytest
from botocore.exceptions import ClientError
from coa_common.runtime_config import (
    EnvConfigProvider,
    ParameterNotFoundError,
    SsmConfigProvider,
    get_config_provider,
    param_env_var,
)
from moto import mock_aws

pytestmark = pytest.mark.unit


class TestSsm:
    @mock_aws
    def test_reads_and_maps_not_found(self) -> None:
        boto3.client("ssm", region_name="us-east-1").put_parameter(Name="/coa/dev/x", Value="v", Type="String")
        provider = SsmConfigProvider(region="us-east-1")
        assert provider.get_parameter("/coa/dev/x") == "v"
        with pytest.raises(ParameterNotFoundError):
            provider.get_parameter("/coa/dev/missing")

    def test_other_errors_propagate(self) -> None:
        client = MagicMock()
        client.get_parameter.side_effect = ClientError(
            {"Error": {"Code": "AccessDeniedException", "Message": ""}}, "GetParameter"
        )
        with pytest.raises(ClientError):
            SsmConfigProvider(client=client).get_parameter("/x")

    def test_default_factory_is_ssm(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("COA_PLATFORM", raising=False)
        assert isinstance(get_config_provider(client=MagicMock()), SsmConfigProvider)


class TestEnv:
    def test_env_var_name(self) -> None:
        assert param_env_var("/coa/dev/guardrail-id") == "COA_PARAM_COA_DEV_GUARDRAIL_ID"

    def test_env_overrides_file(self, tmp_path: Path) -> None:
        cfg = tmp_path / "c.json"
        cfg.write_text(json.dumps({"/a/b": "from-file", "/a/c": "file-only", "/a/n": 5, "/a/o": {"k": 1}}))
        provider = EnvConfigProvider(str(cfg), environ={"COA_PARAM_A_B": "from-env"})
        assert provider.get_parameter("/a/b") == "from-env"
        assert provider.get_parameter("/a/c") == "file-only"
        assert provider.get_parameter("/a/n") == "5"
        assert json.loads(provider.get_parameter("/a/o")) == {"k": 1}

    def test_empty_env_value_is_set(self) -> None:
        assert EnvConfigProvider(environ={"COA_PARAM_X": ""}).get_parameter("x") == ""

    def test_missing(self) -> None:
        with pytest.raises(ParameterNotFoundError):
            EnvConfigProvider(environ={}).get_parameter("/nope")

    def test_file_must_be_object(self, tmp_path: Path) -> None:
        cfg = tmp_path / "c.json"
        cfg.write_text("[1]")
        with pytest.raises(ValueError, match="JSON object"):
            EnvConfigProvider(str(cfg), environ={})

    def test_onprem_factory_reads_config_file(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        cfg = tmp_path / "c.json"
        cfg.write_text(json.dumps({"/p": "v"}))
        monkeypatch.setenv("COA_PLATFORM", "onprem")
        monkeypatch.setenv("COA_CONFIG_FILE", str(cfg))
        client = MagicMock()
        provider = get_config_provider(client=client)
        assert isinstance(provider, EnvConfigProvider)
        assert provider.get_parameter("/p") == "v"
        client.get_parameter.assert_not_called()
