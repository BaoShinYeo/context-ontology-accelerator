# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from coa_common.platform import PLATFORM_ENV, Platform, get_platform, is_onprem

pytestmark = pytest.mark.unit


def test_defaults_to_aws(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(PLATFORM_ENV, raising=False)
    assert get_platform() is Platform.AWS
    assert not is_onprem()


@pytest.mark.parametrize("value", ["onprem", " ONPREM ", "OnPrem"])
def test_onprem_is_case_and_space_insensitive(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv(PLATFORM_ENV, value)
    assert get_platform() is Platform.ONPREM
    assert is_onprem()


def test_unknown_value_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(PLATFORM_ENV, "on-prem")
    with pytest.raises(ValueError, match="COA_PLATFORM"):
        get_platform()
