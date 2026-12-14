# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Runtime parameter lookup: SSM Parameter Store or env vars + a JSON file.

:func:`get_config_provider` returns the backend for ``COA_PLATFORM``. Callers
pass the same parameter name they would pass to SSM ``GetParameter``.

On onprem a name resolves, first match wins, from:

1. the environment variable ``COA_PARAM_<NAME>``, where ``<NAME>`` is the
   parameter name upper-cased with each run of non-alphanumerics replaced by
   ``_`` (``/coa/dev/guardrail-id`` → ``COA_PARAM_COA_DEV_GUARDRAIL_ID``);
2. the top-level key equal to the exact parameter name in the JSON object at
   ``COA_CONFIG_FILE``.

A missing parameter raises :class:`ParameterNotFoundError` on both backends.
Any other SSM failure propagates as the botocore error it always was.
"""

from __future__ import annotations

import json
import os
import re
from typing import Any, Protocol

import boto3
from botocore.exceptions import ClientError

from .aws_config import sync_boto_config
from .config import resolve_region
from .platform import is_onprem

CONFIG_FILE_ENV = "COA_CONFIG_FILE"
PARAM_ENV_PREFIX = "COA_PARAM_"


class ParameterNotFoundError(LookupError):
    """The named parameter is not set."""


class ConfigProvider(Protocol):
    """Read access to runtime parameters."""

    def get_parameter(self, name: str) -> str:
        """Return the parameter's value or raise :class:`ParameterNotFoundError`."""
        ...


class SsmConfigProvider:
    """SSM Parameter Store ``GetParameter``."""

    def __init__(self, region: str | None = None, client: Any = None):
        """Use ``client`` when given, else a client in ``region``."""
        self._client = client or boto3.client("ssm", region_name=region or resolve_region(), config=sync_boto_config())

    def get_parameter(self, name: str) -> str:
        """GetParameter; ``ParameterNotFound`` maps to :class:`ParameterNotFoundError`."""
        try:
            return str(self._client.get_parameter(Name=name)["Parameter"]["Value"])
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ParameterNotFound":
                raise ParameterNotFoundError(name) from exc
            raise


def param_env_var(name: str) -> str:
    """Environment variable that overrides parameter ``name`` on onprem."""
    return PARAM_ENV_PREFIX + re.sub(r"[^A-Za-z0-9]+", "_", name).strip("_").upper()


class EnvConfigProvider:
    """``COA_PARAM_*`` environment variables over a JSON file."""

    def __init__(self, config_file: str | None = None, environ: dict[str, str] | None = None):
        """Read ``config_file`` (default ``$COA_CONFIG_FILE``) once; look names up in ``environ``."""
        self._environ = os.environ if environ is None else environ
        path = config_file if config_file is not None else self._environ.get(CONFIG_FILE_ENV, "")
        self._file: dict[str, Any] = {}
        if path:
            with open(path, encoding="utf-8") as fh:
                loaded = json.load(fh)
            if not isinstance(loaded, dict):
                raise ValueError(f"{path} must contain a JSON object")
            self._file = loaded

    def get_parameter(self, name: str) -> str:
        """Env var, then file; non-string file values are returned as JSON."""
        env_value = self._environ.get(param_env_var(name))
        if env_value is not None:
            return env_value
        if name not in self._file:
            raise ParameterNotFoundError(name)
        value = self._file[name]
        return value if isinstance(value, str) else json.dumps(value)


def get_config_provider(*, region: str | None = None, client: Any = None) -> ConfigProvider:
    """Return the parameter backend for the configured platform.

    ``region`` and ``client`` apply to SSM only.
    """
    if is_onprem():
        return EnvConfigProvider()
    return SsmConfigProvider(region=region, client=client)
