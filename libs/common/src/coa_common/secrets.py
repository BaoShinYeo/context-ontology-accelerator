# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Secret-store abstraction: AWS Secrets Manager or OpenBao (KV v2).

:func:`get_secrets_provider` returns the backend for ``COA_PLATFORM``. Both
expose the secret value as a string and the secret's namespace-binding metadata
as a ``{key: value}`` map — resource tags on AWS, the KV v2 ``custom_metadata``
on OpenBao, under the same keys (:func:`coa_common.constants.namespace_tag_key`).

The AWS provider lets botocore errors propagate unchanged so existing callers
keep classifying them by error code. The OpenBao provider raises
:class:`SecretsProviderError`.

OpenBao environment: ``COA_OPENBAO_ADDR``; ``COA_OPENBAO_TOKEN`` or
``COA_OPENBAO_K8S_ROLE`` (Kubernetes auth with the pod's service-account token);
``COA_OPENBAO_MOUNT`` (default ``secret``).
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Literal, Protocol

import boto3
import structlog

from .aws_config import sync_boto_config
from .platform import is_onprem

if TYPE_CHECKING:
    import hvac  # type: ignore[import-untyped]

logger = structlog.get_logger(__name__)

OPENBAO_ADDR_ENV = "COA_OPENBAO_ADDR"
OPENBAO_TOKEN_ENV = "COA_OPENBAO_TOKEN"
OPENBAO_K8S_ROLE_ENV = "COA_OPENBAO_K8S_ROLE"
OPENBAO_MOUNT_ENV = "COA_OPENBAO_MOUNT"
DEFAULT_OPENBAO_MOUNT = "secret"
K8S_SA_TOKEN_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/token"

SecretErrorReason = Literal["not-found", "access-denied", "unavailable"]


class SecretsProviderError(RuntimeError):
    """A non-AWS secret-store failure.

    ``reason`` is ``not-found`` or ``access-denied`` for a definite refusal and
    ``unavailable`` for a transient one (network, 5xx, rate limit, sealed store)
    that a retry can clear.
    """

    def __init__(self, message: str, *, reason: SecretErrorReason):
        """Record ``message`` and the failure ``reason``."""
        super().__init__(message)
        self.reason: SecretErrorReason = reason

    @property
    def retryable(self) -> bool:
        """Whether a retry can succeed unchanged."""
        return self.reason == "unavailable"


class SecretsProvider(Protocol):
    """Read access to credential secrets."""

    def get_secret_string(self, secret_id: str) -> str:
        """Return the secret's value as a string (JSON for structured secrets)."""
        ...

    def get_binding_metadata(self, secret_id: str) -> dict[str, str]:
        """Return the secret's binding metadata without reading its value."""
        ...


def _arn_region(secret_id: str) -> str:
    parts = secret_id.split(":")
    return parts[3] if secret_id.startswith("arn:") and len(parts) > 5 else ""


class AwsSecretsManagerProvider:
    """AWS Secrets Manager. A secret ARN is read in its own region."""

    def __init__(self, region: str | None = None, client: Any = None):
        """Use ``client`` for every call when given, else a client per secret region."""
        self._region = region or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
        self._client = client

    def _client_for(self, secret_id: str) -> Any:
        if self._client is not None:
            return self._client
        region = _arn_region(secret_id) or self._region
        return boto3.client("secretsmanager", region_name=region, config=sync_boto_config())

    def get_secret_string(self, secret_id: str) -> str:
        """GetSecretValue. Raises ``ValueError`` for a binary secret."""
        resp = self._client_for(secret_id).get_secret_value(SecretId=secret_id)
        if "SecretString" not in resp:
            raise ValueError("Secret must be stored as a string, not binary")
        return str(resp["SecretString"])

    def get_binding_metadata(self, secret_id: str) -> dict[str, str]:
        """DescribeSecret tags — metadata only, never GetSecretValue."""
        described = self._client_for(secret_id).describe_secret(SecretId=secret_id)
        return {t["Key"]: t.get("Value", "") for t in described.get("Tags", []) if "Key" in t}


def openbao_path(secret_id: str) -> str:
    """KV path for ``secret_id``.

    A plain path is used as-is. A Secrets Manager ARN maps to the name after
    ``:secret:`` so a ``credentialSecretArn`` that must match the API's ARN
    pattern can still address an OpenBao secret.
    """
    if secret_id.startswith("arn:") and ":secret:" in secret_id:
        secret_id = secret_id.split(":secret:", 1)[1]
    return secret_id.strip("/")


class OpenBaoProvider:
    """OpenBao / Vault KV v2 secrets engine."""

    def __init__(self, client: hvac.Client, mount: str = DEFAULT_OPENBAO_MOUNT):
        """Read from the KV v2 engine at ``mount`` with an authenticated ``client``."""
        self._client = client
        self._mount = mount

    @classmethod
    def from_env(cls) -> OpenBaoProvider:
        """Build an authenticated provider from the ``COA_OPENBAO_*`` variables."""
        import hvac

        addr = os.environ.get(OPENBAO_ADDR_ENV, "")
        if not addr:
            raise ValueError(f"{OPENBAO_ADDR_ENV} must be set when COA_PLATFORM=onprem")
        client = hvac.Client(url=addr)
        token = os.environ.get(OPENBAO_TOKEN_ENV, "")
        role = os.environ.get(OPENBAO_K8S_ROLE_ENV, "")
        if token:
            client.token = token
        elif role:
            with open(K8S_SA_TOKEN_PATH, encoding="utf-8") as fh:
                jwt = fh.read().strip()
            _hvac_call("auth/kubernetes/login", lambda: client.auth.kubernetes.login(role=role, jwt=jwt))
        else:
            raise ValueError(f"Set {OPENBAO_TOKEN_ENV} or {OPENBAO_K8S_ROLE_ENV} to authenticate to OpenBao")
        return cls(client, os.environ.get(OPENBAO_MOUNT_ENV) or DEFAULT_OPENBAO_MOUNT)

    def get_secret_string(self, secret_id: str) -> str:
        """Latest version's data as a JSON object string."""
        path = openbao_path(secret_id)
        resp = _hvac_call(
            path,
            lambda: self._client.secrets.kv.v2.read_secret_version(
                path=path, mount_point=self._mount, raise_on_deleted_version=True
            ),
        )
        return json.dumps(resp["data"]["data"])

    def get_binding_metadata(self, secret_id: str) -> dict[str, str]:
        """The secret's ``custom_metadata`` — metadata only, never the value."""
        path = openbao_path(secret_id)
        resp = _hvac_call(
            path, lambda: self._client.secrets.kv.v2.read_secret_metadata(path=path, mount_point=self._mount)
        )
        custom = (resp.get("data") or {}).get("custom_metadata") or {}
        return {str(k): str(v) for k, v in custom.items()}


def _hvac_call(path: str, fn: Callable[[], Any]) -> Any:
    import hvac.exceptions as hvac_exc  # type: ignore[import-untyped]
    import requests

    try:
        return fn()
    except hvac_exc.InvalidPath as exc:
        raise SecretsProviderError(f"OpenBao path {path!r} not found", reason="not-found") from exc
    except (hvac_exc.Forbidden, hvac_exc.Unauthorized) as exc:
        raise SecretsProviderError(f"Access denied to OpenBao path {path!r}", reason="access-denied") from exc
    except (hvac_exc.VaultError, requests.RequestException) as exc:
        logger.warning("openbao_call_failed", path=path, error=type(exc).__name__)
        raise SecretsProviderError(f"OpenBao unavailable at {path!r}", reason="unavailable") from exc


def get_secrets_provider(*, region: str | None = None, client: Any = None) -> SecretsProvider:
    """Return the secrets backend for the configured platform.

    ``region`` and ``client`` apply to the AWS provider only.
    """
    if is_onprem():
        return OpenBaoProvider.from_env()
    return AwsSecretsManagerProvider(region=region, client=client)
