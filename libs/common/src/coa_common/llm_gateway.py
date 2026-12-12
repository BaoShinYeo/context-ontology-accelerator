# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""OpenAI-compatible LLM gateway settings for the on-prem platform.

On ``COA_PLATFORM=onprem`` every chat and embedding call goes to one
OpenAI-compatible endpoint (a LiteLLM proxy in front of vLLM, TEI or Ollama).
Callers keep passing Bedrock model ids; :meth:`GatewaySettings.resolve_model`
maps them onto the gateway's aliases so no call site has to know the platform.

Environment:

* ``COA_LLM_BASE_URL`` (required), ``COA_LLM_API_KEY``
* ``COA_LLM_MODEL`` (default chat alias, ``chat``), ``COA_LLM_FAST_MODEL`` (``fast``)
* ``COA_EMBED_MODEL`` (``embed``), ``COA_EMBED_DIMENSIONS``
* ``COA_GUARDRAIL_MODE``: ``none`` (default) or ``litellm``
* ``COA_LLM_TIMEOUT_S``, ``COA_LLM_CONNECT_TIMEOUT_S``, ``COA_LLM_MAX_RETRIES``
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Any

from coa_common.constants import DEFAULT_EMBED_DIMENSIONS

GUARDRAIL_NONE = "none"
GUARDRAIL_LITELLM = "litellm"
_GUARDRAIL_MODES = (GUARDRAIL_NONE, GUARDRAIL_LITELLM)

# Bedrock model ids, inference profiles and ARNs. Anything else is taken to be a
# gateway alias already and is sent unchanged.
_BEDROCK_MODEL_ID = re.compile(
    r"^(?:arn:aws[\w-]*:bedrock:|(?:us|eu|apac|jp|au|ca|us-gov|global)\.)"
    r"|^(?:anthropic|amazon|meta|mistral|cohere|ai21|deepseek|openai|qwen|writer|twelvelabs)\."
)

# OpenAI ``finish_reason`` -> Bedrock Converse ``stopReason``.
FINISH_TO_STOP_REASON = {
    "stop": "end_turn",
    "length": "max_tokens",
    "content_filter": "content_filtered",
    "tool_calls": "tool_use",
    "function_call": "tool_use",
}

# LiteLLM rejects a guardrail-blocked request with an HTTP error whose message
# names the guardrail ("Violated guardrail policy", "... guardrail ... blocked").
_GUARDRAIL_MARKERS = ("guardrail",)
# Provider-side input filtering that LiteLLM passes through (Azure / OpenAI style).
_CONTENT_FILTER_MARKERS = ("content_policy_violation", "content management policy", "content_filter")
_REJECTION_STATUSES = frozenset({400, 403, 422})

REJECTION_GUARDRAIL = "guardrail"
REJECTION_CONTENT_FILTER = "content_filter"


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    return float(raw) if raw else default


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    return int(raw) if raw else default


@dataclass(frozen=True)
class GatewaySettings:
    """Resolved gateway configuration (see module docstring for the env contract)."""

    base_url: str
    api_key: str = ""
    model: str = "chat"
    fast_model: str = "fast"
    embed_model: str = "embed"
    embed_dimensions: int = DEFAULT_EMBED_DIMENSIONS
    guardrail_mode: str = GUARDRAIL_NONE
    timeout_s: float = 120.0
    connect_timeout_s: float = 10.0
    max_retries: int = 2

    def __post_init__(self) -> None:
        """Reject a configuration that would fail on the first call instead of at startup."""
        if not self.base_url:
            raise ValueError("COA_LLM_BASE_URL must be set when COA_PLATFORM=onprem")
        if self.guardrail_mode not in _GUARDRAIL_MODES:
            raise ValueError(f"COA_GUARDRAIL_MODE={self.guardrail_mode!r} is not one of: {', '.join(_GUARDRAIL_MODES)}")
        if self.embed_dimensions <= 0:
            raise ValueError(f"COA_EMBED_DIMENSIONS must be positive, got {self.embed_dimensions}")

    @classmethod
    def from_env(cls) -> GatewaySettings:
        """Read the ``COA_LLM_*`` / ``COA_EMBED_*`` / ``COA_GUARDRAIL_MODE`` variables."""
        env = os.environ.get
        return cls(
            base_url=env("COA_LLM_BASE_URL", "").strip().rstrip("/"),
            api_key=env("COA_LLM_API_KEY", ""),
            model=env("COA_LLM_MODEL", "").strip() or "chat",
            fast_model=env("COA_LLM_FAST_MODEL", "").strip() or "fast",
            embed_model=env("COA_EMBED_MODEL", "").strip() or "embed",
            embed_dimensions=_env_int("COA_EMBED_DIMENSIONS", DEFAULT_EMBED_DIMENSIONS),
            guardrail_mode=env("COA_GUARDRAIL_MODE", "").strip().lower() or GUARDRAIL_NONE,
            timeout_s=_env_float("COA_LLM_TIMEOUT_S", 120.0),
            connect_timeout_s=_env_float("COA_LLM_CONNECT_TIMEOUT_S", 10.0),
            max_retries=_env_int("COA_LLM_MAX_RETRIES", 2),
        )

    def resolve_model(self, model_id: str | None) -> str:
        """Map a Bedrock model id onto a gateway alias.

        Haiku-class ids go to ``fast_model``; any other Bedrock id (Sonnet, Opus,
        Nova, ...) to ``model``. A value that is not a Bedrock id is already an
        alias and passes through, so a deployment can pin a per-call model.
        """
        if not model_id:
            return self.model
        if "haiku" in model_id.lower():
            return self.fast_model
        if _BEDROCK_MODEL_ID.match(model_id):
            return self.model
        return model_id

    def guardrail_body(self, guardrail_id: str | None) -> dict[str, Any]:
        """Request fields asking LiteLLM to apply ``guardrail_id``; empty when guardrails are off."""
        if not guardrail_id or self.guardrail_mode != GUARDRAIL_LITELLM:
            return {}
        return {"guardrails": [guardrail_id]}

    def client_kwargs(self) -> dict[str, Any]:
        """Constructor kwargs shared by ``openai.OpenAI`` and ``openai.AsyncOpenAI``."""
        import httpx

        return {
            # The SDK refuses an empty key; a keyless gateway ignores whatever is sent.
            "api_key": self.api_key or "unused",
            "base_url": self.base_url,
            "timeout": httpx.Timeout(self.timeout_s, connect=self.connect_timeout_s),
            "max_retries": self.max_retries,
        }


def classify_rejection(status_code: int | None, message: str) -> str | None:
    """Whether a gateway HTTP error is a guardrail block, provider content filtering, or neither."""
    if status_code not in _REJECTION_STATUSES:
        return None
    lowered = message.lower()
    if any(marker in lowered for marker in _GUARDRAIL_MARKERS):
        return REJECTION_GUARDRAIL
    if any(marker in lowered for marker in _CONTENT_FILTER_MARKERS):
        return REJECTION_CONTENT_FILTER
    return None


def rejection_of(exc: BaseException) -> str | None:
    """:func:`classify_rejection` for an ``openai.APIStatusError`` (``None`` for anything else)."""
    status = getattr(exc, "status_code", None)
    if status is None:
        return None
    body = getattr(exc, "body", None)
    return classify_rejection(status, f"{exc} {body!r}")
