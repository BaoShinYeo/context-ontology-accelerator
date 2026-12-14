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

import base64
import os
import re
import threading
import time
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

import boto3
import structlog
from botocore.exceptions import ClientError

from coa_common.constants import DEFAULT_EMBED_DIMENSIONS
from coa_common.platform import is_onprem

logger = structlog.get_logger(__name__)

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

# Bedrock effort levels -> OpenAI ``reasoning_effort``. Levels above ``high`` clamp to it.
_REASONING_EFFORT = {
    "minimal": "minimal",
    "low": "low",
    "medium": "medium",
    "high": "high",
    "xhigh": "high",
    "max": "high",
}

# The guardrail "type" stamped on the synthetic Converse trace for a LiteLLM block.
LITELLM_GUARDRAIL_TYPE = "LITELLM_GUARDRAIL"
# Stands in for Bedrock's blockedOutputsMessaging, which the gateway does not return.
BLOCKED_MESSAGE = "Sorry, the model cannot answer this question."

_IMAGE_MIME = {"png": "image/png", "jpeg": "image/jpeg", "jpg": "image/jpeg", "gif": "image/gif", "webp": "image/webp"}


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

    def resolve_embed_model(self, model_id: str | None) -> str:
        """Map a Bedrock embedding model id (Cohere, Titan) onto ``embed_model``; an alias passes through."""
        if not model_id or _BEDROCK_MODEL_ID.match(model_id):
            return self.embed_model
        return model_id

    def guardrail_body(self, guardrail_id: str | None) -> dict[str, Any]:
        """Request fields asking LiteLLM to apply ``guardrail_id``; empty when guardrails are off."""
        if not guardrail_id or self.guardrail_mode != GUARDRAIL_LITELLM:
            return {}
        return {"guardrails": [guardrail_id]}

    def client_kwargs(self, *, timeout_s: float | None = None, max_retries: int | None = None) -> dict[str, Any]:
        """Constructor kwargs shared by ``openai.OpenAI`` and ``openai.AsyncOpenAI``; overrides win over env."""
        # The SDK's own Timeout: openai 3.x moved off httpx and rejects httpx.Timeout.
        from openai import Timeout

        return {
            # The SDK refuses an empty key; a keyless gateway ignores whatever is sent.
            "api_key": self.api_key or "unused",
            "base_url": self.base_url,
            "timeout": Timeout(timeout_s or self.timeout_s, connect=self.connect_timeout_s),
            "max_retries": self.max_retries if max_retries is None else max_retries,
        }


def reasoning_effort(effort: str | None) -> str | None:
    """The OpenAI ``reasoning_effort`` for a Bedrock effort level; None for none or an unknown level."""
    return _REASONING_EFFORT.get((effort or "").lower())


def stop_reason(finish_reason: str | None) -> str:
    """The Converse ``stopReason`` for an OpenAI ``finish_reason``."""
    return FINISH_TO_STOP_REASON.get(finish_reason or "", finish_reason or "")


def openai_client(
    settings: GatewaySettings | None = None, *, timeout_s: float | None = None, max_retries: int | None = None
) -> Any:
    """A synchronous ``openai.OpenAI`` client pointed at the gateway."""
    from openai import OpenAI

    s = settings or GatewaySettings.from_env()
    return OpenAI(**s.client_kwargs(timeout_s=timeout_s, max_retries=max_retries))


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


def to_client_error(exc: Exception, operation: str) -> Exception:
    """Translate an ``openai`` SDK error into the botocore ``ClientError`` Bedrock callers already handle.

    Errors that are not ``openai`` API errors are returned unchanged.
    """
    import openai

    if isinstance(exc, openai.APITimeoutError):
        code = "ModelTimeoutException"
    elif isinstance(exc, openai.APIConnectionError):
        code = "ServiceUnavailableException"
    elif isinstance(exc, openai.RateLimitError):
        code = "ThrottlingException"
    elif isinstance(exc, (openai.AuthenticationError, openai.PermissionDeniedError)):
        code = "AccessDeniedException"
    elif isinstance(exc, openai.NotFoundError):
        code = "ResourceNotFoundException"
    elif isinstance(exc, openai.APIStatusError):
        code = "ServiceUnavailableException" if exc.status_code >= 500 else "ValidationException"
    else:
        return exc
    status = getattr(exc, "status_code", None) or 0
    error: Any = {"Error": {"Code": code, "Message": str(exc)}, "ResponseMetadata": {"HTTPStatusCode": status}}
    return ClientError(error, operation)


# ── Converse request → chat completion ──────────────────────────────────


def _content_parts(blocks: list[Mapping[str, Any]]) -> list[dict[str, Any]]:
    parts: list[dict[str, Any]] = []
    for block in blocks:
        if "text" in block:
            parts.append({"type": "text", "text": block["text"]})
        elif "guardContent" in block:
            parts.append({"type": "text", "text": block["guardContent"].get("text", {}).get("text", "")})
        elif "image" in block:
            image = block["image"]
            mime = _IMAGE_MIME.get(str(image.get("format", "png")).lower(), "image/png")
            data = base64.b64encode(image["source"]["bytes"]).decode("ascii")
            parts.append({"type": "image_url", "image_url": {"url": f"data:{mime};base64,{data}"}})
        elif "cachePoint" in block:
            continue
        else:
            raise ValueError(
                f"Converse content block {sorted(block)} is not supported by the OpenAI-compatible gateway"
            )
    return parts


def _message(role: str, blocks: list[Mapping[str, Any]]) -> dict[str, Any]:
    parts = _content_parts(blocks)
    if all(p["type"] == "text" for p in parts):
        return {"role": role, "content": "".join(p["text"] for p in parts)}
    return {"role": role, "content": parts}


def chat_request_from_converse(request: Mapping[str, Any], settings: GatewaySettings) -> dict[str, Any]:
    """``chat.completions.create`` kwargs for a Bedrock Converse request.

    Cache points and Bedrock's ``thinking`` switch are dropped, ``output_config.effort``
    becomes ``reasoning_effort``, and a ``guardrailConfig`` becomes LiteLLM's
    ``guardrails`` list on ``COA_GUARDRAIL_MODE=litellm`` (ignored otherwise).
    """
    messages: list[dict[str, Any]] = []
    system = [b["text"] for b in request.get("system") or [] if "text" in b]
    if system:
        messages.append({"role": "system", "content": "\n\n".join(system)})
    for message in request.get("messages") or []:
        messages.append(_message(message.get("role", "user"), list(message.get("content") or [])))

    kwargs: dict[str, Any] = {"model": settings.resolve_model(request.get("modelId")), "messages": messages}
    inference = request.get("inferenceConfig") or {}
    for source, target in (("maxTokens", "max_tokens"), ("temperature", "temperature"), ("topP", "top_p")):
        if source in inference:
            kwargs[target] = inference[source]
    if inference.get("stopSequences"):
        kwargs["stop"] = list(inference["stopSequences"])

    extra = request.get("additionalModelRequestFields") or {}
    if effort := reasoning_effort((extra.get("output_config") or {}).get("effort")):
        kwargs["reasoning_effort"] = effort
    if guardrail := settings.guardrail_body((request.get("guardrailConfig") or {}).get("guardrailIdentifier")):
        kwargs["extra_body"] = guardrail
    return kwargs


# ── chat completion → Converse response ─────────────────────────────────


def converse_usage(usage: Any) -> dict[str, int] | None:
    """Converse ``usage`` from an OpenAI ``usage`` object, or None when absent."""
    prompt = getattr(usage, "prompt_tokens", None)
    completion = getattr(usage, "completion_tokens", None)
    if not isinstance(prompt, int) or not isinstance(completion, int):
        return None
    return {"inputTokens": prompt, "outputTokens": completion, "totalTokens": prompt + completion}


def converse_response_from_chat(completion: Any, *, latency_ms: float = 0.0) -> dict[str, Any]:
    """Shape a ``ChatCompletion`` like a Bedrock Converse response."""
    choice = completion.choices[0] if completion.choices else None
    text = (choice.message.content if choice is not None else None) or ""
    response: dict[str, Any] = {
        "output": {"message": {"role": "assistant", "content": [{"text": text}] if text else []}},
        "stopReason": stop_reason(choice.finish_reason if choice is not None else None),
        "metrics": {"latencyMs": int(latency_ms)},
    }
    if (usage := converse_usage(getattr(completion, "usage", None))) is not None:
        response["usage"] = usage
    return response


def guardrail_trace(guardrail_id: str) -> dict[str, Any]:
    """A Converse guardrail trace recording one confirmed BLOCK by the gateway's guardrail."""
    assessment = {"contentPolicy": {"filters": [{"type": LITELLM_GUARDRAIL_TYPE, "action": "BLOCKED"}]}}
    return {"inputAssessment": {guardrail_id: assessment}}


def _rejected_response(rejection: str, guardrail_id: str | None) -> dict[str, Any]:
    if rejection == REJECTION_GUARDRAIL:
        return {
            "output": {"message": {"role": "assistant", "content": [{"text": BLOCKED_MESSAGE}]}},
            "stopReason": "guardrail_intervened",
            "usage": {"inputTokens": 0, "outputTokens": 0, "totalTokens": 0},
            "trace": {"guardrail": guardrail_trace(guardrail_id or LITELLM_GUARDRAIL_TYPE)},
        }
    return {
        "output": {"message": {"role": "assistant", "content": []}},
        "stopReason": "content_filtered",
        "usage": {"inputTokens": 0, "outputTokens": 0, "totalTokens": 0},
    }


def _guardrail_id(kwargs: Mapping[str, Any]) -> str | None:
    guardrails = (kwargs.get("extra_body") or {}).get("guardrails") or [None]
    return guardrails[0]


class _ChatEventStream:
    """A ConverseStream ``EventStream`` over an OpenAI chat-completion stream.

    ``close()`` may be called from another thread to unblock the iterating one,
    as the serve Bedrock client does with boto3's stream.
    """

    def __init__(self, open_stream: Any, guardrail_id: str | None) -> None:
        self._open = open_stream
        self._guardrail_id = guardrail_id
        self._stream: Any = None
        self._closed = threading.Event()

    def close(self) -> None:
        self._closed.set()
        if self._stream is not None:
            self._stream.close()

    def _rejection_events(self, rejection: str) -> Iterator[dict[str, Any]]:
        if rejection == REJECTION_GUARDRAIL:
            yield {"messageStop": {"stopReason": "guardrail_intervened"}}
            yield {"metadata": {"trace": {"guardrail": guardrail_trace(self._guardrail_id or LITELLM_GUARDRAIL_TYPE)}}}
        else:
            yield {"messageStop": {"stopReason": "content_filtered"}}
            yield {"metadata": {}}

    def __iter__(self) -> Iterator[dict[str, Any]]:
        yield {"messageStart": {"role": "assistant"}}
        try:
            self._stream = self._open()
        except Exception as exc:
            if rejection := rejection_of(exc):
                yield from self._rejection_events(rejection)
                return
            raise to_client_error(exc, "ConverseStream") from exc
        if self._closed.is_set():
            self._stream.close()
            return
        finish: str | None = None
        usage: dict[str, int] | None = None
        try:
            for chunk in self._stream:
                if chunk.usage is not None:
                    usage = converse_usage(chunk.usage)
                for choice in chunk.choices or []:
                    delta = choice.delta.content if choice.delta is not None else None
                    if delta:
                        yield {"contentBlockDelta": {"contentBlockIndex": 0, "delta": {"text": delta}}}
                    if choice.finish_reason:
                        finish = choice.finish_reason
        except Exception as exc:
            if self._closed.is_set():
                return
            if rejection := rejection_of(exc) or classify_rejection(400, str(exc)):
                yield from self._rejection_events(rejection)
                return
            raise to_client_error(exc, "ConverseStream") from exc
        yield {"messageStop": {"stopReason": stop_reason(finish)}}
        yield {"metadata": {"usage": usage} if usage is not None else {}}


class ConverseShim:
    """A ``bedrock-runtime`` stand-in serving ``converse`` and ``converse_stream`` from the gateway.

    Responses, guardrail traces and ``ClientError`` codes are Converse-shaped, so
    Bedrock call sites run unchanged. Thread-safe like a boto3 client.
    """

    exceptions = SimpleNamespace(ClientError=ClientError)

    def __init__(
        self, settings: GatewaySettings | None = None, *, timeout_s: float | None = None, max_retries: int | None = None
    ) -> None:
        """Bind settings; ``timeout_s`` / ``max_retries`` override the ``COA_LLM_*`` defaults."""
        self._settings = settings or GatewaySettings.from_env()
        self._timeout_s = timeout_s
        self._max_retries = max_retries
        self._client: Any = None
        self._lock = threading.Lock()

    @property
    def settings(self) -> GatewaySettings:
        """The gateway configuration this shim sends with."""
        return self._settings

    def _openai(self) -> Any:
        if self._client is None:
            with self._lock:
                if self._client is None:
                    self._client = openai_client(
                        self._settings, timeout_s=self._timeout_s, max_retries=self._max_retries
                    )
        return self._client

    def converse(self, **request: Any) -> dict[str, Any]:
        """Bedrock ``Converse`` over one chat completion."""
        kwargs = chat_request_from_converse(request, self._settings)
        start = time.monotonic()
        try:
            completion = self._openai().chat.completions.create(**kwargs)
        except Exception as exc:
            if rejection := rejection_of(exc):
                logger.info("llm_gateway_rejected", model=kwargs["model"], rejection=rejection)
                return _rejected_response(rejection, _guardrail_id(kwargs))
            raise to_client_error(exc, "Converse") from exc
        return converse_response_from_chat(completion, latency_ms=(time.monotonic() - start) * 1000)

    def converse_stream(self, **request: Any) -> dict[str, Any]:
        """Bedrock ``ConverseStream`` over a streamed chat completion, sent when ``stream`` is first iterated."""
        kwargs = chat_request_from_converse(request, self._settings)
        kwargs["stream"] = True
        kwargs["stream_options"] = {"include_usage": True}
        return {
            "stream": _ChatEventStream(lambda: self._openai().chat.completions.create(**kwargs), _guardrail_id(kwargs))
        }

    def close(self) -> None:
        """Release the HTTP connection pool."""
        if self._client is not None:
            self._client.close()
            self._client = None


def _retries_from_config(config: Any) -> int | None:
    retries = getattr(config, "retries", None) or {}
    attempts = retries.get("total_max_attempts") or retries.get("max_attempts")
    return max(0, int(attempts) - 1) if attempts else None


def bedrock_runtime_client(**client_kwargs: Any) -> Any:
    """``boto3.client("bedrock-runtime", **client_kwargs)``, or a :class:`ConverseShim` on onprem.

    On onprem the botocore ``config``'s read timeout and retry budget carry over to
    the gateway client; region and the rest are ignored.
    """
    if not is_onprem():
        return boto3.client("bedrock-runtime", **client_kwargs)
    config = client_kwargs.get("config")
    timeout = getattr(config, "read_timeout", None)
    return ConverseShim(timeout_s=float(timeout) if timeout else None, max_retries=_retries_from_config(config))


# Cached at module scope so instances pickle by qualified name across processes
# (graphrag hands the extraction LLM to a ProcessPoolExecutor).
_LLAMA_LLM_CLS: Any = None


def gateway_llama_index_llm(*, max_tokens: int = 4096, temperature: float = 0.0, timeout_s: float | None = None) -> Any:
    """A LlamaIndex LLM backed by the gateway's chat completions (the default ``COA_LLM_MODEL``).

    The on-prem stand-in for the ``BedrockConverse`` graphrag uses for extraction.
    The OpenAI client is rebuilt lazily from plain fields, so instances pickle.
    """
    return _gateway_llama_index_cls()(max_tokens=max_tokens, temperature=temperature, timeout_s=timeout_s)


def _gateway_llama_index_cls() -> Any:
    global _LLAMA_LLM_CLS
    if _LLAMA_LLM_CLS is not None:
        return _LLAMA_LLM_CLS

    from llama_index.core.llms import CompletionResponse, CustomLLM, LLMMetadata
    from llama_index.core.llms.callbacks import llm_completion_callback
    from pydantic import PrivateAttr

    class GatewayLlamaIndexLLM(CustomLLM):
        """Picklable LlamaIndex ``CustomLLM`` over the OpenAI-compatible gateway."""

        max_tokens: int = 4096
        temperature: float = 0.0
        timeout_s: float | None = None
        _client: Any = PrivateAttr(default=None)
        _model: str = PrivateAttr(default="")

        def _openai(self) -> Any:
            if self._client is None:
                settings = GatewaySettings.from_env()
                self._model = settings.model
                self._client = openai_client(settings, timeout_s=self.timeout_s)
            return self._client

        @property
        def metadata(self) -> LLMMetadata:
            return LLMMetadata(num_output=self.max_tokens, model_name=self._model or "gateway", is_chat_model=False)

        @llm_completion_callback()
        def complete(self, prompt: str, formatted: bool = False, **kwargs: Any) -> CompletionResponse:
            client = self._openai()
            response = client.chat.completions.create(
                model=self._model,
                messages=[{"role": "user", "content": prompt}],
                max_tokens=self.max_tokens,
                temperature=self.temperature,
            )
            return CompletionResponse(text=response.choices[0].message.content or "", raw=response)

        @llm_completion_callback()
        def stream_complete(self, prompt: str, formatted: bool = False, **kwargs: Any) -> Any:
            response = self.complete(prompt, formatted=formatted, **kwargs)

            def gen() -> Any:
                yield response

            return gen()

    GatewayLlamaIndexLLM.__module__ = __name__
    GatewayLlamaIndexLLM.__qualname__ = "GatewayLlamaIndexLLM"
    globals()["GatewayLlamaIndexLLM"] = GatewayLlamaIndexLLM
    _LLAMA_LLM_CLS = GatewayLlamaIndexLLM
    return GatewayLlamaIndexLLM
