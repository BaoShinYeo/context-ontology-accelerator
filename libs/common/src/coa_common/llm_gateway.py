# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""OpenAI-compatible LLM gateway (a LiteLLM proxy) for the on-prem platform.

On ``COA_PLATFORM=onprem`` every text-LLM call goes to ``COA_LLM_BASE_URL``, an
OpenAI-compatible endpoint that fronts whichever model API the operator approved.
Code written against Bedrock's ``bedrock-runtime`` Converse API keeps working
through :class:`ConverseShim`: it accepts Converse requests, sends chat
completions, and answers in Converse's response shape, raising botocore
``ClientError`` codes so existing retry and ``except`` clauses still apply.

Bedrock model ids that callers hard-code are mapped onto gateway aliases by
:func:`resolve_model`: Haiku goes to ``COA_LLM_FAST_MODEL``, any other Claude id
to ``COA_LLM_MODEL``, Bedrock embedding ids to ``COA_EMBED_MODEL``. Anything else
is taken to already be a gateway alias and passes through.

Requires the ``openai`` package (each package's ``onprem`` extra); it is imported
only when a client is built.
"""

from __future__ import annotations

import base64
import os
import threading
import time
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

import boto3
import structlog
from botocore.exceptions import ClientError

from coa_common.platform import is_onprem

logger = structlog.get_logger(__name__)

ENV_BASE_URL = "COA_LLM_BASE_URL"
ENV_API_KEY = "COA_LLM_API_KEY"
ENV_MODEL = "COA_LLM_MODEL"
ENV_FAST_MODEL = "COA_LLM_FAST_MODEL"
ENV_EMBED_MODEL = "COA_EMBED_MODEL"
ENV_EMBED_DIMENSIONS = "COA_EMBED_DIMENSIONS"
ENV_GUARDRAIL_MODE = "COA_GUARDRAIL_MODE"
ENV_TIMEOUT = "COA_LLM_TIMEOUT_S"
ENV_MAX_RETRIES = "COA_LLM_MAX_RETRIES"

GUARDRAIL_MODE_NONE = "none"
GUARDRAIL_MODE_LITELLM = "litellm"
_GUARDRAIL_MODES = (GUARDRAIL_MODE_NONE, GUARDRAIL_MODE_LITELLM)

# The guardrail "type" stamped on the synthetic Converse trace for a LiteLLM block.
LITELLM_GUARDRAIL_TYPE = "LITELLM_GUARDRAIL"
# Stands in for Bedrock's blockedOutputsMessaging, which the gateway does not return.
BLOCKED_MESSAGE = "Sorry, the model cannot answer this question."

# Bedrock effort levels the OpenAI ``reasoning_effort`` enum lacks.
_EFFORT_ALIASES = {"max": "high", "xhigh": "high", "minimal": "low"}

_FINISH_TO_STOP_REASON = {
    "stop": "end_turn",
    "length": "max_tokens",
    "content_filter": "content_filtered",
    "tool_calls": "tool_use",
    "function_call": "tool_use",
}

_IMAGE_MIME = {"png": "image/png", "jpeg": "image/jpeg", "jpg": "image/jpeg", "gif": "image/gif", "webp": "image/webp"}


@dataclass(frozen=True)
class GatewaySettings:
    """The ``COA_LLM_*`` / ``COA_EMBED_*`` / ``COA_GUARDRAIL_MODE`` configuration."""

    base_url: str
    api_key: str
    model: str
    fast_model: str
    embed_model: str
    embed_dimensions: int
    guardrail_mode: str
    timeout_s: float
    max_retries: int


def gateway_settings() -> GatewaySettings:
    """Read the gateway configuration from the environment.

    Raises:
        ValueError: on an unknown ``COA_GUARDRAIL_MODE`` or a non-numeric
            dimension/timeout/retry value; a misconfiguration must not silently
            turn guardrails off or change the vector size.
    """
    mode = os.environ.get(ENV_GUARDRAIL_MODE, GUARDRAIL_MODE_NONE).strip().lower() or GUARDRAIL_MODE_NONE
    if mode not in _GUARDRAIL_MODES:
        raise ValueError(f"{ENV_GUARDRAIL_MODE}={mode!r} is not one of: {', '.join(_GUARDRAIL_MODES)}")
    model = os.environ.get(ENV_MODEL, "").strip() or "chat"
    return GatewaySettings(
        base_url=os.environ.get(ENV_BASE_URL, "").strip(),
        # The proxy may run without a master key; the SDK still requires a non-empty one.
        api_key=os.environ.get(ENV_API_KEY, "").strip() or "sk-no-key",
        model=model,
        fast_model=os.environ.get(ENV_FAST_MODEL, "").strip() or "fast",
        embed_model=os.environ.get(ENV_EMBED_MODEL, "").strip() or "embed",
        embed_dimensions=int(os.environ.get(ENV_EMBED_DIMENSIONS, "").strip() or "1024"),
        guardrail_mode=mode,
        timeout_s=float(os.environ.get(ENV_TIMEOUT, "").strip() or "120"),
        max_retries=int(os.environ.get(ENV_MAX_RETRIES, "").strip() or "2"),
    )


def resolve_model(model_id: str | None, settings: GatewaySettings | None = None) -> str:
    """Map a Bedrock model id onto a gateway alias; gateway aliases pass through."""
    s = settings or gateway_settings()
    if not model_id:
        return s.model
    lowered = model_id.lower()
    if "haiku" in lowered:
        return s.fast_model
    if "anthropic." in lowered or "claude" in lowered:
        return s.model
    if "cohere.embed" in lowered or "titan-embed" in lowered:
        return s.embed_model
    return model_id


def reasoning_effort(effort: str | None) -> str | None:
    """The OpenAI ``reasoning_effort`` for a Bedrock effort level, or None to send none."""
    if not effort:
        return None
    return _EFFORT_ALIASES.get(effort.lower(), effort.lower())


def openai_client(
    settings: GatewaySettings | None = None, *, timeout_s: float | None = None, max_retries: int | None = None
) -> Any:
    """A synchronous ``openai.OpenAI`` client pointed at the gateway."""
    import openai

    s = settings or gateway_settings()
    if not s.base_url:
        raise ValueError(f"{ENV_BASE_URL} must be set on COA_PLATFORM=onprem (e.g. http://litellm:4000/v1)")
    return openai.OpenAI(
        base_url=s.base_url,
        api_key=s.api_key,
        timeout=timeout_s if timeout_s is not None else s.timeout_s,
        max_retries=max_retries if max_retries is not None else s.max_retries,
    )


def is_guardrail_block(exc: BaseException) -> bool:
    """Whether a gateway error is a LiteLLM guardrail refusing the request.

    LiteLLM reports a guardrail block as HTTP 400 whose message names the
    guardrail ("Violated guardrail policy", "... guardrail ... blocked").
    """
    status = getattr(exc, "status_code", None)
    return status == 400 and "guardrail" in str(exc).lower()


def to_client_error(exc: Exception, operation: str) -> Exception:
    """Translate an ``openai`` SDK error into the botocore ``ClientError`` Bedrock callers handle.

    Errors that are not ``openai`` API errors are returned unchanged.
    """
    import openai

    code: str
    if isinstance(exc, openai.APITimeoutError):
        code = "ModelTimeoutException"
    elif isinstance(exc, openai.APIConnectionError):
        code = "ServiceUnavailableException"
    elif isinstance(exc, openai.RateLimitError):
        code = "ThrottlingException"
    elif isinstance(exc, (openai.BadRequestError, openai.UnprocessableEntityError)):
        code = "ValidationException"
    elif isinstance(exc, (openai.AuthenticationError, openai.PermissionDeniedError)):
        code = "AccessDeniedException"
    elif isinstance(exc, openai.NotFoundError):
        code = "ResourceNotFoundException"
    elif isinstance(exc, openai.APIStatusError):
        code = "ServiceUnavailableException" if exc.status_code >= 500 else "ValidationException"
    else:
        return exc
    status = getattr(exc, "status_code", None) or 0
    return ClientError(
        {"Error": {"Code": code, "Message": str(exc)}, "ResponseMetadata": {"HTTPStatusCode": status}},  # type: ignore[typeddict-item]
        operation,
    )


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
    """Build ``chat.completions.create`` kwargs from a Bedrock Converse request.

    Cache points are dropped (the gateway has no prompt-cache markers), Bedrock's
    ``thinking`` switch is dropped, and ``output_config.effort`` becomes
    ``reasoning_effort``. A ``guardrailConfig`` becomes LiteLLM's ``guardrails``
    list only on ``COA_GUARDRAIL_MODE=litellm``; otherwise it is ignored.
    """
    messages: list[dict[str, Any]] = []
    system = [b["text"] for b in request.get("system") or [] if "text" in b]
    if system:
        messages.append({"role": "system", "content": "\n\n".join(system)})
    for message in request.get("messages") or []:
        messages.append(_message(message.get("role", "user"), list(message.get("content") or [])))

    kwargs: dict[str, Any] = {"model": resolve_model(request.get("modelId"), settings), "messages": messages}
    inference = request.get("inferenceConfig") or {}
    if "maxTokens" in inference:
        kwargs["max_tokens"] = inference["maxTokens"]
    if "temperature" in inference:
        kwargs["temperature"] = inference["temperature"]
    if "topP" in inference:
        kwargs["top_p"] = inference["topP"]
    if inference.get("stopSequences"):
        kwargs["stop"] = list(inference["stopSequences"])

    extra = request.get("additionalModelRequestFields") or {}
    effort = reasoning_effort((extra.get("output_config") or {}).get("effort"))
    if effort:
        kwargs["reasoning_effort"] = effort

    guardrail = request.get("guardrailConfig") or {}
    if guardrail.get("guardrailIdentifier") and settings.guardrail_mode == GUARDRAIL_MODE_LITELLM:
        kwargs["extra_body"] = {"guardrails": [guardrail["guardrailIdentifier"]]}
    return kwargs


# ── chat completion → Converse response ─────────────────────────────────


def stop_reason(finish_reason: str | None) -> str:
    """The Converse ``stopReason`` for an OpenAI ``finish_reason``."""
    return _FINISH_TO_STOP_REASON.get(finish_reason or "stop", finish_reason or "end_turn")


def converse_usage(usage: Any) -> dict[str, int] | None:
    """Converse ``usage`` from an OpenAI ``usage`` object, or None when absent."""
    if usage is None:
        return None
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
    usage = converse_usage(getattr(completion, "usage", None))
    if usage is not None:
        response["usage"] = usage
    return response


def guardrail_trace(guardrail_id: str) -> dict[str, Any]:
    """A Converse guardrail trace recording one confirmed BLOCK by the gateway's guardrail."""
    assessment = {"contentPolicy": {"filters": [{"type": LITELLM_GUARDRAIL_TYPE, "action": "BLOCKED"}]}}
    return {"inputAssessment": {guardrail_id: assessment}}


def guardrail_blocked_response(guardrail_id: str) -> dict[str, Any]:
    """The Converse response for a request a LiteLLM guardrail refused."""
    return {
        "output": {"message": {"role": "assistant", "content": [{"text": BLOCKED_MESSAGE}]}},
        "stopReason": "guardrail_intervened",
        "usage": {"inputTokens": 0, "outputTokens": 0, "totalTokens": 0},
        "trace": {"guardrail": guardrail_trace(guardrail_id)},
    }


class _ChatEventStream:
    """A ConverseStream ``EventStream`` over an OpenAI chat-completion stream.

    ``close()`` may be called from another thread to unblock the iterating one,
    as the serve client does with boto3's stream.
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

    def __iter__(self) -> Iterator[dict[str, Any]]:
        yield {"messageStart": {"role": "assistant"}}
        try:
            self._stream = self._open()
        except Exception as exc:
            if self._guardrail_id and is_guardrail_block(exc):
                yield {"messageStop": {"stopReason": "guardrail_intervened"}}
                yield {"metadata": {"trace": {"guardrail": guardrail_trace(self._guardrail_id)}}}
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
            if self._guardrail_id and is_guardrail_block(exc):
                yield {"messageStop": {"stopReason": "guardrail_intervened"}}
                yield {"metadata": {"trace": {"guardrail": guardrail_trace(self._guardrail_id)}}}
                return
            raise to_client_error(exc, "ConverseStream") from exc
        yield {"messageStop": {"stopReason": stop_reason(finish)}}
        yield {"metadata": {"usage": usage} if usage is not None else {}}


class ConverseShim:
    """A ``bedrock-runtime`` stand-in that serves ``converse`` and ``converse_stream`` from the gateway.

    Thread-safe like a boto3 client: the underlying ``openai.OpenAI`` client is
    built once, lazily.
    """

    exceptions = SimpleNamespace(ClientError=ClientError)

    def __init__(
        self,
        settings: GatewaySettings | None = None,
        *,
        timeout_s: float | None = None,
        max_retries: int | None = None,
    ) -> None:
        """Bind settings; ``timeout_s`` / ``max_retries`` override the ``COA_LLM_*`` defaults."""
        self._settings = settings or gateway_settings()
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
        """Bedrock ``Converse`` over chat completions."""
        kwargs = chat_request_from_converse(request, self._settings)
        guardrail_id = (kwargs.get("extra_body") or {}).get("guardrails", [None])[0]
        start = time.monotonic()
        try:
            completion = self._openai().chat.completions.create(**kwargs)
        except Exception as exc:
            if guardrail_id and is_guardrail_block(exc):
                logger.info("llm_gateway_guardrail_blocked", model=kwargs["model"], guardrail=guardrail_id)
                return guardrail_blocked_response(guardrail_id)
            raise to_client_error(exc, "Converse") from exc
        return converse_response_from_chat(completion, latency_ms=(time.monotonic() - start) * 1000)

    def converse_stream(self, **request: Any) -> dict[str, Any]:
        """Bedrock ``ConverseStream`` over a streamed chat completion.

        The request is sent when the returned ``stream`` is first iterated.
        """
        kwargs = chat_request_from_converse(request, self._settings)
        guardrail_id = (kwargs.get("extra_body") or {}).get("guardrails", [None])[0]
        kwargs["stream"] = True
        kwargs["stream_options"] = {"include_usage": True}
        return {"stream": _ChatEventStream(lambda: self._openai().chat.completions.create(**kwargs), guardrail_id)}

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

    On onprem the botocore ``config``'s read timeout and retry budget carry over
    to the gateway client; region and the rest are ignored.
    """
    if not is_onprem():
        return boto3.client("bedrock-runtime", **client_kwargs)
    config = client_kwargs.get("config")
    timeout = getattr(config, "read_timeout", None)
    return ConverseShim(timeout_s=float(timeout) if timeout else None, max_retries=_retries_from_config(config))
