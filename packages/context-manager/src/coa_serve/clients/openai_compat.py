# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""OpenAI-compatible client — LLMClient implementation for the on-prem platform.

Talks to an OpenAI-compatible gateway (a LiteLLM proxy in front of vLLM, TEI or
Ollama) with the ``openai`` SDK, which is imported lazily so the AWS image never
needs it (``coa-serve[onprem]``). Mirrors :class:`~.bedrock.BedrockLLMClient`:

* Bedrock model ids map onto the gateway's aliases (see ``GatewaySettings.resolve_model``).
* ``effort`` / ``thinking`` become ``reasoning_effort``; a model that rejects it is
  learned and later calls omit it. ``cache_*`` are no-ops.
* ``finish_reason=content_filter`` raises :class:`ContentFilteredError`.
* With ``COA_GUARDRAIL_MODE=litellm`` the guardrail id is sent as a LiteLLM
  guardrail; a block is ``outcome=BLOCKED`` from converse() and
  :class:`GuardrailBlockedError` from converse_stream(), as on Bedrock.
* Retries (429/5xx/connection) and timeouts are the SDK's, configured from env.

Error handling: Protocol methods raise on failure. Only health_check()
is exception-safe and returns a status dict.
"""

from __future__ import annotations

import re
import time
from collections.abc import AsyncIterator
from typing import Any

import structlog
from coa_common.guardrail_metrics import (
    COMPONENT_NL_TO_SPARQL,
    DECISION_ALLOW,
    DECISION_BLOCK,
    DECISION_MODEL_FILTERED,
    emit_guardrail_decision,
)
from coa_common.llm_gateway import (
    REJECTION_CONTENT_FILTER,
    REJECTION_GUARDRAIL,
    GatewaySettings,
    classify_rejection,
    reasoning_effort,
    rejection_of,
)
from coa_common.llm_gateway import stop_reason as _stop_reason

from ..llm_usage import (
    REASON_MISSING_USAGE,
    REASON_PROVIDER_ERROR,
    REASON_STREAM_ABANDONED,
    current_tracker,
    record_usage,
)
from ..schema_visibility import note_prompt_schema
from .base import (
    STOP_REASON_MAX_TOKENS,
    ContentFilteredError,
    ConverseResult,
    GuardrailBlockedError,
    GuardrailOutcome,
    instrumented,
)

logger = structlog.get_logger(__name__)

_STOP_CONTENT_FILTERED = "content_filtered"
_STOP_GUARDRAIL = "guardrail_intervened"

# Same learned-rejection pattern as bedrock.py's _MODELS_REJECTING_EFFORT.
_MODELS_REJECTING_REASONING: set[str] = set()

# Reasoning models served without a reasoning parser inline their thinking ahead of the answer.
_LEADING_THINK = re.compile(r"^\s*<think>.*?</think>\s*", re.DOTALL)

# Same cap as coa_common.embeddings: the gateway's embed model has a token limit too.
_MAX_EMBED_CHARS = 8000


def _usage_block(usage: Any) -> dict[str, Any] | None:
    """An OpenAI ``usage`` object as the Converse-shaped dict :func:`record_usage` reads."""
    if usage is None:
        return None
    return {
        "inputTokens": getattr(usage, "prompt_tokens", None),
        "outputTokens": getattr(usage, "completion_tokens", None),
    }


def _answer_text(content: str | None) -> str:
    return _LEADING_THINK.sub("", content or "", count=1)


def _stream_rejection(exc: BaseException) -> str | None:
    """Classify an error raised mid-stream, where an SSE error event carries no HTTP status."""
    if (rejection := rejection_of(exc)) is not None:
        return rejection
    if type(exc).__module__.startswith("openai"):
        return classify_rejection(400, str(exc))
    return None


class OpenAICompatLLMClient:
    """OpenAI-compatible chat completions + embeddings client (LiteLLM gateway)."""

    def __init__(self, settings: GatewaySettings | None = None, *, http_client: Any = None) -> None:
        """Configure from ``settings`` (default: the ``COA_LLM_*`` env); ``http_client`` is an ``httpx.AsyncClient``."""
        self._settings = settings or GatewaySettings.from_env()
        self._http_client = http_client
        self._client: Any = None
        logger.info(
            "openai_compat_client_configured",
            base_url=self._settings.base_url,
            model=self._settings.model,
            fast_model=self._settings.fast_model,
            embed_model=self._settings.embed_model,
            guardrail_mode=self._settings.guardrail_mode,
        )

    @property
    def model_id(self) -> str:
        """Return the default chat model alias."""
        return self._settings.model

    @property
    def embed_model_id(self) -> str:
        """Return the embedding model alias."""
        return self._settings.embed_model

    def prime(self) -> None:
        """No startup work; kept for parity with :meth:`BedrockLLMClient.prime`."""

    def _get_client(self) -> Any:
        if self._client is None:
            from openai import AsyncOpenAI

            kwargs = self._settings.client_kwargs()
            if self._http_client is not None:
                kwargs["http_client"] = self._http_client
            self._client = AsyncOpenAI(**kwargs)
        return self._client

    async def close(self) -> None:
        """Close the SDK client and its connection pool."""
        if self._client is not None:
            await self._client.close()
            self._client = None

    def _build_request(
        self,
        prompt: str,
        *,
        system: str | None,
        guardrail_id: str | None,
        max_tokens: int,
        guard_content: str | None,
        model_id: str | None,
    ) -> dict[str, Any]:
        # See BedrockLLMClient._build_messages: every prompt passes here for the schema scrub.
        note_prompt_schema(prompt, system, guard_content)
        messages: list[dict[str, str]] = []
        if system:
            messages.append({"role": "system", "content": system})
        messages.append({"role": "user", "content": "\n\n".join(p for p in (prompt, guard_content) if p)})
        request: dict[str, Any] = {
            "model": self._settings.resolve_model(model_id),
            "messages": messages,
            "max_tokens": max_tokens,
        }
        if guardrail := self._settings.guardrail_body(guardrail_id):
            request["extra_body"] = guardrail
        elif guardrail_id:
            logger.debug("guardrail_skipped", guardrail_mode=self._settings.guardrail_mode)
        return request

    async def _create(self, request: dict[str, Any]) -> Any:
        """``chat.completions.create``, retried once without ``reasoning_effort`` if the model rejects it."""
        from openai import BadRequestError

        client = self._get_client()
        try:
            return await client.chat.completions.create(**request)
        except BadRequestError as exc:
            if "reasoning_effort" not in request or "reasoning" not in str(exc).lower():
                raise
            _MODELS_REJECTING_REASONING.add(request["model"])
            logger.warning("retry_without_reasoning_effort", model=request["model"])
            return await client.chat.completions.create(**{k: v for k, v in request.items() if k != "reasoning_effort"})

    def _emit_decision(self, guardrail_id: str | None, *, decision: str, start: float) -> None:
        if guardrail_id and self._settings.guardrail_body(guardrail_id):
            emit_guardrail_decision(
                component=COMPONENT_NL_TO_SPARQL,
                blocked=decision == DECISION_BLOCK,
                latency_ms=(time.monotonic() - start) * 1000,
                transport="emf",
                decision=decision,
            )

    @instrumented("openai_compat")
    async def converse(
        self,
        prompt: str,
        *,
        system: str | None = None,
        guardrail_id: str | None = None,
        max_tokens: int = 4096,
        temperature: float | None = None,
        guard_content: str | None = None,
        model_id: str | None = None,
        effort: str | None = None,
        thinking: bool | None = None,
        cache_system: bool = False,
        cache_prompt: bool = False,
    ) -> ConverseResult:
        """Send a single-turn prompt as one chat completion; arguments as for ``LLMClient.converse``.

        Raises:
            ContentFilteredError: The model or provider filtered the content.
            ValueError: If the response contains no text content.
        """
        request = self._build_request(
            prompt,
            system=system,
            guardrail_id=guardrail_id,
            max_tokens=max_tokens,
            guard_content=guard_content,
            model_id=model_id,
        )
        if temperature is not None:
            request["temperature"] = temperature
        reasoning = reasoning_effort(effort) or ("low" if thinking is False else None)
        if reasoning and request["model"] not in _MODELS_REJECTING_REASONING:
            request["reasoning_effort"] = reasoning

        tracker = current_tracker()
        handle = tracker.register_call("converse", request["model"]) if tracker is not None else None
        start = time.monotonic()
        try:
            response = await self._create(request)
        except BaseException as exc:
            if tracker is not None and handle is not None:
                tracker.fail_call(handle, REASON_PROVIDER_ERROR)
            rejection = rejection_of(exc) if isinstance(exc, Exception) else None
            if rejection == REJECTION_GUARDRAIL:
                logger.info("guardrail_trace", outcome=GuardrailOutcome.BLOCKED.value, blocked=True, source="litellm")
                self._emit_decision(guardrail_id, decision=DECISION_BLOCK, start=start)
                return ConverseResult(text="", outcome=GuardrailOutcome.BLOCKED, stop_reason=_STOP_GUARDRAIL)
            if rejection == REJECTION_CONTENT_FILTER:
                self._emit_decision(guardrail_id, decision=DECISION_MODEL_FILTERED, start=start)
                raise ContentFilteredError(f"Provider filtered the request: {exc}") from exc
            raise
        if tracker is not None and handle is not None:
            record_usage(tracker, handle, _usage_block(getattr(response, "usage", None)))

        choice = response.choices[0] if response.choices else None
        finish_reason = choice.finish_reason if choice else None
        stop_reason = _stop_reason(finish_reason)
        filtered = stop_reason == _STOP_CONTENT_FILTERED
        self._emit_decision(guardrail_id, decision=DECISION_MODEL_FILTERED if filtered else DECISION_ALLOW, start=start)
        if filtered:
            raise ContentFilteredError(f"Model filtered its own output: finish_reason={finish_reason}")

        text = _answer_text(choice.message.content if choice else None)
        if not text:
            raise ValueError(f"No text content in gateway response: stopReason={stop_reason}")
        if stop_reason == STOP_REASON_MAX_TOKENS:
            logger.warning("llm_output_truncated", model=request["model"], max_tokens=max_tokens, text_chars=len(text))
        return ConverseResult(text=text, outcome=GuardrailOutcome.NONE, stop_reason=stop_reason)

    async def converse_stream(
        self,
        prompt: str,
        *,
        system: str | None = None,
        guardrail_id: str | None = None,
        max_tokens: int = 4096,
        guard_content: str | None = None,
        model_id: str | None = None,
    ) -> AsyncIterator[str]:
        """Stream text fragments from a streamed chat completion.

        Raises GuardrailBlockedError when the gateway's guardrail blocks the request
        or the stream, and ContentFilteredError on ``finish_reason=content_filter``.
        As on Bedrock, fragments already yielded cannot be recalled.
        """
        request = self._build_request(
            prompt,
            system=system,
            guardrail_id=guardrail_id,
            max_tokens=max_tokens,
            guard_content=guard_content,
            model_id=model_id,
        )
        request["stream"] = True
        request["stream_options"] = {"include_usage": True}

        tracker = current_tracker()
        handle = tracker.register_call("converse_stream", request["model"]) if tracker is not None else None
        usage_seen = False
        fail_reason = REASON_STREAM_ABANDONED
        finish_reason: str | None = None
        start = time.monotonic()
        stream: Any = None
        try:
            stream = await self._get_client().chat.completions.create(**request)
            async for chunk in stream:
                usage = getattr(chunk, "usage", None)
                if usage is not None and tracker is not None and handle is not None and not usage_seen:
                    usage_seen = True
                    record_usage(tracker, handle, _usage_block(usage))
                for choice in chunk.choices or ():
                    if choice.finish_reason:
                        finish_reason = choice.finish_reason
                    text = getattr(choice.delta, "content", None) if choice.delta else None
                    if text:
                        yield text
            fail_reason = REASON_MISSING_USAGE
        except Exception as exc:
            fail_reason = REASON_PROVIDER_ERROR
            rejection = _stream_rejection(exc)
            if rejection == REJECTION_GUARDRAIL:
                self._emit_decision(guardrail_id, decision=DECISION_BLOCK, start=start)
                raise GuardrailBlockedError(f"guardrail_{GuardrailOutcome.BLOCKED.value}") from exc
            if rejection == REJECTION_CONTENT_FILTER:
                raise ContentFilteredError(f"Provider filtered the request: {exc}") from exc
            raise
        finally:
            if tracker is not None and handle is not None and not usage_seen:
                tracker.fail_call(handle, fail_reason)
            if stream is not None:
                await stream.close()

        stop_reason = _stop_reason(finish_reason)
        filtered = stop_reason == _STOP_CONTENT_FILTERED
        self._emit_decision(guardrail_id, decision=DECISION_MODEL_FILTERED if filtered else DECISION_ALLOW, start=start)
        if filtered:
            raise ContentFilteredError("Model filtered its own output mid-stream: finish_reason=content_filter")
        if stop_reason == STOP_REASON_MAX_TOKENS:
            logger.warning("llm_output_truncated", model=request["model"], max_tokens=max_tokens, streaming=True)

    @instrumented("openai_compat")
    async def embed(self, text: str) -> list[float]:
        """Embed query text with the gateway's embedding model, checking the configured dimensions."""
        payload = text[:_MAX_EMBED_CHARS]
        response = await self._get_client().embeddings.create(
            model=self._settings.embed_model,
            input=payload if payload.strip() else " ",
            encoding_format="float",
        )
        vector = list(response.data[0].embedding)
        if len(vector) != self._settings.embed_dimensions:
            raise ValueError(
                f"Embedding model {self._settings.embed_model!r} returned {len(vector)} dimensions; "
                f"COA_EMBED_DIMENSIONS={self._settings.embed_dimensions}"
            )
        return vector

    async def health_check(self) -> dict[str, Any]:
        """Probe the gateway via a test embedding call; returns a status dict, never raises."""
        try:
            await self.embed("health")
            return {"status": "ok", "model": self._settings.model}
        except Exception:
            return {"status": "error", "detail": "Health check failed"}
