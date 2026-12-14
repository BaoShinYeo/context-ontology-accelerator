# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""OpenAICompatLLMClient against a mocked OpenAI-compatible HTTP gateway."""

from __future__ import annotations

import json
from collections.abc import Callable

import httpx
import pytest

pytest.importorskip("openai")

from coa_common.llm_gateway import GatewaySettings  # noqa: E402
from coa_serve.clients import openai_compat  # noqa: E402
from coa_serve.clients.base import (  # noqa: E402
    ContentFilteredError,
    GuardrailBlockedError,
    GuardrailOutcome,
    LLMClient,
)
from coa_serve.clients.openai_compat import OpenAICompatLLMClient  # noqa: E402
from coa_serve.llm_usage import LlmUsageTracker, bind_tracker  # noqa: E402

pytestmark = pytest.mark.unit

Handler = Callable[[httpx.Request], httpx.Response]


def _settings(**overrides) -> GatewaySettings:
    base = {"base_url": "http://gateway.test/v1", "embed_dimensions": 4, "max_retries": 0}
    return GatewaySettings(**{**base, **overrides})


def _client(handler: Handler, **overrides) -> OpenAICompatLLMClient:
    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return OpenAICompatLLMClient(_settings(**overrides), http_client=http)


def _completion(text: str | None = "SELECT 1", finish: str = "stop", usage: dict | None = None) -> dict:
    return {
        "id": "c1",
        "object": "chat.completion",
        "created": 0,
        "model": "chat",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": text}, "finish_reason": finish}],
        "usage": usage if usage is not None else {"prompt_tokens": 11, "completion_tokens": 7, "total_tokens": 18},
    }


class _Recorder:
    """A handler returning queued responses and keeping every request body."""

    def __init__(self, *responses: httpx.Response) -> None:
        self.responses = list(responses)
        self.bodies: list[dict] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.bodies.append(json.loads(request.content) if request.content else {})
        return self.responses.pop(0)


def _sse(*events: dict | str) -> httpx.Response:
    lines = [f"data: {e if isinstance(e, str) else json.dumps(e)}\n\n" for e in events]
    return httpx.Response(200, content="".join(lines).encode(), headers={"content-type": "text/event-stream"})


def _chunk(text: str | None = None, finish: str | None = None, usage: dict | None = None, choices: bool = True) -> dict:
    return {
        "id": "s1",
        "object": "chat.completion.chunk",
        "created": 0,
        "model": "chat",
        "choices": [{"index": 0, "delta": {"content": text} if text else {}, "finish_reason": finish}]
        if choices
        else [],
        "usage": usage,
    }


@pytest.fixture(autouse=True)
def _clear_learned_rejections():
    openai_compat._MODELS_REJECTING_REASONING.clear()
    yield
    openai_compat._MODELS_REJECTING_REASONING.clear()


def test_satisfies_llm_client_protocol():
    assert isinstance(_client(_Recorder()), LLMClient)


@pytest.mark.parametrize(
    ("model_id", "expected"),
    [
        (None, "chat"),
        ("us.anthropic.claude-sonnet-5", "chat"),
        ("us.anthropic.claude-opus-5-5", "chat"),
        ("us.anthropic.claude-haiku-4-5-20251001-v1:0", "fast"),
        ("arn:aws:bedrock:us-east-1::foundation-model/amazon.nova-pro-v1:0", "chat"),
        ("qwen3-coder", "qwen3-coder"),
    ],
)
async def test_maps_model_aliases(model_id, expected):
    rec = _Recorder(httpx.Response(200, json=_completion()))
    await _client(rec).converse("q", model_id=model_id)
    assert rec.bodies[0]["model"] == expected


async def test_request_shape_and_cache_flags_are_no_ops():
    rec = _Recorder(httpx.Response(200, json=_completion()))
    result = await _client(rec).converse(
        "ctx",
        system="sys",
        guard_content="user q",
        temperature=0.0,
        max_tokens=99,
        cache_system=True,
        cache_prompt=True,
    )
    body = rec.bodies[0]
    assert body["messages"] == [{"role": "system", "content": "sys"}, {"role": "user", "content": "ctx\n\nuser q"}]
    assert body["temperature"] == 0.0 and body["max_tokens"] == 99
    assert "reasoning_effort" not in body and "guardrails" not in body
    assert result.text == "SELECT 1" and result.stop_reason == "end_turn" and not result.guardrail_blocked


@pytest.mark.parametrize(
    ("effort", "thinking", "expected"),
    [
        ("medium", None, "medium"),
        ("max", None, "high"),
        (None, False, "low"),
        ("bogus", None, None),
        (None, None, None),
    ],
)
async def test_effort_and_thinking_map_to_reasoning_effort(effort, thinking, expected):
    rec = _Recorder(httpx.Response(200, json=_completion()))
    await _client(rec).converse("q", effort=effort, thinking=thinking)
    assert rec.bodies[0].get("reasoning_effort") == expected


async def test_reasoning_effort_rejection_is_learned_and_dropped():
    rejected = httpx.Response(400, json={"error": {"message": "reasoning_effort is not supported for this model"}})
    rec = _Recorder(rejected, httpx.Response(200, json=_completion()), httpx.Response(200, json=_completion()))
    client = _client(rec)
    assert (await client.converse("q", effort="high")).text == "SELECT 1"
    await client.converse("q", effort="high")
    assert [("reasoning_effort" in b) for b in rec.bodies] == [True, False, False]


async def test_strips_inline_thinking():
    rec = _Recorder(httpx.Response(200, json=_completion("<think>\nhmm\n</think>\n\nSELECT 2")))
    assert (await _client(rec).converse("q")).text == "SELECT 2"


async def test_usage_is_recorded_on_the_request_tracker():
    rec = _Recorder(httpx.Response(200, json=_completion()))
    tracker = LlmUsageTracker()
    with bind_tracker(tracker):
        await _client(rec).converse("q", model_id="us.anthropic.claude-haiku-4-5")
    snap = tracker.snapshot()
    assert snap.complete and (snap.input_tokens, snap.output_tokens) == (11, 7)
    assert snap.per_model[0].model_id == "fast"


async def test_missing_usage_marks_request_incomplete():
    body = _completion()
    body["usage"] = None
    tracker = LlmUsageTracker()
    with bind_tracker(tracker):
        await _client(_Recorder(httpx.Response(200, json=body))).converse("q")
    assert not tracker.snapshot().complete


async def test_content_filter_raises_content_filtered_error():
    rec = _Recorder(httpx.Response(200, json=_completion(None, finish="content_filter")))
    with pytest.raises(ContentFilteredError):
        await _client(rec).converse("q")


async def test_truncation_is_reported_on_the_result():
    rec = _Recorder(httpx.Response(200, json=_completion("SELECT", finish="length")))
    assert (await _client(rec).converse("q")).truncated


async def test_empty_text_raises_value_error():
    with pytest.raises(ValueError, match="No text content"):
        await _client(_Recorder(httpx.Response(200, json=_completion("")))).converse("q")


async def test_guardrail_mode_none_sends_no_guardrail():
    rec = _Recorder(httpx.Response(200, json=_completion()))
    await _client(rec).converse("q", guardrail_id="pii-guard")
    assert "guardrails" not in rec.bodies[0]


async def test_litellm_guardrail_block_is_a_blocked_result(monkeypatch):
    decisions: list[dict] = []
    monkeypatch.setattr(openai_compat, "emit_guardrail_decision", lambda **kw: decisions.append(kw))
    blocked = httpx.Response(400, json={"error": {"message": "Violated guardrail policy", "code": "400"}})
    rec = _Recorder(blocked)
    tracker = LlmUsageTracker()
    with bind_tracker(tracker):
        result = await _client(rec, guardrail_mode="litellm").converse("q", guardrail_id="pii-guard")
    assert rec.bodies[0]["guardrails"] == ["pii-guard"]
    assert result.outcome is GuardrailOutcome.BLOCKED and result.guardrail_blocked and result.text == ""
    assert decisions[0]["blocked"] is True
    assert not tracker.snapshot().complete


async def test_provider_content_policy_rejection_raises_content_filtered():
    rejected = httpx.Response(400, json={"error": {"message": "x", "code": "content_policy_violation"}})
    with pytest.raises(ContentFilteredError):
        await _client(_Recorder(rejected)).converse("q")


async def test_other_http_errors_propagate():
    import openai

    with pytest.raises(openai.BadRequestError):
        await _client(_Recorder(httpx.Response(400, json={"error": {"message": "bad"}}))).converse("q")


async def test_retries_transient_errors():
    busy = httpx.Response(503, json={"error": {"message": "busy"}}, headers={"retry-after-ms": "1"})
    rec = _Recorder(busy, httpx.Response(200, json=_completion()))
    assert (await _client(rec, max_retries=1).converse("q")).text == "SELECT 1"
    assert len(rec.bodies) == 2


async def test_timeout_surfaces_after_retries():
    import openai

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=request)

    with pytest.raises(openai.APITimeoutError):
        await _client(handler).converse("q")


async def test_stream_yields_text_and_records_usage():
    rec = _Recorder(
        _sse(
            _chunk("SEL"),
            _chunk("ECT 1"),
            _chunk(finish="stop"),
            _chunk(choices=False, usage={"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}),
            "[DONE]",
        )
    )
    tracker = LlmUsageTracker()
    with bind_tracker(tracker):
        parts = [p async for p in _client(rec).converse_stream("q")]
    assert "".join(parts) == "SELECT 1"
    assert rec.bodies[0]["stream"] is True and rec.bodies[0]["stream_options"] == {"include_usage": True}
    snap = tracker.snapshot()
    assert snap.complete and snap.input_tokens == 5


async def test_stream_guardrail_block_before_first_token_raises():
    blocked = httpx.Response(400, json={"error": {"message": "Violated guardrail policy"}})
    with pytest.raises(GuardrailBlockedError):
        async for _ in _client(_Recorder(blocked), guardrail_mode="litellm").converse_stream("q", guardrail_id="g"):
            pass


async def test_stream_guardrail_error_event_mid_stream_raises():
    rec = _Recorder(_sse(_chunk("partial"), {"error": {"message": "Output blocked by guardrail 'toxicity'"}}))
    parts: list[str] = []
    with pytest.raises(GuardrailBlockedError):
        async for p in _client(rec, guardrail_mode="litellm").converse_stream("q", guardrail_id="g"):
            parts.append(p)
    assert parts == ["partial"]


async def test_stream_content_filter_raises_after_stream():
    rec = _Recorder(_sse(_chunk("x"), _chunk(finish="content_filter"), "[DONE]"))
    with pytest.raises(ContentFilteredError):
        async for _ in _client(rec).converse_stream("q"):
            pass


async def test_abandoned_stream_marks_usage_incomplete():
    rec = _Recorder(_sse(_chunk("a"), _chunk("b"), _chunk(finish="stop"), "[DONE]"))
    tracker = LlmUsageTracker()
    with bind_tracker(tracker):
        stream = _client(rec).converse_stream("q")
        assert await anext(stream) == "a"
        await stream.aclose()
    assert not tracker.snapshot().complete


async def test_embed_checks_dimensions():
    ok = {"object": "list", "model": "embed", "data": [{"object": "embedding", "index": 0, "embedding": [0.1] * 4}]}
    rec = _Recorder(httpx.Response(200, json=ok))
    assert await _client(rec).embed("hello") == [0.1] * 4
    assert rec.bodies[0]["model"] == "embed"

    wrong = {**ok, "data": [{"object": "embedding", "index": 0, "embedding": [0.1] * 3}]}
    with pytest.raises(ValueError, match="COA_EMBED_DIMENSIONS=4"):
        await _client(_Recorder(httpx.Response(200, json=wrong))).embed("hello")


async def test_health_check_never_raises():
    status = await _client(_Recorder(httpx.Response(500, json={"error": {"message": "down"}}))).health_check()
    assert status["status"] == "error"


def test_settings_validate_env(monkeypatch):
    monkeypatch.delenv("COA_LLM_BASE_URL", raising=False)
    with pytest.raises(ValueError, match="COA_LLM_BASE_URL"):
        GatewaySettings.from_env()
    monkeypatch.setenv("COA_LLM_BASE_URL", "http://litellm:4000/")
    monkeypatch.setenv("COA_GUARDRAIL_MODE", "bedrock")
    with pytest.raises(ValueError, match="COA_GUARDRAIL_MODE"):
        GatewaySettings.from_env()
    monkeypatch.setenv("COA_GUARDRAIL_MODE", "litellm")
    monkeypatch.setenv("COA_LLM_FAST_MODEL", "small")
    settings = GatewaySettings.from_env()
    assert settings.base_url == "http://litellm:4000" and settings.fast_model == "small"
